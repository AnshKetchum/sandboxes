"""Stdlib-only isolated UID-65533 worker runner (`WorkerExecutor`).

Executes solver commands, managed services, and multi-language `/v1/invoke` workers
strictly as unprivileged `worker_uid:worker_gid` inside a clean `env -i` environment
with `PR_SET_NO_NEW_PRIVS`, `PR_SET_DUMPABLE=0`, `RLIMIT_CORE=0`, `RLIMIT_FSIZE`,
`RLIMIT_NPROC`, bounded RAM stream draining, and deterministic process reaping.
"""

from __future__ import annotations

import base64
import json
import os
import posixpath
import pwd
import re
import resource
import shutil
import signal
import stat
import subprocess
import sys
import threading
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

if __package__:
    from .integrity import (
        COPY_CHUNK_BYTES,
        ManifestEntry,
        hash_and_read_fd_bounded,
        kill_stray_worker_procs,
        open_regular_nofollow,
        prctl_hardening,
    )
    from .protocol import MAX_CAPTURE_FILE_BYTES, MAX_STDERR_BYTES, MAX_STDOUT_BYTES
    from .services import ServiceManager, ServiceStartResult, ServiceStopResult
    from .wire import EnvPair, ParsedExecRequest, ParsedInvokeRequest, ParsedStartServiceRequest
else:
    from integrity import (
        COPY_CHUNK_BYTES,
        ManifestEntry,
        hash_and_read_fd_bounded,
        kill_stray_worker_procs,
        open_regular_nofollow,
        prctl_hardening,
    )
    from protocol import MAX_CAPTURE_FILE_BYTES, MAX_STDERR_BYTES, MAX_STDOUT_BYTES
    from services import ServiceManager, ServiceStartResult, ServiceStopResult
    from wire import EnvPair, ParsedExecRequest, ParsedInvokeRequest, ParsedStartServiceRequest

MAX_WORKER_FSIZE_BYTES = 128 * 1024 * 1024
WORK_BASE = Path("/tmp/gh_work")
SWEEP_TMP_DIRS: tuple[Path, ...] = (
    Path("/tmp"),
    Path("/var/tmp"),
    Path("/dev/shm"),
    Path("/run/lock"),
    Path("/var/lock"),
    Path("/dev/mqueue"),
)
_WORLD_WRITABLE_SCAN_ROOTS: tuple[Path, ...] = (Path("/tmp"), Path("/var"), Path("/run"), Path("/dev"))
_SYSVIPC_SPECS: tuple[tuple[str, str, str], ...] = (
    ("/proc/sysvipc/shm", "shmid", "-m"),
    ("/proc/sysvipc/sem", "semid", "-s"),
    ("/proc/sysvipc/msg", "msqid", "-q"),
)


def _discover_world_writable_dirs(base_dirs: Sequence[Path] = SWEEP_TMP_DIRS) -> tuple[Path, ...]:
    """Return deduplicated real world-writable directories (including `/run/lock`, `/dev/mqueue`, etc.)."""
    found: list[Path] = []
    seen_inodes: set[tuple[int, int]] = set()

    def _add_if_dir(candidate: Path, *, require_world_writable: bool) -> None:
        try:
            st = os.stat(candidate)
        except OSError:
            return
        if not stat.S_ISDIR(st.st_mode):
            return
        if require_world_writable and not (st.st_mode & 0o002):
            return
        key = (st.st_dev, st.st_ino)
        if key in seen_inodes:
            return
        seen_inodes.add(key)
        found.append(candidate)

    for base in base_dirs:
        _add_if_dir(base, require_world_writable=False)

    for root in _WORLD_WRITABLE_SCAN_ROOTS:
        if not root.is_dir():
            continue
        _add_if_dir(root, require_world_writable=True)
        try:
            level1 = list(root.iterdir())
        except OSError:
            continue
        for entry in level1:
            if entry == WORK_BASE or entry.is_symlink():
                continue
            _add_if_dir(entry, require_world_writable=True)
            try:
                if entry.is_dir():
                    for sub in entry.iterdir():
                        if sub != WORK_BASE and not sub.is_symlink():
                            _add_if_dir(sub, require_world_writable=True)
            except OSError:
                continue
    return tuple(found)


# Variables of the image that a test command never gets: those the supervisor sets itself, the verifier's own, the cluster's, and
# anything that may be a secret.
_NOT_FOR_WORKERS = re.compile(
    r"^(GH_|KUBERNETES_|SANDBOX|OPENROUTER|PATH$|HOME$|TMPDIR$|PWD$|OLDPWD$|SHLVL$|HOSTNAME$|USER$|LOGNAME$|TERM$|LANG$|LC_|_$|LD_PRELOAD$|LD_AUDIT$)"
    r"|_SERVICE_(HOST|PORT)|_PORT(_|$)|KEY|TOKEN|SECRET|PASSW|CREDENTIAL")


def get_image_env(environ: Mapping[str, str]) -> dict[str, str]:
    """What the task's image sets for its programs (GOPATH, PYTHONPATH, JAVA_HOME, ...): the solver worked with it, so the
    tests do too. A value inside a home folder is left out: the worker cannot use another user's."""
    return {name: value for name, value in environ.items()
            if not _NOT_FOR_WORKERS.search(name) and "/home/" not in value and not value.startswith("/root")}


def get_login_env(worker_uid: int) -> dict[str, str]:
    """USER and LOGNAME as a login sets them. Programs fall back to a fixed name without them, which is not the worker's."""
    try:
        name = pwd.getpwuid(worker_uid).pw_name
    except KeyError:
        return {}
    return {"USER": name, "LOGNAME": name}


def _sweep_worker_sysv_ipc(worker_uid: int) -> None:
    """Remove any SysV shared-memory, semaphore, or message-queue objects owned by `worker_uid`."""
    if worker_uid <= 0:
        return
    ipcrm = shutil.which("ipcrm")
    if not ipcrm:
        return
    for proc_file, id_col, flag in _SYSVIPC_SPECS:
        path = Path(proc_file)
        if not path.is_file():
            continue
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        if len(lines) < 2:
            continue
        header = lines[0].split()
        if id_col not in header or "uid" not in header:
            continue
        id_idx = header.index(id_col)
        uid_idx = header.index("uid")
        cuid_idx = header.index("cuid") if "cuid" in header else uid_idx
        for row in lines[1:]:
            cols = row.split()
            if len(cols) <= max(id_idx, uid_idx, cuid_idx):
                continue
            try:
                uid_val = int(cols[uid_idx])
                cuid_val = int(cols[cuid_idx])
            except ValueError:
                continue
            if uid_val == worker_uid or cuid_val == worker_uid:
                try:
                    subprocess.run(
                        [ipcrm, flag, cols[id_idx]],
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        timeout=3.0,
                        check=False,
                    )
                except Exception:
                    pass


def _sweep_worker_tmp_files(worker_uid: int, dirs: Sequence[Path] = SWEEP_TMP_DIRS) -> None:
    """Delete any files/directories owned by `worker_uid` left in shared tmp/lock dirs between calls."""
    for base in dirs:
        if not base.is_dir():
            continue
        try:
            entries = list(base.iterdir())
        except OSError:
            continue
        for entry in entries:
            if entry == WORK_BASE:
                continue
            try:
                st = os.lstat(entry)
            except OSError:
                continue
            if st.st_uid != worker_uid:
                continue
            try:
                if stat.S_ISDIR(st.st_mode):
                    shutil.rmtree(entry, ignore_errors=True)
                else:
                    entry.unlink(missing_ok=True)
            except OSError:
                pass
    _sweep_worker_sysv_ipc(worker_uid)


@dataclass(frozen=True)
class WorkerSpec:
    script_name: str
    command_builder: Callable[[Path], list[str]]


def _python_worker_cmd(script_copy: Path) -> list[str]:
    return [sys.executable, "-I", str(script_copy)]


def _typescript_worker_cmd(script_copy: Path) -> list[str]:
    node = shutil.which("node")
    if not node:
        raise RuntimeError("node binary not found in verification solver image for typescript worker")
    return [node, "--disable-proto=delete", str(script_copy)]


WORKER_REGISTRY: dict[str, WorkerSpec] = {
    "python": WorkerSpec(script_name="py_worker.py", command_builder=_python_worker_cmd),
    "typescript": WorkerSpec(script_name="ts_worker.mjs", command_builder=_typescript_worker_cmd),
}


@dataclass(frozen=True)
class RequestWorkspace:
    req_dir: Path
    work_root: Path


@dataclass(frozen=True)
class BoundedBytes:
    data: bytes
    truncated: bool


@dataclass(frozen=True)
class ProcessRunResult:
    exit_code: int
    timed_out: bool
    stdout: bytes
    stderr: bytes
    duration_sec: float


@dataclass(frozen=True)
class CapturedFile:
    rel_path: str
    present: bool
    size_bytes: int
    sha256: str
    content_b64: str
    truncated: bool

    def to_json_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class ExecRunResult:
    process: ProcessRunResult
    captured_files: tuple[CapturedFile, ...]


@dataclass(frozen=True)
class InvokeRunResult:
    ok: bool
    results: tuple[dict[str, Any], ...]
    process: ProcessRunResult


def bounded_bytes(data: bytes, limit: int) -> BoundedBytes:
    if len(data) <= limit:
        return BoundedBytes(data=data, truncated=False)
    return BoundedBytes(data=data[:limit], truncated=True)


def _drain_stream(stream: Any, sink: bytearray, cap: int) -> None:
    try:
        while chunk := stream.read(COPY_CHUNK_BYTES):
            if len(sink) <= cap:
                sink.extend(chunk[: (cap + 1) - len(sink)])
    except OSError:
        pass
    finally:
        try:
            stream.close()
        except OSError:
            pass


def _chown_tree(path: Path, uid: int, gid: int) -> None:
    os.chown(path, uid, gid)
    for root, dirs, files in os.walk(path):
        for name in dirs:
            os.chown(os.path.join(root, name), uid, gid)
        for name in files:
            os.chown(os.path.join(root, name), uid, gid)


class WorkerExecutor:
    """Spawns and reaps isolated UID-65533 commands, services, and language workers."""

    def __init__(
        self,
        *,
        supervisor_dir: Path,
        manifest_entries: tuple[ManifestEntry, ...],
        worker_uid: int,
        worker_gid: int,
        base_path_env: str,
    ):
        self.supervisor_dir = supervisor_dir
        self.manifest_entries = manifest_entries
        self.worker_uid = worker_uid
        self.worker_gid = worker_gid
        self.base_path_env = base_path_env
        self.image_env = get_image_env(os.environ)
        self.exec_lock = threading.Lock()
        self.service_mgr = ServiceManager(worker_uid)
        self.sweep_dirs = _discover_world_writable_dirs(SWEEP_TMP_DIRS)

        WORK_BASE.mkdir(parents=True, exist_ok=True)
        if os.geteuid() == 0:
            os.chown(WORK_BASE, 0, 0)
        os.chmod(WORK_BASE, 0o711)

    def _build_env(self, req_dir: Path, extra_env: Sequence[EnvPair]) -> dict[str, str]:
        env = {
            **self.image_env,
            **get_login_env(self.worker_uid),
            "PATH": self.base_path_env,
            "HOME": str(req_dir / "home"),
            "TMPDIR": str(req_dir / "tmp"),
            "GH_INPUT_DIR": str(req_dir / "in"),
            "GH_OUTPUT_DIR": str(req_dir / "out"),
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONNOUSERSITE": "1",
            "OPENBLAS_NUM_THREADS": "1",
            "OMP_NUM_THREADS": "1",
            "MKL_NUM_THREADS": "1",
            "NUMEXPR_NUM_THREADS": "1",
        }
        for pair in extra_env:
            env[pair.name] = pair.value
        return env

    def _make_workspace(self, seq: int, copy_workspace_writable: bool) -> RequestWorkspace:
        req_dir = WORK_BASE / f"req_{seq}_{uuid.uuid4().hex[:8]}"
        req_dir.mkdir(parents=True, exist_ok=True)
        meta_dir = req_dir / "meta"
        logs_dir = meta_dir / "logs"
        logs_dir.mkdir(parents=True, exist_ok=True)
        worker_subs = ("in", "out", "work", "home", "tmp")
        for sub in worker_subs:
            (req_dir / sub).mkdir(parents=True, exist_ok=True)

        work_root = req_dir / "work"
        if copy_workspace_writable:
            present = [entry for entry in self.manifest_entries if entry.present]
            if present:
                parents = [posixpath.dirname(e.path) for e in present]
                common_root = posixpath.commonpath(parents) if len(parents) > 1 else parents[0]
                if common_root == "/":
                    common_root = ""
                for entry in present:
                    rel = posixpath.relpath(entry.path, common_root) if common_root else entry.path.lstrip("/")
                    dst = work_root / rel
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(entry.path, dst)
                    os.chmod(dst, 0o755 if entry.executable else 0o644)

        # Keep req_dir + meta root-owned (0711) so worker can traverse into its subdirs
        # by exact name but CANNOT rename/replace out/work/meta or plant symlinks in req_dir.
        if os.geteuid() == 0:
            os.chown(req_dir, 0, 0)
            os.chown(meta_dir, 0, 0)
            os.chown(logs_dir, 0, 0)
            for sub in worker_subs:
                _chown_tree(req_dir / sub, self.worker_uid, self.worker_gid)
        os.chmod(req_dir, 0o711)
        os.chmod(meta_dir, 0o711)
        os.chmod(logs_dir, 0o700)
        for sub in worker_subs:
            os.chmod(req_dir / sub, 0o700)
        return RequestWorkspace(req_dir=req_dir, work_root=work_root)

    def _make_preexec(self, nproc_limit: int) -> Callable[[], None]:
        uid, gid = self.worker_uid, self.worker_gid

        def preexec() -> None:
            os.setsid()
            prctl_hardening(no_new_privs=True)
            for lim, vals in (
                (resource.RLIMIT_CORE, (0, 0)),
                (resource.RLIMIT_FSIZE, (MAX_WORKER_FSIZE_BYTES, MAX_WORKER_FSIZE_BYTES)),
                (resource.RLIMIT_NOFILE, (1024, 1024)),
                (resource.RLIMIT_NPROC, (nproc_limit, nproc_limit)),
            ):
                try:
                    resource.setrlimit(lim, vals)
                except (ValueError, OSError):
                    pass
            os.setgroups([gid])
            os.setgid(gid)
            os.setuid(uid)

        return preexec

    def _run_isolated(
        self, argv: Sequence[str], *, cwd: str, env: dict[str, str],
        stdin_bytes: bytes, timeout_sec: float, nproc_limit: int,
        pass_fds: Sequence[int] = (),
        result_pipe: tuple[int, bytearray, int] | None = None,
    ) -> ProcessRunResult:
        t0 = time.monotonic()
        timed_out = False
        out_buf, err_buf = bytearray(), bytearray()
        proc = subprocess.Popen(
            list(argv), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            cwd=cwd, env=env, close_fds=True, pass_fds=tuple(pass_fds), preexec_fn=self._make_preexec(nproc_limit),
        )
        for fd in pass_fds:
            try:
                os.close(fd)
            except OSError:
                pass
        t_out = threading.Thread(target=_drain_stream, args=(proc.stdout, out_buf, MAX_STDOUT_BYTES), daemon=True)
        t_err = threading.Thread(target=_drain_stream, args=(proc.stderr, err_buf, MAX_STDERR_BYTES), daemon=True)
        t_res: threading.Thread | None = None
        if result_pipe is not None:
            r_fd, res_buf, res_cap = result_pipe
            res_stream = os.fdopen(r_fd, "rb")
            t_res = threading.Thread(target=_drain_stream, args=(res_stream, res_buf, res_cap), daemon=True)
            t_res.start()
        t_out.start()
        t_err.start()
        try:
            if proc.stdin is not None:
                try:
                    if stdin_bytes:
                        proc.stdin.write(stdin_bytes)
                    proc.stdin.close()
                except OSError:
                    pass
            try:
                exit_code = int(proc.wait(timeout=timeout_sec))
            except subprocess.TimeoutExpired:
                timed_out = True
                exit_code = 124
        finally:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except OSError:
                pass
            kill_stray_worker_procs(self.worker_uid, self.service_mgr.protected_pgids())
            try:
                proc.wait(timeout=5)
            except Exception:
                pass
            t_out.join(timeout=3.0)
            t_err.join(timeout=3.0)
            if t_res is not None:
                t_res.join(timeout=3.0)

        return ProcessRunResult(exit_code, timed_out, bytes(out_buf), bytes(err_buf), round(time.monotonic() - t0, 4))

    def run_exec(self, seq: int, req: ParsedExecRequest) -> ExecRunResult:
        with self.exec_lock:
            ws = self._make_workspace(seq, req.copy_workspace_writable)
            try:
                for item in req.input_files:
                    dst = ws.req_dir / "in" / item.rel_path
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    dst.write_bytes(item.content_bytes)
                    os.chmod(dst, 0o755 if item.executable else 0o644)
                if os.geteuid() == 0:
                    _chown_tree(ws.req_dir / "in", self.worker_uid, self.worker_gid)
                run = self._run_isolated(
                    req.argv,
                    cwd=req.cwd or (str(ws.work_root) if req.copy_workspace_writable else "/"),
                    env=self._build_env(ws.req_dir, req.env),
                    stdin_bytes=req.stdin_bytes,
                    timeout_sec=req.timeout_sec,
                    nproc_limit=req.nproc_limit,
                )
                return ExecRunResult(
                    process=run,
                    captured_files=self._collect_captures(ws.req_dir, req.capture_files, req.copy_workspace_writable),
                )
            finally:
                shutil.rmtree(ws.req_dir, ignore_errors=True)
                _sweep_worker_tmp_files(self.worker_uid, self.sweep_dirs)

    def _collect_captures(
        self, req_dir: Path, capture_paths: Sequence[str], copy_writable: bool
    ) -> tuple[CapturedFile, ...]:
        captured: list[CapturedFile] = []
        bases = (req_dir / "out", req_dir / "work") if copy_writable else (req_dir / "out",)
        expected_uid = self.worker_uid if os.geteuid() == 0 else None
        for rel in capture_paths:
            opened: tuple[int, os.stat_result] | None = None
            for base in bases:
                opened = open_regular_nofollow(base, rel, expected_uid=expected_uid)
                if opened is not None:
                    break
            if opened is None:
                captured.append(CapturedFile(rel, False, 0, "", "", False))
                continue
            fd, _ = opened
            bounded = hash_and_read_fd_bounded(fd, MAX_CAPTURE_FILE_BYTES)
            captured.append(
                CapturedFile(
                    rel_path=rel, present=True, size_bytes=bounded.size_bytes, sha256=bounded.sha256,
                    content_b64=base64.b64encode(bounded.data).decode("ascii"), truncated=bounded.truncated,
                )
            )
        return tuple(captured)

    def start_service(self, seq: int, req: ParsedStartServiceRequest) -> ServiceStartResult:
        with self.exec_lock:
            ws = self._make_workspace(seq, req.copy_workspace_writable)
            return self.service_mgr.start(
                seq=seq, argv=req.argv, port=req.port,
                cwd=req.cwd or (str(ws.work_root) if req.copy_workspace_writable else "/"),
                env=self._build_env(ws.req_dir, req.env), req_dir=ws.req_dir,
                preexec_fn=self._make_preexec(req.nproc_limit),
                ready_path=req.ready_path, ready_timeout_sec=req.ready_timeout_sec,
            )

    def stop_service(self, service_id: str) -> ServiceStopResult:
        with self.exec_lock:
            res = self.service_mgr.stop(service_id)
            if not self.service_mgr.protected_pgids():
                _sweep_worker_tmp_files(self.worker_uid, self.sweep_dirs)
            return res

    def run_invoke(self, seq: int, req: ParsedInvokeRequest) -> InvokeRunResult:
        spec = WORKER_REGISTRY.get(req.language)
        if spec is None:
            raise ValueError(f"language worker for {req.language!r} is not installed")
        worker_src = self.supervisor_dir / "workers" / spec.script_name
        if not worker_src.is_file():
            raise RuntimeError(f"missing worker script: {worker_src}")
        with self.exec_lock:
            ws = self._make_workspace(seq, copy_workspace_writable=False)
            try:
                worker_copy = ws.req_dir / "meta" / spec.script_name
                shutil.copyfile(worker_src, worker_copy)
                if os.geteuid() == 0:
                    os.chown(worker_copy, 0, self.worker_gid)
                os.chmod(worker_copy, 0o440)
                r_fd, w_fd = os.pipe()
                res_buf = bytearray()
                payload = json.dumps(
                    {"workdir": req.workdir, "steps": list(req.steps), "result_fd": w_fd}
                ).encode("utf-8")
                try:
                    run = self._run_isolated(
                        spec.command_builder(worker_copy), cwd=str(ws.req_dir / "tmp"),
                        env=self._build_env(ws.req_dir, req.env), stdin_bytes=payload,
                        timeout_sec=req.timeout_sec, nproc_limit=req.nproc_limit,
                        pass_fds=(w_fd,),
                        result_pipe=(r_fd, res_buf, MAX_CAPTURE_FILE_BYTES),
                    )
                except BaseException:
                    for fd in (r_fd, w_fd):
                        try:
                            os.close(fd)
                        except OSError:
                            pass
                    raise
                if len(res_buf) > MAX_CAPTURE_FILE_BYTES:
                    raise RuntimeError("worker invoke result exceeded size cap")
                results: tuple[dict[str, Any], ...] = ()
                ok = False
                if res_buf:
                    try:
                        parsed = json.loads(bytes(res_buf).decode("utf-8"))
                    except (OSError, ValueError) as exc:
                        raise RuntimeError(f"worker wrote invalid invoke result payload: {exc}") from exc
                    if isinstance(parsed, dict) and isinstance(parsed.get("results"), list):
                        results = tuple(parsed["results"])
                        ok = bool(parsed.get("ok", False))
                return InvokeRunResult(ok=ok, results=results, process=run)
            finally:
                shutil.rmtree(ws.req_dir, ignore_errors=True)
                _sweep_worker_tmp_files(self.worker_uid, self.sweep_dirs)

    def stop_all_services(self) -> None:
        self.service_mgr.stop_all()
