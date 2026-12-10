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
from typing import Any, Callable, Sequence

if __package__:
    from .integrity import (
        COPY_CHUNK_BYTES,
        ManifestEntry,
        kill_stray_worker_procs,
        prctl_hardening,
        sha256_file,
    )
    from .protocol import MAX_CAPTURE_FILE_BYTES, MAX_STDERR_BYTES, MAX_STDOUT_BYTES
    from .services import ServiceManager, ServiceStartResult, ServiceStopResult
    from .wire import EnvPair, ParsedExecRequest, ParsedInvokeRequest, ParsedStartServiceRequest
else:
    from integrity import (
        COPY_CHUNK_BYTES,
        ManifestEntry,
        kill_stray_worker_procs,
        prctl_hardening,
        sha256_file,
    )
    from protocol import MAX_CAPTURE_FILE_BYTES, MAX_STDERR_BYTES, MAX_STDOUT_BYTES
    from services import ServiceManager, ServiceStartResult, ServiceStopResult
    from wire import EnvPair, ParsedExecRequest, ParsedInvokeRequest, ParsedStartServiceRequest

MAX_WORKER_FSIZE_BYTES = 128 * 1024 * 1024
WORK_BASE = Path("/tmp/gh_work")
SWEEP_TMP_DIRS: tuple[Path, ...] = (Path("/tmp"), Path("/var/tmp"), Path("/dev/shm"))


def _sweep_worker_tmp_files(worker_uid: int, dirs: Sequence[Path] = SWEEP_TMP_DIRS) -> None:
    """Delete any files/directories owned by `worker_uid` left in shared tmp dirs between calls."""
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
        self.exec_lock = threading.Lock()
        self.service_mgr = ServiceManager(worker_uid)

        WORK_BASE.mkdir(parents=True, exist_ok=True)
        os.chown(WORK_BASE, 0, 0)
        os.chmod(WORK_BASE, 0o711)

    def _build_env(self, req_dir: Path, extra_env: Sequence[EnvPair]) -> dict[str, str]:
        env = {
            "PATH": self.base_path_env,
            "HOME": str(req_dir / "home"),
            "TMPDIR": str(req_dir / "tmp"),
            "GH_INPUT_DIR": str(req_dir / "in"),
            "GH_OUTPUT_DIR": str(req_dir / "out"),
            "LANG": "C.UTF-8",
            "LC_ALL": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONNOUSERSITE": "1",
        }
        for pair in extra_env:
            env[pair.name] = pair.value
        return env

    def _make_workspace(self, seq: int, copy_workspace_writable: bool) -> RequestWorkspace:
        req_dir = WORK_BASE / f"req_{seq}_{uuid.uuid4().hex[:8]}"
        for sub in ("in", "out", "work", "home", "tmp"):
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

        _chown_tree(req_dir, self.worker_uid, self.worker_gid)
        os.chmod(req_dir, 0o700)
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
    ) -> ProcessRunResult:
        t0 = time.monotonic()
        timed_out = False
        out_buf, err_buf = bytearray(), bytearray()
        proc = subprocess.Popen(
            list(argv), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            cwd=cwd, env=env, close_fds=True, preexec_fn=self._make_preexec(nproc_limit),
        )
        t_out = threading.Thread(target=_drain_stream, args=(proc.stdout, out_buf, MAX_STDOUT_BYTES), daemon=True)
        t_err = threading.Thread(target=_drain_stream, args=(proc.stderr, err_buf, MAX_STDERR_BYTES), daemon=True)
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
                _sweep_worker_tmp_files(self.worker_uid)

    def _collect_captures(
        self, req_dir: Path, capture_paths: Sequence[str], copy_writable: bool
    ) -> tuple[CapturedFile, ...]:
        captured: list[CapturedFile] = []
        for rel in capture_paths:
            cand = req_dir / "out" / rel
            if not cand.exists() and copy_writable:
                cand = req_dir / "work" / rel
            if not cand.exists() or not stat.S_ISREG(os.lstat(cand).st_mode):
                captured.append(CapturedFile(rel, False, 0, "", "", False))
                continue
            digest = sha256_file(cand)
            bounded = bounded_bytes(cand.read_bytes(), MAX_CAPTURE_FILE_BYTES)
            captured.append(
                CapturedFile(
                    rel_path=rel, present=True, size_bytes=digest.size_bytes, sha256=digest.sha256,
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
            return self.service_mgr.stop(service_id)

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
                worker_copy = ws.req_dir / spec.script_name
                shutil.copyfile(worker_src, worker_copy)
                os.chown(worker_copy, 0, self.worker_gid)
                os.chmod(worker_copy, 0o440)
                result_file = ws.req_dir / "invoke_result.json"
                payload = json.dumps(
                    {"workdir": req.workdir, "steps": list(req.steps), "result_file": str(result_file)}
                ).encode("utf-8")
                run = self._run_isolated(
                    spec.command_builder(worker_copy), cwd=str(ws.req_dir / "tmp"),
                    env=self._build_env(ws.req_dir, req.env), stdin_bytes=payload,
                    timeout_sec=req.timeout_sec, nproc_limit=req.nproc_limit,
                )
                results: tuple[dict[str, Any], ...] = ()
                ok = False
                if result_file.is_file() and not result_file.is_symlink():
                    try:
                        parsed = json.loads(result_file.read_text(encoding="utf-8"))
                    except (OSError, ValueError) as exc:
                        raise RuntimeError(f"worker wrote invalid invoke_result.json: {exc}") from exc
                    if isinstance(parsed, dict) and isinstance(parsed.get("results"), list):
                        results = tuple(parsed["results"])
                        ok = bool(parsed.get("ok", False))
                return InvokeRunResult(ok=ok, results=results, process=run)
            finally:
                shutil.rmtree(ws.req_dir, ignore_errors=True)
                _sweep_worker_tmp_files(self.worker_uid)

    def stop_all_services(self) -> None:
        self.service_mgr.stop_all()
