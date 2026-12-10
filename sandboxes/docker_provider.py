"""DockerProvider — local docker daemon backend. The default provider: free,
no metering, no external account needed, and the fallback every codebase
already falls back to when a remote backend degrades.

Ported faithfully from the equivalent logic proven in production across
euphoria (`euphoria/api.py::TaskSandbox`, `_open_task_sandbox_docker`,
`build.py`) and greenhouse (`agent/toolimpl/sandbox.py::DockerSandbox`) —
same retry-on-image-cache-race handling, same root-chmod-after-cp workaround
for docker cp always writing root:root, same tail-truncated exec output cap.
"""

from __future__ import annotations

import fcntl
import json
import os
import posixpath
import re
import shlex
import shutil
import subprocess
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import ClassVar, Optional, Sequence, Union

import yaml

from .base import SandboxProvider
from .buildctx import context_digest, resolve_dockerfile
from .clean_room import (DEFAULT_MAX_BYTES, filter_archive, get_unpack_command,
                         merge_docker_cp_archives, validate_clean_room_paths)
from .errors import BuildError, ImageBuildError, PushError, SandboxNotOpenError, SandboxOpenError
from .models import BuildResult, CommandResult, DependencyEntry, PushResult, SandboxProviderConfig

# A container-start error that means the image vanished between build and
# run (a concurrent `docker image prune` race), not a real failure — worth
# one rebuild-and-retry rather than surfacing immediately. Kept in sync with
# euphoria's own `_IMAGE_GONE_RE` (euphoria/api.py) by inspection, not import
# (this package has no euphoria dependency).
CONTAINER_ID_RE = re.compile(r"^[0-9a-f]{12,64}$")
RENEW_ARCHIVE_REMOTE = "/tmp/sandboxes-clean-room.tar"
CP_MISSING_RE = re.compile(r"Could not find the file|No such container:path|lstat .*: no such file", re.I)

_IMAGE_GONE_RE = re.compile(
    r"Unable to find image|No such image|pull access denied|"
    r"repository .* does not exist|manifest unknown|not found: manifest|"
    r"parent snapshot .* does not exist|snapshot .* does not exist",
    re.I,
)

_OUTPUT_TAIL = 12000
_COMPOSE_FILE = "docker-compose.yaml"      # Harbor's multi-container environment file, beside the Dockerfile
_COMPOSE_WAIT_S = 600                       # healthchecks and one-shot (seed) services, at `up --wait`


def _tail(text: str, n: int = _OUTPUT_TAIL) -> str:
    return text if len(text) <= n else text[-n:]


def _docker(*args: str, timeout: float) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)


def _image_exists(tag: str) -> bool:
    try:
        return _docker("image", "inspect", tag, timeout=20).returncode == 0
    except subprocess.TimeoutExpired:
        return False


def _sanitize_name_prefix(prefix: str, max_len: int = 100) -> str:
    """A docker container name must match [a-zA-Z0-9][a-zA-Z0-9_.-]* — collapse
    everything else to '-' and trim, so a caller can pass e.g. a run id
    (already safe) or something messier without open() ever rejecting it."""
    s = re.sub(r"[^A-Za-z0-9_.-]", "-", prefix).strip("-")[:max_len]
    return s or "sbx"


_networks_ready: set = set()


def _ensure_network(name: str, subnet: Optional[str]) -> str:
    """`name` if it exists or could be created (bridge driver, `subnet` when
    given), else "bridge". A user-defined network is how a shared host gets
    past a small default bridge (a /28 on the euphoria/greenhouse host:
    13 addresses for every agent's containers) without touching others'."""
    if name in ("bridge", "host", "none") or name in _networks_ready:
        return name
    try:
        if _docker("network", "inspect", name, timeout=20).returncode != 0:
            args = ["network", "create", "--driver", "bridge", "--label", "sandboxes.managed=true"]
            if subnet:
                args += ["--subnet", subnet]
            c = _docker(*args, name, timeout=60)
            if c.returncode != 0 and "already exists" not in c.stderr:
                print(f"sandboxes: could not create docker network {name!r} ({c.stderr.strip()[:200]}); "
                      f"falling back to bridge", flush=True)
                return "bridge"
    except subprocess.TimeoutExpired:
        return "bridge"
    _networks_ready.add(name)
    return name


class DockerProvider(SandboxProvider):
    """Config `extra` knobs (all optional):
      network          network a sandbox joins when open() is given the
                       default "bridge" — created on first use
      network_subnet   subnet for creating `network`
      build_network    network RUN steps of open_from_dockerfile's build use
                       (e.g. "host" when the default bridge has no route)
      image_namespace  repository open_from_dockerfile tags its builds under
                       (`<namespace>:<context digest>`; default sandboxes-ctx)
    """

    name: ClassVar[str] = "docker"

    def __init__(self, config: Optional[SandboxProviderConfig] = None):
        super().__init__(config)
        self._container_name: Optional[str] = None
        self._workdir: str = "/"
        self._compose: Optional[list[str]] = None      # the compose CLI prefix of a multi-container environment
        self._compose_dir: Optional[str] = None        # its generated main/infra compose files

    # -- the docker host: this machine here; RemoteDockerProvider runs these inside a VM --------------

    def _docker(self, *args: str, timeout: float) -> subprocess.CompletedProcess:
        return _docker(*args, timeout=timeout)

    def _image_exists(self, tag: str) -> bool:
        return _image_exists(tag)

    def _host_path(self, path: Union[str, Path]) -> str:
        """`path` on this machine as the docker host sees it: the same path here."""
        return str(path)

    def _fetch(self, source: str, local_path: Union[str, Path], *, timeout: float = 300.0) -> None:
        """`docker cp` a container's path (`name:path`) to `local_path` on this machine."""
        r = self._docker("cp", source, str(local_path), timeout=timeout)
        if r.returncode != 0:
            raise SandboxOpenError(f"docker cp {source} failed: {_tail(r.stderr or r.stdout, 1000)}")

    def export_container_path_tar(self, container: str, remote_path: str, local_tar: Path, *,
                                  timeout: float = 300.0) -> bool:
        """Stream `container:remote_path` as a tar file via host-side `docker cp -` (executes no solver binaries)."""
        local_tar.parent.mkdir(parents=True, exist_ok=True)
        with local_tar.open("wb") as handle:
            proc = subprocess.run(
                ["docker", "cp", f"{container}:{remote_path}", "-"],
                stdout=handle,
                stderr=subprocess.PIPE,
                timeout=timeout,
            )
        if proc.returncode == 0:
            return True
        local_tar.unlink(missing_ok=True)
        err = proc.stderr.decode("utf-8", errors="replace")
        if CP_MISSING_RE.search(err):
            return False
        raise SandboxOpenError(f"docker cp {container}:{remote_path} failed: {_tail(err, 1000)}")

    # -- lifecycle ------------------------------------------------------

    def open(
        self,
        image: str,
        *,
        workdir: str = "/",
        network: str = "bridge",
        volumes: Optional[dict[str, str]] = None,
        name_prefix: Optional[str] = None,
        labels: Optional[dict[str, str]] = None,
        cap_drop: Optional[Sequence[str]] = None,
        cap_add: Optional[Sequence[str]] = None,
        security_opt: Optional[Sequence[str]] = None,
        user: Optional[str] = None,
    ) -> None:
        """`image` is an already-built (or pre-pulled) image tag. Starts a
        long-lived `sleep infinity` container from it, retrying up to 3x on
        a known image-cache-race error (a concurrent prune evicted the tag
        between caller-side checks and this call). `volumes` are bind
        mounts: {host_path: "container_path[:mode]"}, mode "rw" if omitted —
        for a workspace an agent writes to directly through the host
        filesystem, without a put_file/get_file round trip per write.
        `name_prefix` (e.g. a run id) becomes the container's own name
        prefix instead of the default "sbx" — so a caller can later find/
        kill everything from one job via `docker ps --filter name=<prefix>`
        without a separate label mechanism."""
        if self._is_open:
            raise SandboxOpenError("already open — call close() first")
        prefix = _sanitize_name_prefix(name_prefix) if name_prefix else "sbx"
        name = f"{prefix}-" + re.sub(r"[^A-Za-z0-9_.-]", "-", uuid.uuid4().hex[:12])
        cfg = self.config
        extra = cfg.extra or {}
        if network == "bridge" and extra.get("network"):
            network = _ensure_network(str(extra["network"]), extra.get("network_subnet"))
        args = ["run", "-d", "--name", name, "--network", network]
        # `labels` (e.g. {"greenhouse": "1", "greenhouse.run": "<run id>"}) let a
        # caller find exactly its own containers on a host shared with other
        # agents: `docker ps --filter label=greenhouse.run=<run id>`.
        from .labels import standard_labels
        std = standard_labels(run=name_prefix if name_prefix and not os.environ.get("SANDBOX_RUN_ID") else None, extra=labels)
        for k, v in std.items():
            args += ["--label", f"{k}={v}"]
        if cfg.cpu:
            args += ["--cpus", str(cfg.cpu)]
        if cfg.memory_mb:
            args += ["--memory", f"{cfg.memory_mb}m"]
        if cfg.pids_limit:
            args += ["--pids-limit", str(cfg.pids_limit)]
        for cap in cap_drop or ():
            args += ["--cap-drop", str(cap)]
        for cap in cap_add or ():
            args += ["--cap-add", str(cap)]
        for opt in security_opt or ():
            args += ["--security-opt", str(opt)]
        if user is not None:
            args += ["--user", str(user)]
        for host_path, spec in (volumes or {}).items():
            container_path, _, mode = spec.partition(":")
            mode = mode or "rw"
            args += ["-v", f"{host_path}:{container_path}:{mode}"]
        args += [image, "sleep", "infinity"]

        last_stderr = ""
        for attempt in range(3):
            r = self._docker(*args, timeout=90)
            if r.returncode == 0:
                break
            last_stderr = _tail(r.stderr, 4000)
            if attempt == 2 or not _IMAGE_GONE_RE.search(last_stderr):
                raise SandboxOpenError(f"docker run failed to start sandbox: {last_stderr}")
            time.sleep(2 * (attempt + 1))
        else:
            raise SandboxOpenError(f"docker run failed to start sandbox: {last_stderr}")
        self._container_name = name
        self._workdir = workdir
        self._is_open = True
        self._opened_at = time.monotonic()
        self._closed_at: Optional[float] = None

    def can_open_from_dockerfile(self) -> bool:
        return True

    def _dockerfile_tag(self, context_dir, dockerfile: Optional[str]) -> str:
        ns = (self.config.extra or {}).get("image_namespace") or "sandboxes-ctx"
        return f"{ns}:{context_digest(context_dir, dockerfile)}"

    def open_from_dockerfile(
        self,
        context_dir: Union[str, Path],
        *,
        dockerfile: Optional[str] = None,
        workdir: str = "/",
        network: str = "bridge",
        name_prefix: Optional[str] = None,
        labels: Optional[dict[str, str]] = None,
        build_timeout: float = 1800.0,
        cap_drop: Optional[Sequence[str]] = None,
        cap_add: Optional[Sequence[str]] = None,
        security_opt: Optional[Sequence[str]] = None,
        user: Optional[str] = None,
    ) -> None:
        """`docker build` the context under its content tag unless that tag
        already exists locally (an unchanged context reopens instantly),
        then `open()` it. Not built through `open()`'s retry: an image-gone
        race after the existence check is `open()`'s own retry case."""
        tag = self._build_context(context_dir, dockerfile, build_timeout)
        self.open(
            tag,
            workdir=workdir,
            network=network,
            name_prefix=name_prefix,
            labels=labels,
            cap_drop=cap_drop,
            cap_add=cap_add,
            security_opt=security_opt,
            user=user,
        )

    def _build_context(self, context_dir, dockerfile: Optional[str], build_timeout: float) -> str:
        """The context's content tag, built unless it already exists locally. Builders of one tag on this host take turns
        (a file lock): parallel sessions of one task build it once instead of racing to export the same name."""
        tag = self._dockerfile_tag(context_dir, dockerfile)
        if self._image_exists(tag):
            return tag
        lock_path = Path(tempfile.gettempdir()) / f"sandboxes-build-{re.sub(r'[^A-Za-z0-9_.-]', '-', tag)}.lock"
        with open(lock_path, "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not self._image_exists(tag):
                r = self.build_sandbox_image(
                    context_dir, tag=tag, timeout=build_timeout,
                    network=(self.config.extra or {}).get("build_network"),
                    dockerfile=str(resolve_dockerfile(context_dir, dockerfile)) if dockerfile else None)
                if not r.ok and not self._image_exists(tag):     # another host process's build of the same tag won
                    raise ImageBuildError(f"docker: image build failed for {context_dir}: {r.detail}")
        return tag

    def can_open_from_compose(self) -> bool:
        return True

    def open_from_compose(
        self,
        context_dir: Union[str, Path],
        *,
        workdir: str = "/",
        network: str = "bridge",
        name_prefix: Optional[str] = None,
        labels: Optional[dict[str, str]] = None,
        build_timeout: float = 1800.0,
        cap_drop: Optional[Sequence[str]] = None,
        cap_add: Optional[Sequence[str]] = None,
        security_opt: Optional[Sequence[str]] = None,
        user: Optional[str] = None,
        sanitize_services: bool = False,
    ) -> None:
        """A Harbor multi-container environment, layered as harbor's own docker environment layers it: the
        context's Dockerfile built (content-tagged, as open_from_dockerfile) as `main`, sleeping; then the task's
        docker-compose.yaml; then infra last (the standard labels on every service, main's cpu/memory/pids limits,
        and for network "none" an internal default network: no egress, the services still reach one another).
        `up --wait` returns once every healthcheck passes and every one-shot service has exited 0; a failure takes
        the project down and raises SandboxOpenError with the services' log tails. `main` becomes the sandbox, so
        run_command, put_file, get_file and stats work as for a single container; close() removes the project and
        its volumes."""
        if self._is_open:
            raise SandboxOpenError("already open — call close() first")
        context_dir = Path(context_dir)
        task_compose = context_dir / _COMPOSE_FILE
        if not task_compose.is_file():
            raise SandboxOpenError(f"docker: {task_compose} does not exist; open_from_dockerfile opens a single container")
        tag = self._build_context(context_dir, None, build_timeout)
        prefix = _sanitize_name_prefix(name_prefix) if name_prefix else "sbx"
        project = re.sub(r"[^a-z0-9_-]", "-", f"{prefix}-{uuid.uuid4().hex[:12]}".lower())
        from .labels import standard_labels
        std = standard_labels(run=name_prefix if name_prefix and not os.environ.get("SANDBOX_RUN_ID") else None, extra=labels)
        raw_doc = yaml.safe_load(task_compose.read_text()) or {}
        services = raw_doc.get("services") or {}
        infra: dict = {"services": {name: {"labels": dict(std)} for name in {"main", *services}}}
        cfg = self.config
        limits = {"cpus": cfg.cpu, "mem_limit": f"{cfg.memory_mb}m" if cfg.memory_mb else None, "pids_limit": cfg.pids_limit}
        infra["services"]["main"].update({key: value for key, value in limits.items() if value})
        if cap_drop:
            infra["services"]["main"]["cap_drop"] = list(cap_drop)
        if cap_add:
            infra["services"]["main"]["cap_add"] = list(cap_add)
        if security_opt:
            infra["services"]["main"]["security_opt"] = list(security_opt)
        if user is not None:
            infra["services"]["main"]["user"] = str(user)
        if network == "none":
            infra["networks"] = {"default": {"internal": True}}
        files_dir = tempfile.mkdtemp(prefix=f"{project}-compose-")
        base_path, infra_path = Path(files_dir) / "main.json", Path(files_dir) / "infra.json"
        base_path.write_text(json.dumps({"services": {"main": {"image": tag, "command": ["sh", "-c", "sleep infinity"]}}}))
        infra_path.write_text(json.dumps(infra))
        # The task's relative paths (a service's build context, mounted files) resolve from environment/, as in Harbor.
        host_context = self._host_path(context_dir)
        compose_file_arg = f"{host_context}/{_COMPOSE_FILE}"
        if sanitize_services:
            from .verify.compose import sanitize_task_compose_doc
            sanitized_path = Path(files_dir) / "sanitized_task_compose.yaml"
            sanitized_path.write_text(
                yaml.safe_dump(sanitize_task_compose_doc(raw_doc, seal_networks=(network == "none")), sort_keys=False),
                encoding="utf-8",
            )
            compose_file_arg = self._host_path(sanitized_path)
        self._compose = ["compose", "-p", project, "--project-directory", host_context, "-f", self._host_path(base_path),
                         "-f", compose_file_arg, "-f", self._host_path(infra_path)]
        self._compose_dir = files_dir
        try:
            up = self._docker(*self._compose, "up", "-d", "--wait", "--wait-timeout", str(_COMPOSE_WAIT_S),
                         timeout=_COMPOSE_WAIT_S + 120)
        except subprocess.TimeoutExpired as error:
            self._close_compose()
            raise SandboxOpenError(f"docker compose up did not return within {_COMPOSE_WAIT_S + 120}s") from error
        main = self._docker(*self._compose, "ps", "-q", "main", timeout=60).stdout.strip() if up.returncode == 0 else ""
        if not main:
            logs = self._docker(*self._compose, "logs", "--no-color", "--tail", "40", timeout=120)
            self._close_compose()
            raise SandboxOpenError(f"docker compose up failed: {_tail(up.stderr, 3000)}\n"
                                   f"services' logs:\n{_tail(logs.stdout, 6000)}")
        self._container_name = main
        self._workdir = workdir
        self._is_open = True
        self._opened_at = time.monotonic()
        self._closed_at = None

    def renew_main(
        self,
        carry_paths: Sequence[str] = (),
        *,
        max_bytes: int = DEFAULT_MAX_BYTES,
        keep_archive: Optional[Path] = None,
    ) -> dict:
        """Replace a compose stack's `main` with a fresh container beside the live sidecars.

        Stops the solver's `main` FIRST (preventing network races and filesystem TOCTOU), optionally extracts
        `carry_paths` via host-side `docker cp -` (executing zero solver-owned binaries) filtered through
        `sandboxes.clean_room.filter_archive`, starts a fresh `main` (`--no-deps --use-aliases`), and unpacks the
        sanitized archive as `root` via POSIX `sh`.
        """
        if not self._compose:
            raise SandboxOpenError("renew_main: not a compose stack (open_from_compose)")
        validated = validate_clean_room_paths(list(carry_paths)) if carry_paths else []
        old = self._require_open()
        stop_res = self._docker("stop", "-t", "5", old, timeout=60)
        if stop_res.returncode != 0:
            kill_res = self._docker("kill", old, timeout=30)
            if kill_res.returncode != 0:
                raise SandboxOpenError(
                    f"renew_main: failed stopping solver main {old}: "
                    f"{_tail(stop_res.stderr or kill_res.stderr, 1000)}"
                )

        summary: dict = {"members": 0, "bytes": 0, "dropped_count": 0, "dropped": [], "archive_sha256": ""}
        with tempfile.TemporaryDirectory(prefix="sbx-cleanroom-") as tmp:
            tmp_dir = Path(tmp)
            clean_tar = tmp_dir / "clean.tar"
            if validated:
                exported: list[tuple[str, Path]] = []
                for idx, path in enumerate(validated):
                    part = tmp_dir / f"part_{idx}.tar"
                    if self.export_container_path_tar(old, path, part, timeout=300.0):
                        exported.append((path, part))
                raw_tar = tmp_dir / "raw.tar"
                merge_docker_cp_archives(exported, raw_tar)
                summary = filter_archive(raw_tar, clean_tar, validated, max_bytes=max_bytes)
                if keep_archive is not None:
                    keep_archive.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(clean_tar, keep_archive)

            run = self._docker(*self._compose, "run", "-d", "--no-deps", "--use-aliases", "main", timeout=180)
            fresh = ""
            if run.returncode == 0:
                for line in reversed(run.stdout.splitlines()):
                    candidate = line.strip()
                    if CONTAINER_ID_RE.fullmatch(candidate):
                        fresh = candidate
                        break
            if not fresh:
                raise SandboxOpenError(
                    f"docker compose run main failed: {_tail(run.stderr or run.stdout, 3000)}"
                )
            self._container_name = fresh

            if validated:
                self.put_file(clean_tar, RENEW_ARCHIVE_REMOTE, permissions="600")
                unpack_cmd = get_unpack_command(validated, RENEW_ARCHIVE_REMOTE)
                unpack_res = self.run_command(unpack_cmd, timeout=300.0, cwd="/", user="root", shell="sh -c")
                if unpack_res.exit_code != 0:
                    raise SandboxOpenError(
                        f"renew_main: unpack exited {unpack_res.exit_code}: {_tail(unpack_res.output, 1500)}"
                    )

        return {
            "solver_main": old,
            "grading_main": fresh,
            "carried_paths": validated,
            **summary,
        }

    def is_compose_service_running(self, service: str, *, timeout: float = 30.0) -> bool:
        """Return True iff `service` currently has a running container in this compose stack."""
        if not self._compose:
            return False
        res = self._docker(*self._compose, "ps", "-q", "--status", "running", service, timeout=timeout)
        return res.returncode == 0 and bool(res.stdout.strip())

    def stop_compose_service(self, service: str, *, timeout: float = 30.0) -> bool:
        """Stop one sidecar service in this compose stack (for live kill-sidecar dependency checks)."""
        if not self._compose or service == "main":
            return False
        res = self._docker(*self._compose, "stop", "-t", "3", service, timeout=timeout)
        return res.returncode == 0

    def start_compose_service(self, service: str, *, timeout: float = 120.0) -> bool:
        """Restart one previously stopped sidecar service and wait for its healthcheck (if any)."""
        if not self._compose or service == "main":
            return False
        res = self._docker(*self._compose, "start", service, timeout=timeout)
        if res.returncode != 0:
            return False
        wait_res = self._docker(*self._compose, "up", "-d", "--no-deps", "--no-recreate", "--wait", service, timeout=timeout)
        return wait_res.returncode == 0 or self.is_compose_service_running(service)

    def _close_compose(self) -> None:
        # a renewed main is a one-off container of the project: remove it with the project
        oneoff = self._docker("ps", "-aq", "--filter", f"label=com.docker.compose.project={self._compose[2]}",
                         "--filter", "label=com.docker.compose.oneoff=True", timeout=60).stdout.split()
        if oneoff:
            self._docker("rm", "-f", *oneoff, timeout=120)
        # --rmi local: the images compose built for this project (its services' own builds, named after the project).
        self._docker(*self._compose, "down", "-v", "--rmi", "local", "--remove-orphans", "--timeout", "10", timeout=300)
        shutil.rmtree(self._compose_dir, ignore_errors=True)
        self._compose = None

    def release_dockerfile_image(
        self, context_dir: Union[str, Path], *, dockerfile: Optional[str] = None
    ) -> bool:
        """`docker image rm` the context's tag; docker refuses while a
        container still uses it, which is the right answer."""
        try:
            r = self._docker("image", "rm", self._dockerfile_tag(context_dir, dockerfile), timeout=120)
        except subprocess.TimeoutExpired:
            return False
        return r.returncode == 0

    def close(self) -> None:
        if not self._is_open:
            return
        if self._compose:
            self._close_compose()
        else:
            self._docker("rm", "-f", self._container_name, timeout=60)
        self._closed_at = time.monotonic()
        self._is_open = False

    def _require_open(self) -> str:
        if not self._is_open or self._container_name is None:
            raise SandboxNotOpenError("sandbox is not open — call open() first")
        return self._container_name

    @property
    def raw_env(self) -> str:
        """The real container name this provider opened — the docker-side
        equivalent of DaytonaProvider.raw_env's escape hatch, for a caller
        that wants to run its own `docker exec`/`docker cp` directly rather
        than through run_command/put_file/get_file (e.g. a library needing
        a feature this provider doesn't wrap)."""
        return self._require_open()

    # -- files ------------------------------------------------------------

    def put_file(
        self,
        local_path: Union[str, Path],
        remote_path: str,
        *,
        mode: str = "file",
        permissions: Optional[str] = None,
    ) -> None:
        name = self._require_open()
        # docker cp always writes the new file(s) as root:root — a container
        # ending in a non-root USER (the common case) then can't read what it
        # was just given unless we chmod it back open as root explicitly
        # (docker exec --user root works reliably here; running the chmod as
        # the container's own default user would fail to chmod a file it
        # doesn't own).
        default_perm = "755" if mode == "file" else "a+rwX"
        perm = permissions or default_perm
        if mode == "dir":
            r1 = self._docker("exec", "--user", "root", name, "mkdir", "-p", remote_path, timeout=30)
            r2 = self._docker("cp", self._host_path(Path(local_path)) + "/.", f"{name}:{remote_path}/", timeout=300)
            r3 = self._docker("exec", "--user", "root", name, "chmod", "-R", perm, remote_path, timeout=60)
            for label, res in (("mkdir", r1), ("cp", r2), ("chmod", r3)):
                if res.returncode != 0:
                    raise SandboxOpenError(f"put_file({remote_path}) {label} failed: {_tail(res.stderr or res.stdout, 1000)}")
        else:
            parent = posixpath.dirname(remote_path)
            if parent and parent not in ("/", "."):
                r0 = self._docker("exec", "--user", "root", name, "mkdir", "-p", parent, timeout=30)
                if r0.returncode != 0:
                    raise SandboxOpenError(f"put_file({remote_path}) mkdir failed: {_tail(r0.stderr or r0.stdout, 1000)}")
            r1 = self._docker("cp", self._host_path(local_path), f"{name}:{remote_path}", timeout=300)
            r2 = self._docker("exec", "--user", "root", name, "chmod", perm, remote_path, timeout=30)
            for label, res in (("cp", r1), ("chmod", r2)):
                if res.returncode != 0:
                    raise SandboxOpenError(f"put_file({remote_path}) {label} failed: {_tail(res.stderr or res.stdout, 1000)}")

    def get_file(self, remote_path: str, local_path: Union[str, Path]) -> None:
        name = self._require_open()
        Path(local_path).parent.mkdir(parents=True, exist_ok=True)
        self._fetch(f"{name}:{remote_path}", local_path)

    # -- exec ---------------------------------------------------------------

    def run_command(
        self,
        command: str,
        *,
        timeout: float = 300.0,
        cwd: Optional[str] = None,
        user: Optional[str] = None,
        shell: str = "bash -lc",
    ) -> CommandResult:
        name = self._require_open()
        workdir = cwd or self._workdir
        exec_args = ["exec"]
        if user is not None:
            exec_args.extend(["--user", str(user)])
        exec_args.extend(["-w", workdir, name, *shlex.split(shell), command])
        try:
            r = self._docker(*exec_args, timeout=timeout)
        except subprocess.TimeoutExpired:
            return CommandResult(exit_code=None, output="", timed_out=True)
        return CommandResult(exit_code=r.returncode, output=_tail(r.stdout + r.stderr))

    # -- dependencies ---------------------------------------------------

    def add_dependency(self, command: str, *, note: str = "") -> None:
        self.run_command(command)
        self._dependencies.append(DependencyEntry(
            step=len(self._dependencies),
            command=command,
            note=note,
            added_at=datetime.now(timezone.utc).isoformat(),
        ))

    # -- image build / push ----------------------------------------------

    def build_sandbox_image(
        self,
        context_dir: Union[str, Path],
        *,
        tag: str,
        timeout: float = 1800.0,
        network: Optional[str] = None,
        dockerfile: Optional[str] = None,
    ) -> BuildResult:
        t0 = time.monotonic()
        args = ["build", "-t", tag]
        if network:
            # RUN steps of a build use the DEFAULT bridge; on a shared host with a /28
            # bridge that fails apt/pip with no route — `host` sidesteps it.
            args += ["--network", network]
        if dockerfile:
            args += ["-f", self._host_path(dockerfile)]
        args.append(self._host_path(context_dir))
        try:
            r = self._docker(*args, timeout=timeout)
        except subprocess.TimeoutExpired:
            return BuildResult(ok=False, image=tag,
                               detail=f"build timed out after {timeout}s",
                               seconds=time.monotonic() - t0)
        ok = r.returncode == 0
        detail = "built" if ok else _tail((r.stdout + r.stderr).strip(), 3000)
        return BuildResult(ok=ok, image=tag if ok else "", detail=detail,
                           seconds=time.monotonic() - t0)

    def push_sandbox_image(
        self,
        tag: str,
        *,
        registry: Optional[str] = None,
        timeout: float = 600.0,
    ) -> PushResult:
        t0 = time.monotonic()
        reg = registry or self.config.registry
        ref = f"{reg}/{tag}" if reg and not tag.startswith(reg) else tag
        if ref != tag:
            r = self._docker("tag", tag, ref, timeout=30)
            if r.returncode != 0:
                return PushResult(ok=False, image=ref, detail=_tail(r.stderr, 2000),
                                  seconds=time.monotonic() - t0)
        try:
            r = self._docker("push", ref, timeout=timeout)
        except subprocess.TimeoutExpired:
            return PushResult(ok=False, image=ref, detail=f"push timed out after {timeout}s",
                              seconds=time.monotonic() - t0)
        ok = r.returncode == 0
        detail = "pushed" if ok else _tail((r.stdout + r.stderr).strip(), 3000)
        return PushResult(ok=ok, image=ref if ok else "", detail=detail,
                          seconds=time.monotonic() - t0)

    # -- cost -------------------------------------------------------------

    def get_total_runtime_cost(self) -> float:
        return 0.0
