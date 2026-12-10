"""Stdlib-only managed service lifecycle (`ServiceManager`) for `/v1/start_service` and `/v1/stop_service`."""

from __future__ import annotations

import http.client
import os
import shutil
import signal
import socket
import subprocess
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Sequence

if __package__:
    from .integrity import kill_stray_worker_procs, open_regular_nofollow, read_fd_bounded
    from .protocol import MAX_STDOUT_BYTES
else:
    from integrity import kill_stray_worker_procs, open_regular_nofollow, read_fd_bounded
    from protocol import MAX_STDOUT_BYTES


@dataclass
class ManagedService:
    """Tracks one live solver HTTP/TCP service spawned under `worker_uid`."""

    service_id: str
    proc: subprocess.Popen[bytes]
    port: int
    req_dir: Path

    @property
    def pgid(self) -> int:
        return self.proc.pid

    @property
    def logs_dir(self) -> Path:
        return self.req_dir / "meta" / "logs"

    @property
    def stdout_path(self) -> Path:
        return self.logs_dir / "service_stdout.log"

    @property
    def stderr_path(self) -> Path:
        return self.logs_dir / "service_stderr.log"


@dataclass(frozen=True)
class ServiceStartResult:
    service_id: str
    pid: int
    port: int
    ready: bool
    stdout: bytes
    stderr: bytes


@dataclass(frozen=True)
class ServiceStopResult:
    service_id: str
    stopped: bool
    exit_code: int | None
    stdout: bytes
    stderr: bytes


def _read_bounded(base_dir: Path, filename: str, limit: int = MAX_STDOUT_BYTES) -> bytes:
    opened = open_regular_nofollow(base_dir, filename)
    if opened is None:
        return b""
    fd, _ = opened
    return read_fd_bounded(fd, limit)


class ServiceManager:
    """Starts, readiness-probes, and stops solver-owned services as unprivileged `worker_uid`."""

    def __init__(self, worker_uid: int):
        self.worker_uid = worker_uid
        self.services: dict[str, ManagedService] = {}

    def protected_pgids(self) -> set[int]:
        return {svc.pgid for svc in self.services.values() if svc.proc.poll() is None}

    def start(
        self,
        *,
        seq: int,
        argv: Sequence[str],
        port: int,
        cwd: str,
        env: dict[str, str],
        req_dir: Path,
        preexec_fn: Callable[[], None],
        ready_path: str,
        ready_timeout_sec: float,
    ) -> ServiceStartResult:
        svc_id = f"svc_{seq}_{uuid.uuid4().hex[:8]}"
        logs_dir = req_dir / "meta" / "logs"
        logs_dir.mkdir(parents=True, exist_ok=True)
        if os.geteuid() == 0:
            os.chown(logs_dir, 0, 0)
        os.chmod(logs_dir, 0o700)
        out_path = logs_dir / "service_stdout.log"
        err_path = logs_dir / "service_stderr.log"
        out_fd = os.open(str(out_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        try:
            err_fd = os.open(str(err_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        except BaseException:
            os.close(out_fd)
            raise
        out_f = os.fdopen(out_fd, "wb")
        try:
            err_f = os.fdopen(err_fd, "wb")
        except BaseException:
            out_f.close()
            os.close(err_fd)
            raise
        with out_f, err_f:
            proc = subprocess.Popen(
                list(argv),
                stdin=subprocess.DEVNULL,
                stdout=out_f,
                stderr=err_f,
                cwd=cwd,
                env=env,
                close_fds=True,
                preexec_fn=preexec_fn,
            )
        svc = ManagedService(service_id=svc_id, proc=proc, port=port, req_dir=req_dir)
        self.services[svc_id] = svc

        ready = self._wait_ready(proc, port, ready_path, ready_timeout_sec)
        return ServiceStartResult(
            service_id=svc_id,
            pid=proc.pid,
            port=port,
            ready=ready,
            stdout=_read_bounded(svc.logs_dir, "service_stdout.log"),
            stderr=_read_bounded(svc.logs_dir, "service_stderr.log"),
        )

    def _wait_ready(
        self, proc: subprocess.Popen[bytes], port: int, ready_path: str, ready_timeout_sec: float
    ) -> bool:
        deadline = time.monotonic() + max(0.5, min(ready_timeout_sec, 120.0))
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                return False
            try:
                if ready_path:
                    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1.0)
                    try:
                        conn.request("GET", ready_path)
                        resp = conn.getresponse()
                        resp.read()
                        if resp.status < 500:
                            return True
                    finally:
                        conn.close()
                else:
                    with socket.create_connection(("127.0.0.1", port), timeout=1.0):
                        return True
            except OSError:
                time.sleep(0.15)
        return False

    def stop(self, service_id: str) -> ServiceStopResult:
        svc = self.services.pop(service_id, None)
        if svc is None:
            return ServiceStopResult(service_id=service_id, stopped=False, exit_code=None, stdout=b"", stderr=b"")
        try:
            os.killpg(svc.pgid, signal.SIGKILL)
        except OSError:
            pass
        try:
            svc.proc.wait(timeout=5)
        except Exception:
            pass
        kill_stray_worker_procs(self.worker_uid, self.protected_pgids())
        out_b = _read_bounded(svc.logs_dir, "service_stdout.log")
        err_b = _read_bounded(svc.logs_dir, "service_stderr.log")
        exit_code = int(svc.proc.returncode) if svc.proc.returncode is not None else None
        shutil.rmtree(svc.req_dir, ignore_errors=True)
        return ServiceStopResult(service_id=service_id, stopped=True, exit_code=exit_code, stdout=out_b, stderr=err_b)

    def stop_all(self) -> None:
        for svc_id in list(self.services.keys()):
            self.stop(svc_id)
        kill_stray_worker_procs(self.worker_uid, set())
