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
    from .integrity import kill_stray_worker_procs
    from .protocol import MAX_STDOUT_BYTES
else:
    from integrity import kill_stray_worker_procs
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
    def stdout_path(self) -> Path:
        return self.req_dir / "service_stdout.log"

    @property
    def stderr_path(self) -> Path:
        return self.req_dir / "service_stderr.log"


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


def _read_bounded(path: Path, limit: int = MAX_STDOUT_BYTES) -> bytes:
    return path.read_bytes()[:limit] if path.is_file() else b""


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
        with (req_dir / "service_stdout.log").open("wb") as out_f, (req_dir / "service_stderr.log").open("wb") as err_f:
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
            stdout=_read_bounded(svc.stdout_path),
            stderr=_read_bounded(svc.stderr_path),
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
        out_b = _read_bounded(svc.stdout_path)
        err_b = _read_bounded(svc.stderr_path)
        exit_code = int(svc.proc.returncode) if svc.proc.returncode is not None else None
        shutil.rmtree(svc.req_dir, ignore_errors=True)
        return ServiceStopResult(service_id=service_id, stopped=True, exit_code=exit_code, stdout=out_b, stderr=err_b)

    def stop_all(self) -> None:
        for svc_id in list(self.services.keys()):
            self.stop(svc_id)
        kill_stray_worker_procs(self.worker_uid, set())
