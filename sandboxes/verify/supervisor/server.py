#!/usr/bin/env python3
"""Host-injected Verification Supervisor HTTP server (100% stdlib-only).

Runs inside the fresh verification `solver` container:
- Loads ephemeral HMAC key from `0400` file, unlinks it immediately (fail-fast), and sets `PR_SET_DUMPABLE=0`.
- Authenticates every request via `RequestAuthenticator` (case-insensitive headers, monotonic seq, HMAC-SHA256).
- Re-hashes its own code + every extracted artifact on disk before/after every execution.
- Delegates all solver execution to `WorkerExecutor` (unprivileged `UID 65533`).
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import signal
import stat
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

if __package__:
    from .auth import RequestAuthenticator
    from .executor import WorkerExecutor, bounded_bytes
    from .integrity import (
        compute_server_sha256,
        load_manifest,
        prctl_hardening,
        sha256_file,
        verify_disk_manifest,
    )
    from .protocol import MAX_REQUEST_BYTES, MAX_STDERR_BYTES, MAX_STDOUT_BYTES, SUPERVISOR_AUDIT_PATH, sha256_bytes
    from .wire import (
        AuditLogEntry,
        DispatchResult,
        IntegrityCheckResult,
        ParsedAttestRequest,
        ParsedExecRequest,
        ParsedInvokeRequest,
        ParsedReadArtifactRequest,
        ParsedStartServiceRequest,
        ParsedStopServiceRequest,
    )
else:
    # Under `python3 -I`, script dir is not on sys.path; add read-only supervisor dir explicitly.
    _SUPERVISOR_DIR = str(Path(__file__).resolve().parent)
    if _SUPERVISOR_DIR not in sys.path:
        sys.path.insert(0, _SUPERVISOR_DIR)

    from auth import RequestAuthenticator  # noqa: E402
    from executor import WorkerExecutor, bounded_bytes  # noqa: E402
    from integrity import (  # noqa: E402
        compute_server_sha256,
        load_manifest,
        prctl_hardening,
        sha256_file,
        verify_disk_manifest,
    )
    from protocol import MAX_REQUEST_BYTES, MAX_STDERR_BYTES, MAX_STDOUT_BYTES, SUPERVISOR_AUDIT_PATH, sha256_bytes  # noqa: E402
    from wire import (  # noqa: E402
        AuditLogEntry,
        DispatchResult,
        IntegrityCheckResult,
        ParsedAttestRequest,
        ParsedExecRequest,
        ParsedInvokeRequest,
        ParsedReadArtifactRequest,
        ParsedStartServiceRequest,
        ParsedStopServiceRequest,
    )


class SupervisorState:
    """Holds trial integrity state, thread-safe audit writer, authenticator, and endpoint dispatch."""

    def __init__(
        self,
        *,
        trial_id: str,
        hmac_key: bytes,
        supervisor_dir: Path,
        manifest_path: Path,
        audit_path: Path,
        supervisor_port: int,
        worker_uid: int,
        worker_gid: int,
        base_path_env: str,
    ):
        self.supervisor_dir = supervisor_dir
        self.audit_path = audit_path
        self.supervisor_port = supervisor_port
        self.worker_uid = worker_uid
        self.started_at = time.monotonic()

        loaded = load_manifest(manifest_path)
        self.manifest_entries = loaded.entries
        self.manifest_by_path = {entry.path: entry for entry in self.manifest_entries}
        self.expected_manifest_sha256 = loaded.expected_sha256
        self.expected_server_sha256 = compute_server_sha256(supervisor_dir)

        disk_check = verify_disk_manifest(self.manifest_entries)
        if disk_check.errors or disk_check.manifest_sha256 != self.expected_manifest_sha256:
            raise RuntimeError(
                f"Startup manifest verification failed: sha={disk_check.manifest_sha256} "
                f"expected={self.expected_manifest_sha256} errors={disk_check.errors}"
            )

        self.auth = RequestAuthenticator(trial_id, hmac_key)
        self.executor = WorkerExecutor(
            supervisor_dir=supervisor_dir,
            manifest_entries=self.manifest_entries,
            worker_uid=worker_uid,
            worker_gid=worker_gid,
            base_path_env=base_path_env,
        )
        self._lock = threading.Lock()
        self.tamper_errors: list[str] = []

    def record_audit(self, entry: AuditLogEntry) -> None:
        line = json.dumps(entry.to_json_dict(), sort_keys=True) + "\n"
        with self._lock:
            self.audit_path.parent.mkdir(parents=True, exist_ok=True)
            with self.audit_path.open("a", encoding="utf-8") as handle:
                handle.write(line)

    def snapshot_tamper_errors(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(self.tamper_errors)

    def check_integrity(self) -> IntegrityCheckResult:
        errors: list[str] = []
        server_sha = compute_server_sha256(self.supervisor_dir)
        if server_sha != self.expected_server_sha256:
            errors.append(f"supervisor code modified: {server_sha} != {self.expected_server_sha256}")
        disk = verify_disk_manifest(self.manifest_entries)
        if disk.manifest_sha256 != self.expected_manifest_sha256:
            errors.append(f"deliverable manifest drifted: {disk.manifest_sha256} != {self.expected_manifest_sha256}")
        errors.extend(disk.errors)
        if errors:
            with self._lock:
                for err in errors:
                    if err not in self.tamper_errors:
                        self.tamper_errors.append(err)
        return IntegrityCheckResult(server_sha256=server_sha, manifest_sha256=disk.manifest_sha256, errors=tuple(errors))

    def dispatch(self, path: str, seq: int, data: dict[str, Any]) -> DispatchResult:
        if path == "/v1/attest":
            return self._handle_attest(seq, ParsedAttestRequest.parse(data))
        if path == "/v1/read_artifact":
            return self._handle_read_artifact(ParsedReadArtifactRequest.parse(data))
        if path == "/v1/exec":
            return self._handle_exec(seq, ParsedExecRequest.parse(data))
        if path == "/v1/start_service":
            return self._handle_start_service(seq, ParsedStartServiceRequest.parse(data))
        if path == "/v1/stop_service":
            return self._handle_stop_service(ParsedStopServiceRequest.parse(data))
        if path == "/v1/invoke":
            return self._handle_invoke(seq, ParsedInvokeRequest.parse(data))
        raise LookupError(f"unknown endpoint: {path}")

    def _handle_attest(self, seq: int, req: ParsedAttestRequest) -> DispatchResult:
        chk = self.check_integrity()
        body = {
            "ok": not chk.errors,
            "server_sha256": chk.server_sha256,
            "manifest_sha256": chk.manifest_sha256,
            "supervisor_uid": os.getuid(),
            "worker_uid": self.worker_uid,
            "uptime_sec": round(time.monotonic() - self.started_at, 4),
            "seq": seq,
            "challenge_nonce": req.challenge_nonce,
            "integrity_errors": list(chk.errors),
        }
        return DispatchResult(body, chk.server_sha256, chk.manifest_sha256)

    def _handle_read_artifact(self, req: ParsedReadArtifactRequest) -> DispatchResult:
        entry = self.manifest_by_path.get(req.path)
        if entry is None:
            raise PermissionError(f"path {req.path!r} is not an enumerated verification artifact")
        chk = self.check_integrity()
        if not entry.present or not Path(req.path).is_file():
            body = {
                "path": req.path, "present": False, "size_bytes": 0, "offset": req.offset, "content_b64": "",
                "file_sha256": "", "truncated": False, "manifest_sha256": chk.manifest_sha256, "server_sha256": chk.server_sha256,
            }
            return DispatchResult(body, chk.server_sha256, chk.manifest_sha256)
        if not stat.S_ISREG(os.lstat(req.path).st_mode):
            raise PermissionError(f"artifact {req.path!r} is not a regular file")
        digest = sha256_file(Path(req.path))
        with open(req.path, "rb") as handle:
            handle.seek(req.offset)
            chunk = handle.read(req.max_bytes + 1)
        body = {
            "path": req.path, "present": True, "size_bytes": digest.size_bytes, "offset": req.offset,
            "content_b64": base64.b64encode(chunk[:req.max_bytes]).decode("ascii"),
            "file_sha256": digest.sha256, "truncated": len(chunk) > req.max_bytes,
            "manifest_sha256": chk.manifest_sha256, "server_sha256": chk.server_sha256,
        }
        return DispatchResult(body, chk.server_sha256, chk.manifest_sha256)

    def _require_pre_integrity(self, endpoint: str) -> None:
        pre = self.check_integrity()
        if pre.errors:
            raise PermissionError(f"pre-{endpoint} integrity check failed: {'; '.join(pre.errors)}")

    def _handle_exec(self, seq: int, req: ParsedExecRequest) -> DispatchResult:
        self._require_pre_integrity("exec")
        outcome = self.executor.run_exec(seq, req)
        out = bounded_bytes(outcome.process.stdout, MAX_STDOUT_BYTES)
        err = bounded_bytes(outcome.process.stderr, MAX_STDERR_BYTES)
        chk = self.check_integrity()
        body = {
            "exit_code": outcome.process.exit_code,
            "timed_out": outcome.process.timed_out,
            "stdout_b64": base64.b64encode(out.data).decode("ascii"),
            "stderr_b64": base64.b64encode(err.data).decode("ascii"),
            "stdout_sha256": sha256_bytes(out.data),
            "stderr_sha256": sha256_bytes(err.data),
            "stdout_truncated": out.truncated,
            "stderr_truncated": err.truncated,
            "duration_sec": outcome.process.duration_sec,
            "captured_files": [c.to_json_dict() for c in outcome.captured_files],
            "post_manifest_sha256": chk.manifest_sha256,
            "server_sha256": chk.server_sha256,
        }
        return DispatchResult(body, chk.server_sha256, chk.manifest_sha256)

    def _handle_start_service(self, seq: int, req: ParsedStartServiceRequest) -> DispatchResult:
        if req.port == self.supervisor_port:
            raise PermissionError("service port cannot collide with supervisor port")
        self._require_pre_integrity("start_service")
        res = self.executor.start_service(seq, req)
        chk = self.check_integrity()
        body = {
            "service_id": res.service_id, "pid": res.pid, "port": res.port, "ready": res.ready,
            "startup_stdout_b64": base64.b64encode(res.stdout).decode("ascii"),
            "startup_stderr_b64": base64.b64encode(res.stderr).decode("ascii"),
            "manifest_sha256": chk.manifest_sha256, "server_sha256": chk.server_sha256,
        }
        return DispatchResult(body, chk.server_sha256, chk.manifest_sha256)

    def _handle_stop_service(self, req: ParsedStopServiceRequest) -> DispatchResult:
        self._require_pre_integrity("stop_service")
        res = self.executor.stop_service(req.service_id)
        chk = self.check_integrity()
        body = {
            "service_id": res.service_id, "stopped": res.stopped, "exit_code": res.exit_code,
            "stdout_b64": base64.b64encode(res.stdout).decode("ascii"),
            "stderr_b64": base64.b64encode(res.stderr).decode("ascii"),
            "manifest_sha256": chk.manifest_sha256, "server_sha256": chk.server_sha256,
        }
        return DispatchResult(body, chk.server_sha256, chk.manifest_sha256)

    def _handle_invoke(self, seq: int, req: ParsedInvokeRequest) -> DispatchResult:
        self._require_pre_integrity("invoke")
        res = self.executor.run_invoke(seq, req)
        out = bounded_bytes(res.process.stdout, MAX_STDOUT_BYTES)
        err = bounded_bytes(res.process.stderr, MAX_STDERR_BYTES)
        chk = self.check_integrity()
        body = {
            "ok": res.ok, "results": list(res.results),
            "stdout_b64": base64.b64encode(out.data).decode("ascii"),
            "stderr_b64": base64.b64encode(err.data).decode("ascii"),
            "duration_sec": res.process.duration_sec,
            "post_manifest_sha256": chk.manifest_sha256, "server_sha256": chk.server_sha256,
        }
        return DispatchResult(body, chk.server_sha256, chk.manifest_sha256)


def make_handler(state: SupervisorState) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_error_json(self, code: int, message: str) -> None:
            body = json.dumps({"error": message}).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self) -> None:
            raw_len = self.headers.get("Content-Length")
            if raw_len is None or not raw_len.isdigit():
                self._send_error_json(400, "missing Content-Length")
                return
            length = int(raw_len)
            if length > MAX_REQUEST_BYTES:
                self._send_error_json(413, "request too large")
                return
            body = self.rfile.read(length) if length > 0 else b""
            try:
                verified = state.auth.verify_request("POST", self.path, dict(self.headers.items()), body)
            except PermissionError as exc:
                state.record_audit(AuditLogEntry(event="auth_denied", ts=time.time(), path=self.path, reason=str(exc)))
                self._send_error_json(403, str(exc))
                return
            try:
                data = json.loads(body.decode("utf-8")) if body else {}
                if not isinstance(data, dict):
                    raise ValueError("JSON body must be an object")
            except Exception as exc:
                self._send_error_json(400, f"invalid JSON: {exc}")
                return
            try:
                res = state.dispatch(self.path, verified.seq, data)
            except LookupError as exc:
                self._send_error_json(404, str(exc))
                return
            except PermissionError as exc:
                state.record_audit(AuditLogEntry(event="perm_denied", ts=time.time(), path=self.path, seq=verified.seq, reason=str(exc)))
                self._send_error_json(403, str(exc))
                return
            except ValueError as exc:
                self._send_error_json(400, str(exc))
                return
            except Exception as exc:
                state.record_audit(AuditLogEntry(event="internal_error", ts=time.time(), path=self.path, seq=verified.seq, reason=str(exc)))
                self._send_error_json(500, f"supervisor error: {exc}")
                return

            payload = json.dumps(res.body, separators=(",", ":")).encode("utf-8")
            signed_headers = state.auth.sign_response(
                method="POST", path=self.path, seq=verified.seq, nonce=verified.nonce,
                payload=payload, server_sha256=res.server_sha256, manifest_sha256=res.manifest_sha256,
            )
            state.record_audit(AuditLogEntry(
                event="ok", ts=time.time(), path=self.path, seq=verified.seq,
                server_sha256=res.server_sha256, manifest_sha256=res.manifest_sha256,
                tamper_errors=state.snapshot_tamper_errors(),
            ))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            for k, v in signed_headers.items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(payload)

    return Handler


def main() -> int:
    parser = argparse.ArgumentParser(description="Greenhouse Verification Supervisor")
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--trial-id", required=True)
    parser.add_argument("--key-file", required=True)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--audit-log", default=SUPERVISOR_AUDIT_PATH)
    parser.add_argument("--worker-uid", type=int, default=65533)
    parser.add_argument("--worker-gid", type=int, default=65533)
    args = parser.parse_args()

    prctl_hardening(no_new_privs=False)
    key_path = Path(args.key_file)
    hmac_key = bytes.fromhex(key_path.read_text(encoding="utf-8").strip())
    key_path.unlink()  # Fail fast if ephemeral key cannot be removed from disk.

    state = SupervisorState(
        trial_id=args.trial_id,
        hmac_key=hmac_key,
        supervisor_dir=Path(__file__).resolve().parent,
        manifest_path=Path(args.manifest),
        audit_path=Path(args.audit_log),
        supervisor_port=args.port,
        worker_uid=args.worker_uid,
        worker_gid=args.worker_gid,
        base_path_env=os.environ.get("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"),
    )
    state.record_audit(AuditLogEntry(
        event="started", ts=time.time(),
        server_sha256=state.expected_server_sha256, manifest_sha256=state.expected_manifest_sha256,
        uid=os.getuid(), worker_uid=args.worker_uid,
    ))

    server = ThreadingHTTPServer((args.bind, args.port), make_handler(state))
    server.daemon_threads = True

    def _shutdown(_signum: int, _frame: Any) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, _shutdown)
    signal.signal(signal.SIGINT, _shutdown)
    try:
        server.serve_forever()
    finally:
        state.executor.stop_all_services()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
