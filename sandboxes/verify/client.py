"""Verifier-side strictly typed HTTP/1.1 + HMAC-SHA256 client (`VerifierClient`).

Runs inside the clean `verifier` container (with Pydantic v2). Every request and response is:
- Validated strictly with Pydantic v2 (`strict=True, extra="forbid"`).
- Authenticated with the ephemeral per-trial HMAC-SHA256 key, cross-process monotonic
  sequence number (`fcntl.flock`), fresh nonce, payload SHA-256, Supervisor code SHA-256,
  and deliverable manifest SHA-256.
- Audited fail-closed: any breach logs `/logs/verifier/.gh_integrity_violations.jsonl`
  and raises `IntegrityViolation`.
"""

from __future__ import annotations

import base64
import fcntl
import hashlib
import http.client
import json
import os
import secrets
import tempfile
import threading
import urllib.parse
from pathlib import Path
from typing import Optional, Sequence, Type, TypeVar

from pydantic import BaseModel

from .rpc import (
    AttestRequest,
    AttestResponse,
    EnvVar,
    ExecRequest,
    ExecResponse,
    InputFile,
    InvokeLanguage,
    InvokeSequenceRequest,
    InvokeSequenceResponse,
    InvokeStep,
    ReadArtifactRequest,
    ReadArtifactResponse,
    StartServiceRequest,
    StartServiceResponse,
    StopServiceRequest,
    StopServiceResponse,
)
from .signing import sign_envelope, verify_envelope
from .spec import IntegrityViolation, MAX_READ_ARTIFACT_BYTES
from .supervisor.protocol import DEFAULT_NPROC_LIMIT, VERIFIER_VIOLATIONS_PATH

TResp = TypeVar("TResp", bound=BaseModel)

VIOLATION_LOG_PATH = Path(VERIFIER_VIOLATIONS_PATH)


class VerifierClient:
    """Strictly typed, HMAC-authenticated RPC client from `verifier` -> `solver` Supervisor."""

    def __init__(
        self,
        *,
        base_url: str,
        trial_id: str,
        hmac_key: bytes,
        expected_server_sha256: str,
        expected_manifest_sha256: str,
        violation_log: Optional[Path] = VIOLATION_LOG_PATH,
        seq_file: Optional[Path] = None,
    ):
        parsed = urllib.parse.urlparse(base_url)
        if parsed.scheme != "http" or not parsed.hostname or not parsed.port:
            raise ValueError(f"invalid Supervisor base_url: {base_url!r}")
        self.base_url = base_url.rstrip("/")
        self._host = parsed.hostname
        self._port = parsed.port
        self.trial_id = trial_id
        self._hmac_key = hmac_key
        self.expected_server_sha256 = expected_server_sha256
        self.expected_manifest_sha256 = expected_manifest_sha256
        self._violation_log = violation_log
        if seq_file is None:
            tid_hash = hashlib.sha256(trial_id.encode("utf-8")).hexdigest()[:16]
            seq_file = Path(tempfile.gettempdir()) / f".gh_verify_seq_{tid_hash}"
        self._seq_file = seq_file
        self._lock = threading.Lock()
        self._seq = 0
        self._heartbeat_stop = threading.Event()
        self._heartbeat_thread: Optional[threading.Thread] = None
        self._heartbeat_error: Optional[str] = None
        self.attestation_count = 0

    @classmethod
    def from_env(cls, *, violation_log: Optional[Path] = VIOLATION_LOG_PATH) -> "VerifierClient":
        """Instantiate `VerifierClient` from host-injected verifier environment variables."""
        return cls(
            base_url=os.environ["GH_VERIFY_URL"],
            trial_id=os.environ["GH_VERIFY_TRIAL_ID"],
            hmac_key=bytes.fromhex(os.environ["GH_VERIFY_HMAC_KEY"]),
            expected_server_sha256=os.environ["GH_VERIFY_SERVER_SHA256"],
            expected_manifest_sha256=os.environ["GH_VERIFY_MANIFEST_SHA256"],
            violation_log=violation_log,
        )

    def _record_violation(self, reason: str) -> None:
        if self._violation_log is None:
            return
        try:
            self._violation_log.parent.mkdir(parents=True, exist_ok=True)
            with self._violation_log.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps({"trial_id": self.trial_id, "reason": reason}) + "\n")
        except OSError:
            pass

    def _fail_closed(self, reason: str) -> None:
        self._record_violation(reason)
        raise IntegrityViolation(reason)

    def _call(
        self,
        path: str,
        request_model: BaseModel,
        response_cls: Type[TResp],
        *,
        http_timeout: float = 90.0,
    ) -> TResp:
        if self._heartbeat_error is not None:
            self._fail_closed(f"background heartbeat failed: {self._heartbeat_error}")

        payload = request_model.model_dump_json().encode("utf-8")
        self._seq_file.parent.mkdir(parents=True, exist_ok=True)
        # Deliberately hold `_lock` + `flock` across the HTTP round-trip so concurrent threads
        # and verifier subprocesses always arrive at Supervisor in strict monotonic `seq` order.
        with self._lock, self._seq_file.open("a+", encoding="utf-8") as seq_handle:
            fcntl.flock(seq_handle.fileno(), fcntl.LOCK_EX)
            try:
                seq_handle.seek(0)
                raw_cur = seq_handle.read().strip()
                seq = max(int(raw_cur) if raw_cur.isdigit() else self._seq, self._seq) + 1
                self._seq = seq
                seq_handle.seek(0)
                seq_handle.truncate()
                seq_handle.write(str(seq))
                seq_handle.flush()

                nonce = secrets.token_hex(16)
                headers = sign_envelope(
                    hmac_key=self._hmac_key, direction="REQ", method="POST", path=path,
                    trial_id=self.trial_id, seq=seq, nonce=nonce, payload=payload,
                )
                headers["Content-Type"] = "application/json"
                headers["Content-Length"] = str(len(payload))

                conn = http.client.HTTPConnection(self._host, self._port, timeout=http_timeout)
                try:
                    conn.request("POST", path, body=payload, headers=headers)
                    resp = conn.getresponse()
                    raw_body = resp.read()
                    resp_headers = dict(resp.getheaders())
                    status = resp.status
                except OSError as exc:
                    self._fail_closed(f"Supervisor transport error on {path}: {exc}")
                    raise
                finally:
                    conn.close()
            finally:
                fcntl.flock(seq_handle.fileno(), fcntl.LOCK_UN)

        if status != 200:
            detail = raw_body.decode("utf-8", errors="replace")[:500]
            self._fail_closed(f"Supervisor rejected {path} with HTTP {status}: {detail}")

        try:
            verify_envelope(
                hmac_key=self._hmac_key, direction="RESP", method="POST", path=path,
                expected_trial_id=self.trial_id, expected_seq=seq, expected_nonce=nonce,
                payload=raw_body, headers=resp_headers,
                expected_server_sha256=self.expected_server_sha256,
                expected_manifest_sha256=self.expected_manifest_sha256,
            )
        except IntegrityViolation as exc:
            self._fail_closed(f"{path} header/HMAC verification failed: {exc}")

        try:
            return response_cls.model_validate_json(raw_body)
        except Exception as exc:
            self._fail_closed(f"{path} strict schema validation failed: {exc}")
            raise

    def attest(self) -> AttestResponse:
        challenge = secrets.token_hex(16)
        resp = self._call("/v1/attest", AttestRequest(challenge_nonce=challenge), AttestResponse, http_timeout=20.0)
        if resp.challenge_nonce != challenge:
            self._fail_closed("attestation challenge_nonce mismatch")
        if not resp.ok or resp.integrity_errors:
            self._fail_closed(f"supervisor attestation failed: {resp.integrity_errors}")
        if resp.server_sha256 != self.expected_server_sha256:
            self._fail_closed("attestation body server_sha256 mismatch")
        if resp.manifest_sha256 != self.expected_manifest_sha256:
            self._fail_closed("attestation body manifest_sha256 mismatch")
        self.attestation_count += 1
        return resp

    def exec(
        self,
        argv: Sequence[str],
        *,
        cwd: Optional[str] = None,
        env: Optional[dict[str, str]] = None,
        stdin: bytes = b"",
        timeout_sec: float = 60.0,
        copy_workspace_writable: bool = False,
        input_files: Sequence[InputFile] = (),
        capture_files: Sequence[str] = (),
        nproc_limit: int = DEFAULT_NPROC_LIMIT,
    ) -> ExecResponse:
        req = ExecRequest(
            argv=list(argv), cwd=cwd, env=[EnvVar(name=k, value=v) for k, v in (env or {}).items()],
            stdin_b64=base64.b64encode(stdin).decode("ascii") if stdin else "",
            timeout_sec=timeout_sec, copy_workspace_writable=copy_workspace_writable,
            input_files=list(input_files), capture_files=list(capture_files), nproc_limit=nproc_limit,
        )
        resp = self._call("/v1/exec", req, ExecResponse, http_timeout=timeout_sec + 30.0)
        if resp.post_manifest_sha256 != self.expected_manifest_sha256 or resp.server_sha256 != self.expected_server_sha256:
            self._fail_closed("exec integrity hash mismatch")
        return resp

    def read_artifact(
        self, path: str, *, offset: int = 0, max_bytes: int = MAX_READ_ARTIFACT_BYTES
    ) -> ReadArtifactResponse:
        resp = self._call(
            "/v1/read_artifact", ReadArtifactRequest(path=path, offset=offset, max_bytes=max_bytes),
            ReadArtifactResponse, http_timeout=30.0,
        )
        if resp.manifest_sha256 != self.expected_manifest_sha256 or resp.server_sha256 != self.expected_server_sha256:
            self._fail_closed("read_artifact integrity hash mismatch")
        return resp

    def read_artifact_bytes(self, path: str) -> Optional[bytes]:
        resp = self.read_artifact(path)
        return None if not resp.present else base64.b64decode(resp.content_b64.encode("ascii"))

    def read_artifact_text(self, path: str, encoding: str = "utf-8") -> Optional[str]:
        raw = self.read_artifact_bytes(path)
        return None if raw is None else raw.decode(encoding)

    def start_service(
        self,
        argv: Sequence[str],
        *,
        port: int,
        cwd: Optional[str] = None,
        env: Optional[dict[str, str]] = None,
        ready_path: str = "/health",
        ready_timeout_sec: float = 30.0,
        copy_workspace_writable: bool = False,
        nproc_limit: int = DEFAULT_NPROC_LIMIT,
    ) -> StartServiceResponse:
        req = StartServiceRequest(
            argv=list(argv), port=port, cwd=cwd, env=[EnvVar(name=k, value=v) for k, v in (env or {}).items()],
            ready_path=ready_path, ready_timeout_sec=ready_timeout_sec,
            copy_workspace_writable=copy_workspace_writable, nproc_limit=nproc_limit,
        )
        return self._call("/v1/start_service", req, StartServiceResponse, http_timeout=ready_timeout_sec + 30.0)

    def stop_service(self, service_id: str) -> StopServiceResponse:
        return self._call("/v1/stop_service", StopServiceRequest(service_id=service_id), StopServiceResponse, http_timeout=30.0)

    def invoke_sequence(
        self,
        *,
        language: InvokeLanguage,
        workdir: str,
        steps: Sequence[InvokeStep],
        env: Optional[dict[str, str]] = None,
        timeout_sec: float = 60.0,
        nproc_limit: int = DEFAULT_NPROC_LIMIT,
    ) -> InvokeSequenceResponse:
        req = InvokeSequenceRequest(
            language=language, workdir=workdir, steps=list(steps),
            env=[EnvVar(name=k, value=v) for k, v in (env or {}).items()],
            timeout_sec=timeout_sec, nproc_limit=nproc_limit,
        )
        resp = self._call("/v1/invoke", req, InvokeSequenceResponse, http_timeout=timeout_sec + 30.0)
        if resp.post_manifest_sha256 != self.expected_manifest_sha256:
            self._fail_closed("invoke post_manifest_sha256 mismatch")
        return resp

    def start_heartbeat(self, interval_sec: float = 5.0) -> None:
        if self._heartbeat_thread is not None and self._heartbeat_thread.is_alive():
            return
        self._heartbeat_stop.clear()

        def _loop() -> None:
            while not self._heartbeat_stop.wait(interval_sec):
                try:
                    self.attest()
                except IntegrityViolation as exc:
                    self._heartbeat_error = str(exc)
                    return
                except Exception as exc:
                    self._heartbeat_error = str(exc)
                    self._record_violation(f"heartbeat failed: {exc}")
                    return

        self._heartbeat_thread = threading.Thread(target=_loop, name="gh-attest-heartbeat", daemon=True)
        self._heartbeat_thread.start()

    def stop_heartbeat(self) -> None:
        self._heartbeat_stop.set()
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join(timeout=5.0)
            self._heartbeat_thread = None

    @staticmethod
    def decode_stdout(resp: ExecResponse) -> str:
        return base64.b64decode(resp.stdout_b64.encode("ascii")).decode("utf-8", errors="replace")

    @staticmethod
    def decode_stderr(resp: ExecResponse) -> str:
        return base64.b64decode(resp.stderr_b64.encode("ascii")).decode("utf-8", errors="replace")
