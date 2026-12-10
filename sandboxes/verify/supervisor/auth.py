"""Stdlib-only HMAC authentication and replay protection for Supervisor."""

from __future__ import annotations

import hashlib
import hmac
import threading
from dataclasses import dataclass
from typing import Mapping

if __package__:
    from .protocol import (
        HEADER_HMAC_SHA256,
        HEADER_MANIFEST_SHA256,
        HEADER_NONCE,
        HEADER_PAYLOAD_SHA256,
        HEADER_PROTOCOL,
        HEADER_SEQ,
        HEADER_SERVER_SHA256,
        HEADER_TRIAL_ID,
        VERIFY_PROTOCOL_VERSION,
        build_signing_string,
        sha256_bytes,
    )
else:
    from protocol import (
        HEADER_HMAC_SHA256,
        HEADER_MANIFEST_SHA256,
        HEADER_NONCE,
        HEADER_PAYLOAD_SHA256,
        HEADER_PROTOCOL,
        HEADER_SEQ,
        HEADER_SERVER_SHA256,
        HEADER_TRIAL_ID,
        VERIFY_PROTOCOL_VERSION,
        build_signing_string,
        sha256_bytes,
    )


@dataclass(frozen=True)
class VerifiedRequest:
    """Validated sequence number and nonce extracted from an authenticated request."""

    seq: int
    nonce: str


class RequestAuthenticator:
    """Enforces monotonic sequence numbers, unique nonces, payload SHA-256, and HMAC-SHA256."""

    def __init__(self, trial_id: str, hmac_key: bytes):
        self.trial_id = trial_id
        self.hmac_key = hmac_key
        self._lock = threading.Lock()
        self.last_seq = 0
        self.seen_nonces: set[str] = set()

    def verify_request(self, method: str, path: str, headers: Mapping[str, str], body: bytes) -> VerifiedRequest:
        lower = {k.lower(): v for k, v in headers.items()}
        if lower.get(HEADER_PROTOCOL.lower(), "") != VERIFY_PROTOCOL_VERSION:
            raise PermissionError("bad protocol")
        trial_id = lower.get(HEADER_TRIAL_ID.lower(), "")
        if not hmac.compare_digest(trial_id, self.trial_id):
            raise PermissionError("bad trial_id")
        try:
            seq = int(lower.get(HEADER_SEQ.lower(), ""))
        except ValueError as exc:
            raise PermissionError("non-integer seq") from exc
        if seq <= 0:
            raise PermissionError("seq must be positive")
        nonce = lower.get(HEADER_NONCE.lower(), "")
        if not nonce or len(nonce) > 256:
            raise PermissionError("invalid nonce")
        actual_sha = sha256_bytes(body)
        if not hmac.compare_digest(lower.get(HEADER_PAYLOAD_SHA256.lower(), ""), actual_sha):
            raise PermissionError("payload sha256 mismatch")

        msg = build_signing_string(
            direction="REQ", method=method, path=path, trial_id=trial_id,
            seq=seq, nonce=nonce, payload_sha256=actual_sha,
        )
        expected_mac = hmac.new(self.hmac_key, msg, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(lower.get(HEADER_HMAC_SHA256.lower(), ""), expected_mac):
            raise PermissionError("HMAC mismatch")

        with self._lock:
            if seq <= self.last_seq:
                raise PermissionError(f"non-monotonic seq {seq} <= {self.last_seq}")
            if nonce in self.seen_nonces:
                raise PermissionError("replayed nonce")
            self.last_seq = seq
            self.seen_nonces.add(nonce)
        return VerifiedRequest(seq=seq, nonce=nonce)

    def sign_response(
        self,
        *,
        method: str,
        path: str,
        seq: int,
        nonce: str,
        payload: bytes,
        server_sha256: str,
        manifest_sha256: str,
    ) -> dict[str, str]:
        payload_sha = sha256_bytes(payload)
        msg = build_signing_string(
            direction="RESP", method=method, path=path, trial_id=self.trial_id,
            seq=seq, nonce=nonce, payload_sha256=payload_sha,
            server_sha256=server_sha256, manifest_sha256=manifest_sha256,
        )
        mac = hmac.new(self.hmac_key, msg, hashlib.sha256).hexdigest()
        return {
            HEADER_PROTOCOL: VERIFY_PROTOCOL_VERSION,
            HEADER_TRIAL_ID: self.trial_id,
            HEADER_SEQ: str(seq),
            HEADER_NONCE: nonce,
            HEADER_PAYLOAD_SHA256: payload_sha,
            HEADER_SERVER_SHA256: server_sha256,
            HEADER_MANIFEST_SHA256: manifest_sha256,
            HEADER_HMAC_SHA256: mac,
        }
