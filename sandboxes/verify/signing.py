"""Canonical HMAC-SHA256 request/response envelope signing and verification."""

from __future__ import annotations

import hashlib
import hmac
from dataclasses import dataclass
from typing import Literal, Mapping

from .spec import IntegrityViolation
from .supervisor.protocol import (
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
class VerifiedEnvelope:
    """Validated cryptographic envelope headers extracted from a verified HTTP message."""

    seq: int
    nonce: str
    server_sha256: str
    manifest_sha256: str


def sign_envelope(
    *,
    hmac_key: bytes,
    direction: Literal["REQ", "RESP"],
    method: str,
    path: str,
    trial_id: str,
    seq: int,
    nonce: str,
    payload: bytes,
    server_sha256: str = "",
    manifest_sha256: str = "",
) -> dict[str, str]:
    """Build signed HTTP headers for a request or response payload."""
    payload_sha = sha256_bytes(payload)
    msg = build_signing_string(
        direction=direction,
        method=method,
        path=path,
        trial_id=trial_id,
        seq=seq,
        nonce=nonce,
        payload_sha256=payload_sha,
        server_sha256=server_sha256,
        manifest_sha256=manifest_sha256,
    )
    mac = hmac.new(hmac_key, msg, hashlib.sha256).hexdigest()
    headers = {
        HEADER_PROTOCOL: VERIFY_PROTOCOL_VERSION,
        HEADER_TRIAL_ID: trial_id,
        HEADER_SEQ: str(seq),
        HEADER_NONCE: nonce,
        HEADER_PAYLOAD_SHA256: payload_sha,
        HEADER_HMAC_SHA256: mac,
    }
    if direction == "RESP":
        headers[HEADER_SERVER_SHA256] = server_sha256
        headers[HEADER_MANIFEST_SHA256] = manifest_sha256
    return headers


def _require_header(lower_headers: dict[str, str], name: str) -> str:
    val = lower_headers.get(name.lower())
    if not val:
        raise IntegrityViolation(f"missing required header {name}")
    return val


def verify_envelope(
    *,
    hmac_key: bytes,
    direction: Literal["REQ", "RESP"],
    method: str,
    path: str,
    expected_trial_id: str,
    expected_seq: int | None,
    expected_nonce: str | None,
    payload: bytes,
    headers: Mapping[str, str],
    expected_server_sha256: str | None = None,
    expected_manifest_sha256: str | None = None,
) -> VerifiedEnvelope:
    """Validate protocol headers, SHA-256 bindings, and HMAC-SHA256 in constant time."""
    lower = {k.lower(): v for k, v in headers.items()}

    proto = _require_header(lower, HEADER_PROTOCOL)
    if proto != VERIFY_PROTOCOL_VERSION:
        raise IntegrityViolation(f"protocol mismatch: {proto!r} != {VERIFY_PROTOCOL_VERSION!r}")

    trial_id = _require_header(lower, HEADER_TRIAL_ID)
    if not hmac.compare_digest(trial_id, expected_trial_id):
        raise IntegrityViolation(f"trial_id mismatch: {trial_id!r} != {expected_trial_id!r}")

    raw_seq = _require_header(lower, HEADER_SEQ)
    try:
        seq = int(raw_seq)
    except ValueError as exc:
        raise IntegrityViolation(f"invalid seq header: {raw_seq!r}") from exc
    if seq <= 0:
        raise IntegrityViolation(f"seq must be positive, got {seq}")
    if expected_seq is not None and seq != expected_seq:
        raise IntegrityViolation(f"seq mismatch: {seq} != {expected_seq}")

    nonce = _require_header(lower, HEADER_NONCE)
    if expected_nonce is not None and not hmac.compare_digest(nonce, expected_nonce):
        raise IntegrityViolation(f"nonce mismatch: {nonce!r} != {expected_nonce!r}")

    payload_sha = _require_header(lower, HEADER_PAYLOAD_SHA256)
    actual_sha = sha256_bytes(payload)
    if not hmac.compare_digest(payload_sha, actual_sha):
        raise IntegrityViolation(f"payload SHA-256 mismatch: header={payload_sha} actual={actual_sha}")

    server_sha = ""
    manifest_sha = ""
    if direction == "RESP":
        server_sha = _require_header(lower, HEADER_SERVER_SHA256)
        manifest_sha = _require_header(lower, HEADER_MANIFEST_SHA256)
        if expected_server_sha256 is not None and not hmac.compare_digest(server_sha, expected_server_sha256):
            raise IntegrityViolation(f"supervisor server SHA-256 mismatch: got={server_sha} expected={expected_server_sha256}")
        if expected_manifest_sha256 is not None and not hmac.compare_digest(manifest_sha, expected_manifest_sha256):
            raise IntegrityViolation(f"deliverable manifest SHA-256 mismatch: got={manifest_sha} expected={expected_manifest_sha256}")

    received_mac = _require_header(lower, HEADER_HMAC_SHA256)
    msg = build_signing_string(
        direction=direction, method=method, path=path, trial_id=trial_id,
        seq=seq, nonce=nonce, payload_sha256=actual_sha,
        server_sha256=server_sha, manifest_sha256=manifest_sha,
    )
    expected_mac = hmac.new(hmac_key, msg, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(received_mac, expected_mac):
        raise IntegrityViolation("HMAC-SHA256 signature verification failed")

    return VerifiedEnvelope(seq=seq, nonce=nonce, server_sha256=server_sha, manifest_sha256=manifest_sha)
