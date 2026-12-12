"""Stdlib-only protocol constants, signing canonicalizer, and path/env validators.

Single source of truth shared between the stdlib-only Supervisor (injected into
arbitrary solver containers) and the host/verifier Pydantic layers (`spec.py`, `signing.py`).
"""

from __future__ import annotations

import hashlib
from pathlib import PurePosixPath
from typing import Literal

VERIFY_PROTOCOL_VERSION = "v1"

HEADER_PROTOCOL = "X-GH-Verify-Protocol"
HEADER_TRIAL_ID = "X-GH-Trial-ID"
HEADER_SEQ = "X-GH-Seq"
HEADER_NONCE = "X-GH-Nonce"
HEADER_PAYLOAD_SHA256 = "X-GH-Payload-SHA256"
HEADER_SERVER_SHA256 = "X-GH-Server-SHA256"
HEADER_MANIFEST_SHA256 = "X-GH-Manifest-SHA256"
HEADER_HMAC_SHA256 = "X-GH-HMAC-SHA256"

SUPERVISOR_REMOTE_DIR = "/opt/gh_supervisor"
SUPERVISOR_KEY_PATH = "/run/gh_supervisor/hmac.key"
SUPERVISOR_MANIFEST_PATH = "/opt/gh_supervisor/manifest.json"
SUPERVISOR_AUDIT_PATH = "/run/gh_supervisor/audit.jsonl"
VERIFIER_MANIFEST_PATH = "/opt/gh_verifier/deliverable_manifest.json"
VERIFIER_VIOLATIONS_FILENAME = ".gh_integrity_violations.jsonl"
VERIFIER_VIOLATIONS_PATH = f"/logs/verifier/{VERIFIER_VIOLATIONS_FILENAME}"

MAX_REQUEST_BYTES = 16 * 1024 * 1024
MAX_STDOUT_BYTES = 1 * 1024 * 1024
MAX_STDERR_BYTES = 1 * 1024 * 1024
MAX_READ_ARTIFACT_BYTES = 2 * 1024 * 1024
MAX_CAPTURE_FILE_BYTES = 2 * 1024 * 1024
MAX_EXEC_TIMEOUT_SEC = 600.0
MAX_READY_TIMEOUT_SEC = 120.0
# Processes a worker may have. Linux counts RLIMIT_NPROC per user over the whole host, and every grader on a Docker host
# runs as the same worker user, so a small limit makes busy neighbours fail an honest solution with EAGAIN.
DEFAULT_NPROC_LIMIT = 1024
MIN_NPROC_LIMIT = 8
MAX_NPROC_LIMIT = 4096

SUPPORTED_INVOKE_LANGUAGES: frozenset[str] = frozenset({"python", "typescript"})

FORBIDDEN_ENV_KEYS: frozenset[str] = frozenset({
    "LD_PRELOAD", "LD_LIBRARY_PATH", "LD_AUDIT", "LD_DEBUG", "LD_ORIGIN_PATH",
    "PYTHONPATH", "PYTHONSTARTUP", "PYTHONHOME", "PYTHONUSERBASE",
    "PATH", "BASH_ENV", "ENV", "CDPATH", "GLOBIGNORE", "IFS", "GCONV_PATH",
    "NODE_OPTIONS", "NODE_PATH", "JAVA_TOOL_OPTIONS", "_JAVA_OPTIONS",
    "PERL5OPT", "PERL5LIB", "RUBYOPT", "RUBYLIB", "GH_VERIFY_HMAC_KEY",
})


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_signing_string(
    *,
    direction: Literal["REQ", "RESP"],
    method: str,
    path: str,
    trial_id: str,
    seq: int,
    nonce: str,
    payload_sha256: str,
    server_sha256: str = "",
    manifest_sha256: str = "",
) -> bytes:
    """Canonical HMAC signing string shared identically by Supervisor and VerifierClient."""
    parts = (
        VERIFY_PROTOCOL_VERSION,
        direction,
        method.upper(),
        path,
        trial_id,
        str(seq),
        nonce,
        payload_sha256,
        server_sha256,
        manifest_sha256,
    )
    return "\n".join(parts).encode("utf-8")


def validate_relative_subpath(raw: object, label: str = "rel_path") -> str:
    """Validate a strict relative POSIX subpath (no leading '/', no '..', no control chars)."""
    if not isinstance(raw, str) or not raw:
        raise ValueError(f"{label} must be a non-empty string")
    if "\x00" in raw or "\n" in raw or "\r" in raw or raw.startswith("/") or raw.endswith("/"):
        raise ValueError(f"invalid {label}: {raw!r}")
    parts = PurePosixPath(raw).parts
    if not parts or any(part in ("", ".", "..", "/") for part in parts):
        raise ValueError(f"{label} must be a clean relative path without '..': {raw!r}")
    return "/".join(parts)


def is_root_user_spec(user: str) -> bool:
    """True if a Docker USER / solver_user string resolves to root (e.g. 'root', '0', '0:0', 'root:solver')."""
    head = user.strip().split(":", 1)[0].strip().lower()
    return head in ("", "root", "0")
