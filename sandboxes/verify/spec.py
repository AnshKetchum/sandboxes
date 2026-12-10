"""Declarative verification specs, deliverable manifests, and integrity reports.

All models use Pydantic v2 with `strict=True, extra="forbid"` so malformed task configs
or tampered wire payloads fail closed immediately.
"""

from __future__ import annotations

import json
import posixpath
from pathlib import Path, PurePosixPath
from typing import Literal

try:
    import tomllib  # Python 3.11+
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 fallback
    import tomli as tomllib  # type: ignore[no-redef]

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from ..clean_room import NEVER_CARRIED, should_drop_bytecode_or_pth
from .supervisor.protocol import (
    FORBIDDEN_ENV_KEYS,
    MAX_EXEC_TIMEOUT_SEC,
    MAX_READ_ARTIFACT_BYTES,
    MAX_STDERR_BYTES,
    MAX_STDOUT_BYTES,
    VERIFY_PROTOCOL_VERSION,
    is_root_user_spec,
    sha256_bytes,
    validate_relative_subpath,
)

DEFAULT_SUPERVISOR_PORT = 8787
DEFAULT_VERIFIER_IMAGE = "gh-verifier-base:latest"
DEFAULT_SOLVER_USER = "solver"
DEFAULT_WORKER_UID = 65533
DEFAULT_WORKER_GID = 65533

MAX_ARTIFACT_FILE_BYTES = 50 * 1024 * 1024
MAX_ARTIFACTS_TOTAL_BYTES = 256 * 1024 * 1024
MAX_ARTIFACTS_COUNT = 256

GLOB_CHARS = frozenset("*?[]")
STRICT_CONFIG = ConfigDict(strict=True, extra="forbid")

__all__ = [
    "ArtifactSpec",
    "DEFAULT_SOLVER_USER",
    "DEFAULT_SUPERVISOR_PORT",
    "DEFAULT_VERIFIER_IMAGE",
    "DEFAULT_WORKER_GID",
    "DEFAULT_WORKER_UID",
    "DeliverableManifest",
    "ExtractedFileEntry",
    "FORBIDDEN_ENV_KEYS",
    "IntegrityReport",
    "IntegrityViolation",
    "MAX_ARTIFACT_FILE_BYTES",
    "MAX_ARTIFACTS_COUNT",
    "MAX_ARTIFACTS_TOTAL_BYTES",
    "MAX_EXEC_TIMEOUT_SEC",
    "MAX_READ_ARTIFACT_BYTES",
    "MAX_STDERR_BYTES",
    "MAX_STDOUT_BYTES",
    "NetworkPolicySpec",
    "ProtocolError",
    "STRICT_CONFIG",
    "SidecarTrafficStat",
    "SolverPhaseRecord",
    "VERIFY_PROTOCOL_VERSION",
    "VerificationSpec",
    "compute_manifest_sha256",
    "is_root_user_spec",
    "load_verification_spec",
    "sha256_bytes",
    "validate_artifact_path",
    "validate_relative_subpath",
]


class ProtocolError(ValueError):
    """Raised when a verification spec, manifest, or protocol payload is invalid."""


class IntegrityViolation(RuntimeError):
    """Raised on any cryptographic, attestation, manifest, or network integrity breach."""


def validate_artifact_path(raw: str) -> str:
    """Validate an exact, enumerated, regular-file POSIX path for `[[verification.artifacts]]`."""
    if not isinstance(raw, str) or not raw:
        raise ValueError("artifact path must be a non-empty string")
    if "\x00" in raw or "\n" in raw or "\r" in raw:
        raise ValueError(f"artifact path contains control characters: {raw!r}")
    if any(ch in GLOB_CHARS for ch in raw):
        raise ValueError(f"artifact path must be an exact file path, not a glob: {raw!r}")
    if raw.endswith("/"):
        raise ValueError(f"artifact path must name a regular file, not a directory: {raw!r}")
    parsed = PurePosixPath(raw)
    if not parsed.is_absolute() or ".." in parsed.parts or "." in parsed.parts:
        raise ValueError(f"artifact path must be a canonical absolute POSIX path: {raw!r}")
    norm = posixpath.normpath(raw)
    if norm != raw:
        raise ValueError(f"artifact path must already be normalized ({norm!r} != {raw!r})")
    if norm == "/" or len(parsed.parts) < 3:
        raise ValueError(f"artifact path must live inside a non-root directory (e.g. /workspace/file): {raw!r}")
    for denied in NEVER_CARRIED:
        if norm == denied or norm.startswith(denied + "/") or denied.startswith(norm + "/"):
            raise ValueError(f"artifact path {raw!r} overlaps forbidden root {denied!r}")
    if should_drop_bytecode_or_pth(norm):
        raise ValueError(f"artifact path {raw!r} cannot be Python bytecode or a .pth file")
    return norm


class ArtifactSpec(BaseModel):
    model_config = STRICT_CONFIG

    path: str
    required: bool = True
    executable: bool = False
    max_bytes: int = 10 * 1024 * 1024

    @field_validator("path")
    @classmethod
    def check_path(cls, value: str) -> str:
        return validate_artifact_path(value)

    @field_validator("max_bytes")
    @classmethod
    def check_max_bytes(cls, value: int) -> int:
        if value <= 0 or value > MAX_ARTIFACT_FILE_BYTES:
            raise ValueError(f"max_bytes must be in 1..{MAX_ARTIFACT_FILE_BYTES}, got {value}")
        return value


class NetworkPolicySpec(BaseModel):
    model_config = STRICT_CONFIG

    mode: Literal["sealed"] = "sealed"
    allow_egress: Literal[False] = False
    allowed_sidecars: list[str] = Field(default_factory=list)


class VerificationSpec(BaseModel):
    model_config = STRICT_CONFIG

    mode: Literal["split_container"] = "split_container"
    protocol_version: Literal["v1"] = VERIFY_PROTOCOL_VERSION
    verifier_image: str = DEFAULT_VERIFIER_IMAGE
    solver_user: str = DEFAULT_SOLVER_USER
    supervisor_port: int = DEFAULT_SUPERVISOR_PORT
    sidecars: list[str] = Field(default_factory=list)
    artifacts: list[ArtifactSpec] = Field(default_factory=list)
    network_policy: NetworkPolicySpec = Field(default_factory=NetworkPolicySpec)

    @field_validator("supervisor_port")
    @classmethod
    def check_port(cls, value: int) -> int:
        if not 1024 <= value <= 65535:
            raise ValueError(f"supervisor_port must be in 1024..65535, got {value}")
        return value

    @field_validator("solver_user")
    @classmethod
    def check_solver_user(cls, value: str) -> str:
        stripped = value.strip()
        if is_root_user_spec(stripped) or ":" in stripped:
            raise ValueError(f"solver_user must be a non-root username (no ':' or root/0), got {value!r}")
        return stripped

    @model_validator(mode="after")
    def check_artifacts(self) -> "VerificationSpec":
        if len(self.artifacts) > MAX_ARTIFACTS_COUNT:
            raise ValueError(f"too many verification.artifacts ({len(self.artifacts)} > {MAX_ARTIFACTS_COUNT})")
        seen: set[str] = set()
        paths = [entry.path for entry in self.artifacts]
        for path in paths:
            if path in seen:
                raise ValueError(f"duplicate verification artifact path: {path!r}")
            seen.add(path)
        for path in paths:
            for other in paths:
                if path != other and other.startswith(path + "/"):
                    raise ValueError(f"artifact path {path!r} cannot be an ancestor of {other!r}")
        return self


def load_verification_spec(task_toml_path: Path) -> VerificationSpec | None:
    """Parse `[verification]` from `task.toml`, or return None when absent."""
    if not task_toml_path.is_file():
        return None
    raw = tomllib.loads(task_toml_path.read_text(encoding="utf-8"))
    section = raw.get("verification")
    if section is None:
        return None
    if not isinstance(section, dict):
        raise ProtocolError(f"[verification] in {task_toml_path} must be a TOML table")
    return VerificationSpec.model_validate(section)


class ExtractedFileEntry(BaseModel):
    model_config = STRICT_CONFIG

    path: str
    present: bool
    required: bool
    sha256: str
    size_bytes: int
    executable: bool
    mode: Literal["0444", "0555"]

    @field_validator("path")
    @classmethod
    def check_path(cls, value: str) -> str:
        return validate_artifact_path(value)

    @field_validator("size_bytes")
    @classmethod
    def check_size(cls, value: int) -> int:
        if value < 0 or value > MAX_ARTIFACT_FILE_BYTES:
            raise ValueError(f"invalid size_bytes: {value}")
        return value


def compute_manifest_sha256(entries: list[ExtractedFileEntry]) -> str:
    """Canonical SHA-256 over the sorted extracted deliverable list."""
    canonical = [
        {"path": item.path, "present": item.present, "sha256": item.sha256, "size_bytes": item.size_bytes, "mode": item.mode}
        for item in sorted(entries, key=lambda entry: entry.path)
    ]
    return sha256_bytes(json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8"))


class DeliverableManifest(BaseModel):
    model_config = STRICT_CONFIG

    protocol_version: Literal["v1"] = VERIFY_PROTOCOL_VERSION
    trial_id: str
    files: list[ExtractedFileEntry]
    total_bytes: int
    manifest_sha256: str
    rejected_reasons: list[str] = Field(default_factory=list)
    missing_required: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def verify_digest(self) -> "DeliverableManifest":
        expected = compute_manifest_sha256(self.files)
        if self.manifest_sha256 != expected:
            raise ValueError(f"DeliverableManifest.manifest_sha256 mismatch: {self.manifest_sha256} != {expected}")
        return self


class SolverPhaseRecord(BaseModel):
    """Typed handoff written when solver phase finishes and read by verifier phase."""

    model_config = STRICT_CONFIG

    trial_id: str
    solver_image: str
    solver_net_violations: list[str] = Field(default_factory=list)


class SidecarTrafficStat(BaseModel):
    """Observed packet count from solver to a declared sidecar during verification."""

    model_config = STRICT_CONFIG

    sidecar: str
    packet_count: int


class IntegrityReport(BaseModel):
    model_config = STRICT_CONFIG

    protocol_version: Literal["v1"] = VERIFY_PROTOCOL_VERSION
    trial_id: str
    passed: bool
    reward_overridden_to_zero: bool
    violations: list[str] = Field(default_factory=list)
    extractor_rejections: list[str] = Field(default_factory=list)
    missing_required_artifacts: list[str] = Field(default_factory=list)
    solver_net_violations: list[str] = Field(default_factory=list)
    verify_net_violations: list[str] = Field(default_factory=list)
    sidecar_traffic: list[SidecarTrafficStat] = Field(default_factory=list)
    supervisor_tamper_errors: list[str] = Field(default_factory=list)
    verifier_client_violations: list[str] = Field(default_factory=list)
    deliverable_manifest_sha256: str = ""
    supervisor_server_sha256: str = ""
    attestation_count: int = 0
