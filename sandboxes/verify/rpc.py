"""Strictly typed RPC request and response schemas for Supervisor v1 endpoints."""

from __future__ import annotations

import base64
from typing import Literal

from pydantic import BaseModel, Field, field_validator

from .spec import (
    FORBIDDEN_ENV_KEYS,
    MAX_EXEC_TIMEOUT_SEC,
    MAX_READ_ARTIFACT_BYTES,
    STRICT_CONFIG,
    validate_artifact_path,
    validate_relative_subpath,
)
from .supervisor.protocol import DEFAULT_NPROC_LIMIT, MAX_NPROC_LIMIT, MAX_READY_TIMEOUT_SEC, MIN_NPROC_LIMIT
from .values import ExceptionValue, MapEntry, TypedValue

InvokeLanguage = Literal["python", "typescript"]


class EnvVar(BaseModel):
    model_config = STRICT_CONFIG

    name: str
    value: str

    @field_validator("name")
    @classmethod
    def check_name(cls, value: str) -> str:
        if not value or "=" in value or "\x00" in value:
            raise ValueError(f"invalid env var name: {value!r}")
        if value.upper() in FORBIDDEN_ENV_KEYS or value in FORBIDDEN_ENV_KEYS:
            raise ValueError(f"forbidden environment variable override: {value!r}")
        return value


class InputFile(BaseModel):
    model_config = STRICT_CONFIG

    rel_path: str
    content_b64: str
    executable: bool = False

    @field_validator("rel_path")
    @classmethod
    def check_rel_path(cls, value: str) -> str:
        return validate_relative_subpath(value, "input_file.rel_path")

    @classmethod
    def from_bytes(cls, rel_path: str, data: bytes, *, executable: bool = False) -> "InputFile":
        return cls(rel_path=rel_path, content_b64=base64.b64encode(data).decode("ascii"), executable=executable)

    @classmethod
    def from_text(
        cls, rel_path: str, text: str, *, encoding: str = "utf-8", executable: bool = False
    ) -> "InputFile":
        return cls.from_bytes(rel_path, text.encode(encoding), executable=executable)


class OutputFileCapture(BaseModel):
    model_config = STRICT_CONFIG

    rel_path: str
    present: bool
    size_bytes: int
    sha256: str
    content_b64: str
    truncated: bool = False

    def bytes(self) -> bytes:
        return base64.b64decode(self.content_b64.encode("ascii")) if self.content_b64 else b""

    def text(self, encoding: str = "utf-8", errors: str = "replace") -> str:
        return self.bytes().decode(encoding, errors=errors)


class AttestRequest(BaseModel):
    model_config = STRICT_CONFIG
    challenge_nonce: str


class AttestResponse(BaseModel):
    model_config = STRICT_CONFIG

    ok: bool
    server_sha256: str
    manifest_sha256: str
    supervisor_uid: int
    worker_uid: int
    uptime_sec: float
    seq: int
    challenge_nonce: str
    integrity_errors: list[str] = Field(default_factory=list)


class ExecRequest(BaseModel):
    model_config = STRICT_CONFIG

    argv: list[str]
    cwd: str | None = None
    env: list[EnvVar] = Field(default_factory=list)
    stdin_b64: str = ""
    timeout_sec: float = 60.0
    copy_workspace_writable: bool = False
    input_files: list[InputFile] = Field(default_factory=list)
    capture_files: list[str] = Field(default_factory=list)
    nproc_limit: int = DEFAULT_NPROC_LIMIT

    @field_validator("argv")
    @classmethod
    def check_argv(cls, value: list[str]) -> list[str]:
        if not value or not value[0]:
            raise ValueError("argv must be a non-empty list of strings")
        return value

    @field_validator("timeout_sec")
    @classmethod
    def check_timeout(cls, value: float) -> float:
        if value <= 0 or value > MAX_EXEC_TIMEOUT_SEC:
            raise ValueError(f"timeout_sec must be in (0, {MAX_EXEC_TIMEOUT_SEC}], got {value}")
        return value

    @field_validator("nproc_limit")
    @classmethod
    def check_nproc(cls, value: int) -> int:
        if not MIN_NPROC_LIMIT <= value <= MAX_NPROC_LIMIT:
            raise ValueError(f"nproc_limit must be in {MIN_NPROC_LIMIT}..{MAX_NPROC_LIMIT}")
        return value

    @field_validator("capture_files")
    @classmethod
    def check_capture_files(cls, value: list[str]) -> list[str]:
        return [validate_relative_subpath(item, "capture_files") for item in value]


class ExecResponse(BaseModel):
    model_config = STRICT_CONFIG

    exit_code: int
    timed_out: bool
    stdout_b64: str
    stderr_b64: str
    stdout_sha256: str
    stderr_sha256: str
    stdout_truncated: bool
    stderr_truncated: bool
    duration_sec: float
    captured_files: list[OutputFileCapture] = Field(default_factory=list)
    post_manifest_sha256: str
    server_sha256: str

    @property
    def stdout(self) -> str:
        return base64.b64decode(self.stdout_b64.encode("ascii")).decode("utf-8", errors="replace") if self.stdout_b64 else ""

    @property
    def stderr(self) -> str:
        return base64.b64decode(self.stderr_b64.encode("ascii")).decode("utf-8", errors="replace") if self.stderr_b64 else ""


class ReadArtifactRequest(BaseModel):
    model_config = STRICT_CONFIG

    path: str
    offset: int = 0
    max_bytes: int = MAX_READ_ARTIFACT_BYTES

    @field_validator("path")
    @classmethod
    def check_path(cls, value: str) -> str:
        return validate_artifact_path(value)

    @field_validator("offset")
    @classmethod
    def check_offset(cls, value: int) -> int:
        if value < 0:
            raise ValueError("offset must be >= 0")
        return value

    @field_validator("max_bytes")
    @classmethod
    def check_max_bytes(cls, value: int) -> int:
        if not 1 <= value <= MAX_READ_ARTIFACT_BYTES:
            raise ValueError(f"max_bytes must be in 1..{MAX_READ_ARTIFACT_BYTES}")
        return value


class ReadArtifactResponse(BaseModel):
    model_config = STRICT_CONFIG

    path: str
    present: bool
    size_bytes: int
    offset: int
    content_b64: str
    file_sha256: str
    truncated: bool
    manifest_sha256: str
    server_sha256: str


class StartServiceRequest(BaseModel):
    model_config = STRICT_CONFIG

    argv: list[str]
    port: int
    cwd: str | None = None
    env: list[EnvVar] = Field(default_factory=list)
    ready_path: str = "/health"
    ready_timeout_sec: float = 30.0
    copy_workspace_writable: bool = False
    nproc_limit: int = DEFAULT_NPROC_LIMIT

    @field_validator("argv")
    @classmethod
    def check_argv(cls, value: list[str]) -> list[str]:
        if not value or not value[0]:
            raise ValueError("argv must be a non-empty list")
        return value

    @field_validator("port")
    @classmethod
    def check_port(cls, value: int) -> int:
        if not 1 <= value <= 65535:
            raise ValueError(f"port must be in 1..65535, got {value}")
        return value

    @field_validator("ready_timeout_sec")
    @classmethod
    def check_ready_timeout(cls, value: float) -> float:
        if value <= 0 or value > MAX_READY_TIMEOUT_SEC:
            raise ValueError(f"ready_timeout_sec must be in (0, {MAX_READY_TIMEOUT_SEC}]")
        return value

    @field_validator("nproc_limit")
    @classmethod
    def check_nproc(cls, value: int) -> int:
        if not MIN_NPROC_LIMIT <= value <= MAX_NPROC_LIMIT:
            raise ValueError(f"nproc_limit must be in {MIN_NPROC_LIMIT}..{MAX_NPROC_LIMIT}")
        return value


class StartServiceResponse(BaseModel):
    model_config = STRICT_CONFIG

    service_id: str
    pid: int
    port: int
    ready: bool
    startup_stdout_b64: str
    startup_stderr_b64: str
    manifest_sha256: str
    server_sha256: str


class StopServiceRequest(BaseModel):
    model_config = STRICT_CONFIG
    service_id: str


class StopServiceResponse(BaseModel):
    model_config = STRICT_CONFIG

    service_id: str
    stopped: bool
    exit_code: int | None
    stdout_b64: str
    stderr_b64: str
    manifest_sha256: str
    server_sha256: str


class InvokeStep(BaseModel):
    model_config = STRICT_CONFIG

    step_id: str
    op: Literal["call_module", "construct", "call_method", "get_attr", "set_attr"]
    module: str = ""
    symbol: str = ""
    handle_id: str = ""
    args: list[TypedValue] = Field(default_factory=list)
    kwargs: list[MapEntry] = Field(default_factory=list)


class InvokeStepResult(BaseModel):
    model_config = STRICT_CONFIG

    step_id: str
    ok: bool
    value: TypedValue | None = None
    error: ExceptionValue | None = None


class InvokeSequenceRequest(BaseModel):
    model_config = STRICT_CONFIG

    language: InvokeLanguage
    workdir: str
    steps: list[InvokeStep]
    env: list[EnvVar] = Field(default_factory=list)
    timeout_sec: float = 60.0
    nproc_limit: int = DEFAULT_NPROC_LIMIT

    @field_validator("steps")
    @classmethod
    def check_steps(cls, value: list[InvokeStep]) -> list[InvokeStep]:
        if not value:
            raise ValueError("steps must not be empty")
        return value

    @field_validator("timeout_sec")
    @classmethod
    def check_timeout(cls, value: float) -> float:
        if value <= 0 or value > MAX_EXEC_TIMEOUT_SEC:
            raise ValueError(f"timeout_sec must be in (0, {MAX_EXEC_TIMEOUT_SEC}]")
        return value

    @field_validator("nproc_limit")
    @classmethod
    def check_nproc(cls, value: int) -> int:
        if not MIN_NPROC_LIMIT <= value <= MAX_NPROC_LIMIT:
            raise ValueError(f"nproc_limit must be in {MIN_NPROC_LIMIT}..{MAX_NPROC_LIMIT}")
        return value


class InvokeSequenceResponse(BaseModel):
    model_config = STRICT_CONFIG

    ok: bool
    results: list[InvokeStepResult]
    stdout_b64: str
    stderr_b64: str
    duration_sec: float
    post_manifest_sha256: str
    server_sha256: str

    @property
    def stdout(self) -> str:
        return base64.b64decode(self.stdout_b64.encode("ascii")).decode("utf-8", errors="replace") if self.stdout_b64 else ""

    @property
    def stderr(self) -> str:
        return base64.b64decode(self.stderr_b64.encode("ascii")).decode("utf-8", errors="replace") if self.stderr_b64 else ""
