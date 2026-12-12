"""Stdlib-only strongly typed wire request/response models and strict parsers for Supervisor."""

from __future__ import annotations

import base64
from dataclasses import asdict, dataclass
from typing import Any

if __package__:
    from .protocol import (
        DEFAULT_NPROC_LIMIT,
        FORBIDDEN_ENV_KEYS,
        MAX_EXEC_TIMEOUT_SEC,
        MAX_NPROC_LIMIT,
        MAX_READ_ARTIFACT_BYTES,
        MAX_READY_TIMEOUT_SEC,
        MIN_NPROC_LIMIT,
        SUPPORTED_INVOKE_LANGUAGES,
        validate_relative_subpath,
    )
else:
    from protocol import (
        DEFAULT_NPROC_LIMIT,
        FORBIDDEN_ENV_KEYS,
        MAX_EXEC_TIMEOUT_SEC,
        MAX_NPROC_LIMIT,
        MAX_READ_ARTIFACT_BYTES,
        MAX_READY_TIMEOUT_SEC,
        MIN_NPROC_LIMIT,
        SUPPORTED_INVOKE_LANGUAGES,
        validate_relative_subpath,
    )


def _check_keys(data: dict[str, Any], allowed: set[str], required: set[str], label: str) -> None:
    keys = set(data.keys())
    if not required.issubset(keys) or not keys.issubset(allowed):
        raise ValueError(f"invalid {label} fields")


def _require_bool(val: Any, label: str) -> bool:
    if type(val) is not bool:
        raise ValueError(f"{label} must be bool")
    return val


def _require_int(val: Any, label: str, lo: int, hi: int) -> int:
    if type(val) is not int or not lo <= val <= hi:
        raise ValueError(f"{label} must be int in {lo}..{hi}")
    return val


def _require_float(val: Any, label: str, lo: float, hi: float) -> float:
    if type(val) not in (int, float) or not lo < float(val) <= hi:
        raise ValueError(f"{label} must be number in ({lo}, {hi}]")
    return float(val)


def _require_argv(val: Any) -> tuple[str, ...]:
    if not isinstance(val, list) or not val or not all(isinstance(a, str) and a for a in val):
        raise ValueError("argv must be a non-empty list of non-empty strings")
    return tuple(val)


@dataclass(frozen=True)
class EnvPair:
    name: str
    value: str


@dataclass(frozen=True)
class StagedInput:
    rel_path: str
    content_bytes: bytes
    executable: bool = False


def parse_env_pairs(raw: Any) -> tuple[EnvPair, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ValueError("env must be a list of {name, value}")
    pairs: list[EnvPair] = []
    for item in raw:
        if not isinstance(item, dict) or set(item.keys()) != {"name", "value"}:
            raise ValueError("env entry must have exact keys {name, value}")
        name, val = item["name"], item["value"]
        if not isinstance(name, str) or not isinstance(val, str) or not name or "=" in name or "\x00" in name:
            raise ValueError(f"invalid env entry: {name!r}")
        if name.upper() in FORBIDDEN_ENV_KEYS or name in FORBIDDEN_ENV_KEYS:
            raise ValueError(f"forbidden env var: {name!r}")
        pairs.append(EnvPair(name=name, value=val))
    return tuple(pairs)


def parse_staged_inputs(raw: Any) -> tuple[StagedInput, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, list):
        raise ValueError("input_files must be a list")
    out: list[StagedInput] = []
    for item in raw:
        if not isinstance(item, dict) or not set(item.keys()).issubset({"rel_path", "content_b64", "executable"}):
            raise ValueError("invalid input_file entry")
        cb64 = item.get("content_b64")
        if not isinstance(cb64, str):
            raise ValueError("input_file.content_b64 must be str")
        exe = _require_bool(item.get("executable", False), "input_file.executable")
        rel = validate_relative_subpath(item.get("rel_path"), "input_file.rel_path")
        out.append(StagedInput(rel_path=rel, content_bytes=base64.b64decode(cb64.encode("ascii")), executable=exe))
    return tuple(out)


@dataclass(frozen=True)
class ParsedAttestRequest:
    challenge_nonce: str

    @classmethod
    def parse(cls, data: dict[str, Any]) -> "ParsedAttestRequest":
        _check_keys(data, {"challenge_nonce"}, {"challenge_nonce"}, "AttestRequest")
        nonce = data["challenge_nonce"]
        if not isinstance(nonce, str) or not nonce:
            raise ValueError("challenge_nonce must be a non-empty string")
        return cls(challenge_nonce=nonce)


@dataclass(frozen=True)
class ParsedReadArtifactRequest:
    path: str
    offset: int
    max_bytes: int

    @classmethod
    def parse(cls, data: dict[str, Any]) -> "ParsedReadArtifactRequest":
        _check_keys(data, {"path", "offset", "max_bytes"}, {"path"}, "ReadArtifactRequest")
        path = data["path"]
        if not isinstance(path, str) or not path:
            raise ValueError("path must be a non-empty string")
        offset = _require_int(data.get("offset", 0), "offset", 0, 1 << 40)
        max_bytes = _require_int(data.get("max_bytes", MAX_READ_ARTIFACT_BYTES), "max_bytes", 1, MAX_READ_ARTIFACT_BYTES)
        return cls(path=path, offset=offset, max_bytes=max_bytes)


@dataclass(frozen=True)
class ParsedExecRequest:
    argv: tuple[str, ...]
    cwd: str | None
    env: tuple[EnvPair, ...]
    stdin_bytes: bytes
    timeout_sec: float
    copy_workspace_writable: bool
    input_files: tuple[StagedInput, ...]
    capture_files: tuple[str, ...]
    nproc_limit: int

    @classmethod
    def parse(cls, data: dict[str, Any]) -> "ParsedExecRequest":
        allowed = {"argv", "cwd", "env", "stdin_b64", "timeout_sec", "copy_workspace_writable", "input_files", "capture_files", "nproc_limit"}
        _check_keys(data, allowed, {"argv"}, "ExecRequest")
        cwd = data.get("cwd")
        if cwd is not None and not isinstance(cwd, str):
            raise ValueError("cwd must be str or null")
        stdin_b64 = data.get("stdin_b64", "")
        if not isinstance(stdin_b64, str):
            raise ValueError("stdin_b64 must be str")
        raw_caps = data.get("capture_files") or []
        if not isinstance(raw_caps, list):
            raise ValueError("capture_files must be a list")
        return cls(
            argv=_require_argv(data["argv"]),
            cwd=cwd,
            env=parse_env_pairs(data.get("env")),
            stdin_bytes=base64.b64decode(stdin_b64.encode("ascii")) if stdin_b64 else b"",
            timeout_sec=_require_float(data.get("timeout_sec", 60.0), "timeout_sec", 0.0, MAX_EXEC_TIMEOUT_SEC),
            copy_workspace_writable=_require_bool(data.get("copy_workspace_writable", False), "copy_workspace_writable"),
            input_files=parse_staged_inputs(data.get("input_files")),
            capture_files=tuple(validate_relative_subpath(c, "capture_files") for c in raw_caps),
            nproc_limit=_require_int(data.get("nproc_limit", DEFAULT_NPROC_LIMIT), "nproc_limit", MIN_NPROC_LIMIT, MAX_NPROC_LIMIT),
        )


@dataclass(frozen=True)
class ParsedStartServiceRequest:
    argv: tuple[str, ...]
    port: int
    cwd: str | None
    env: tuple[EnvPair, ...]
    ready_path: str
    ready_timeout_sec: float
    copy_workspace_writable: bool
    nproc_limit: int

    @classmethod
    def parse(cls, data: dict[str, Any]) -> "ParsedStartServiceRequest":
        allowed = {"argv", "port", "cwd", "env", "ready_path", "ready_timeout_sec", "copy_workspace_writable", "nproc_limit"}
        _check_keys(data, allowed, {"argv", "port"}, "StartServiceRequest")
        cwd = data.get("cwd")
        if cwd is not None and not isinstance(cwd, str):
            raise ValueError("cwd must be str or null")
        ready_path = data.get("ready_path", "/health")
        if not isinstance(ready_path, str):
            raise ValueError("ready_path must be str")
        return cls(
            argv=_require_argv(data["argv"]),
            port=_require_int(data["port"], "port", 1, 65535),
            cwd=cwd,
            env=parse_env_pairs(data.get("env")),
            ready_path=ready_path,
            ready_timeout_sec=_require_float(data.get("ready_timeout_sec", 30.0), "ready_timeout_sec", 0.0, MAX_READY_TIMEOUT_SEC),
            copy_workspace_writable=_require_bool(data.get("copy_workspace_writable", False), "copy_workspace_writable"),
            nproc_limit=_require_int(data.get("nproc_limit", DEFAULT_NPROC_LIMIT), "nproc_limit", MIN_NPROC_LIMIT, MAX_NPROC_LIMIT),
        )


@dataclass(frozen=True)
class ParsedStopServiceRequest:
    service_id: str

    @classmethod
    def parse(cls, data: dict[str, Any]) -> "ParsedStopServiceRequest":
        _check_keys(data, {"service_id"}, {"service_id"}, "StopServiceRequest")
        sid = data["service_id"]
        if not isinstance(sid, str) or not sid:
            raise ValueError("service_id must be a non-empty string")
        return cls(service_id=sid)


@dataclass(frozen=True)
class ParsedInvokeRequest:
    language: str
    workdir: str
    steps: tuple[dict[str, Any], ...]
    env: tuple[EnvPair, ...]
    timeout_sec: float
    nproc_limit: int

    @classmethod
    def parse(cls, data: dict[str, Any]) -> "ParsedInvokeRequest":
        allowed = {"language", "workdir", "steps", "env", "timeout_sec", "nproc_limit"}
        _check_keys(data, allowed, {"language", "workdir", "steps"}, "InvokeSequenceRequest")
        language, workdir, steps = data["language"], data["workdir"], data["steps"]
        if language not in SUPPORTED_INVOKE_LANGUAGES:
            raise ValueError(f"unsupported language: {language!r}")
        if not isinstance(workdir, str) or not workdir.startswith("/"):
            raise ValueError("workdir must be an absolute POSIX path")
        if not isinstance(steps, list) or not steps or not all(isinstance(s, dict) for s in steps):
            raise ValueError("steps must be a non-empty list of step objects")
        return cls(
            language=language,
            workdir=workdir,
            steps=tuple(steps),
            env=parse_env_pairs(data.get("env")),
            timeout_sec=_require_float(data.get("timeout_sec", 60.0), "timeout_sec", 0.0, MAX_EXEC_TIMEOUT_SEC),
            nproc_limit=_require_int(data.get("nproc_limit", DEFAULT_NPROC_LIMIT), "nproc_limit", MIN_NPROC_LIMIT, MAX_NPROC_LIMIT),
        )


@dataclass(frozen=True)
class DispatchResult:
    body: dict[str, Any]
    server_sha256: str
    manifest_sha256: str


@dataclass(frozen=True)
class IntegrityCheckResult:
    server_sha256: str
    manifest_sha256: str
    errors: tuple[str, ...]


@dataclass(frozen=True)
class AuditLogEntry:
    event: str
    ts: float
    path: str = ""
    seq: int = 0
    reason: str = ""
    server_sha256: str = ""
    manifest_sha256: str = ""
    tamper_errors: tuple[str, ...] = ()
    uid: int | None = None
    worker_uid: int | None = None

    def to_json_dict(self) -> dict[str, Any]:
        return {k: (list(v) if isinstance(v, tuple) else v) for k, v in asdict(self).items() if v is not None}
