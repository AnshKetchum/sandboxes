"""Stdlib-only Supervisor hardening, cryptographic hashing, manifest checks, and worker reaping."""

from __future__ import annotations

import ctypes
import hashlib
import json
import os
import signal
import stat
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

if __package__:
    from .protocol import sha256_bytes
else:
    from protocol import sha256_bytes

COPY_CHUNK_BYTES = 65536
PR_SET_DUMPABLE = 4
PR_SET_NO_NEW_PRIVS = 38
HASHED_SUFFIXES: frozenset[str] = frozenset({".py", ".mjs"})


@dataclass(frozen=True)
class FileDigest:
    sha256: str
    size_bytes: int


@dataclass(frozen=True)
class ManifestEntry:
    path: str
    present: bool
    sha256: str
    size_bytes: int
    executable: bool
    mode: str


@dataclass(frozen=True)
class LoadedManifest:
    entries: tuple[ManifestEntry, ...]
    expected_sha256: str


@dataclass(frozen=True)
class DiskManifestCheck:
    manifest_sha256: str
    errors: tuple[str, ...]


@dataclass(frozen=True)
class WorkerProcess:
    pid: int
    pgid: int


def prctl_hardening(*, no_new_privs: bool = False) -> None:
    """Disable core/ptrace dumps (`PR_SET_DUMPABLE=0`) and optionally lock `PR_SET_NO_NEW_PRIVS`."""
    try:
        libc = ctypes.CDLL("libc.so.6", use_errno=True)
        libc.prctl(PR_SET_DUMPABLE, 0, 0, 0, 0)
        if no_new_privs:
            libc.prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)
    except OSError:
        pass


def sha256_file(path: Path) -> FileDigest:
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as handle:
        while chunk := handle.read(COPY_CHUNK_BYTES):
            digest.update(chunk)
            size += len(chunk)
    return FileDigest(sha256=digest.hexdigest(), size_bytes=size)


def load_manifest(manifest_path: Path) -> LoadedManifest:
    """Load `deliverable_manifest.json` into typed `ManifestEntry` records."""
    raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    entries = tuple(
        ManifestEntry(
            path=str(row["path"]),
            present=bool(row["present"]),
            sha256=str(row["sha256"]),
            size_bytes=int(row["size_bytes"]),
            executable=bool(row["executable"]),
            mode=str(row["mode"]),
        )
        for row in (raw.get("files") or [])
    )
    return LoadedManifest(entries=entries, expected_sha256=str(raw["manifest_sha256"]))


def compute_server_sha256(supervisor_dir: Path) -> str:
    """Hash all Supervisor and worker source files in canonical sorted order."""
    entries: list[tuple[str, str]] = []
    for path in sorted(supervisor_dir.rglob("*")):
        if "__pycache__" in path.parts or path.is_symlink() or not path.is_file():
            continue
        if path.suffix not in HASHED_SUFFIXES:
            continue
        rel = path.relative_to(supervisor_dir).as_posix()
        entries.append((rel, sha256_file(path).sha256))
    payload = json.dumps(entries, separators=(",", ":")).encode("utf-8")
    return sha256_bytes(payload)


def verify_disk_manifest(entries: Iterable[ManifestEntry]) -> DiskManifestCheck:
    """Re-verify every declared extracted artifact on disk (`lstat` regular file + SHA-256)."""
    errors: list[str] = []
    canonical: list[dict[str, object]] = []

    for item in sorted(entries, key=lambda row: row.path):
        try:
            st = os.lstat(item.path)
            exists = True
        except FileNotFoundError:
            st, exists = None, False
        except OSError as exc:
            errors.append(f"lstat error on {item.path}: {exc}")
            st, exists = None, False

        if not item.present:
            if exists:
                errors.append(f"absent deliverable unexpectedly appeared on disk: {item.path}")
            canonical.append({"path": item.path, "present": False, "sha256": "", "size_bytes": 0, "mode": item.mode})
            continue

        if not exists or st is None:
            errors.append(f"extracted deliverable disappeared: {item.path}")
            canonical.append({"path": item.path, "present": False, "sha256": "", "size_bytes": 0, "mode": item.mode})
            continue

        if not stat.S_ISREG(st.st_mode):
            errors.append(f"extracted deliverable is no longer a regular file: {item.path}")
            canonical.append({"path": item.path, "present": False, "sha256": "NON_REGULAR", "size_bytes": 0, "mode": item.mode})
            continue

        digest = sha256_file(Path(item.path))
        if digest.sha256 != item.sha256 or digest.size_bytes != item.size_bytes:
            errors.append(f"extracted deliverable mutated on disk: {item.path} (sha {digest.sha256} != {item.sha256})")
        canonical.append({
            "path": item.path, "present": True, "sha256": digest.sha256,
            "size_bytes": digest.size_bytes, "mode": item.mode,
        })

    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return DiskManifestCheck(manifest_sha256=sha256_bytes(encoded), errors=tuple(errors))


def list_worker_procs(worker_uid: int) -> list[WorkerProcess]:
    """Return live processes owned by `worker_uid`."""
    found: list[WorkerProcess] = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        pid = int(entry)
        try:
            if os.stat(f"/proc/{pid}").st_uid != worker_uid:
                continue
            found.append(WorkerProcess(pid=pid, pgid=os.getpgid(pid)))
        except OSError:
            continue
    return found


def kill_stray_worker_procs(worker_uid: int, protected_pgids: set[int]) -> None:
    """Deterministically `SIGKILL` every `worker_uid` process outside active managed services."""
    for _ in range(3):
        victims = [proc.pid for proc in list_worker_procs(worker_uid) if proc.pgid not in protected_pgids]
        if not victims:
            return
        for pid in victims:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        time.sleep(0.02)
