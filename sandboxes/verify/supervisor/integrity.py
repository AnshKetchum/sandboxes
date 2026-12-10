"""Stdlib-only Supervisor hardening, cryptographic hashing, manifest checks, and worker reaping."""

from __future__ import annotations

import ctypes
import hashlib
import json
import os
import signal
import stat
import subprocess
import sys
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


def _load_libc() -> ctypes.CDLL | None:
    """Resolve current process libc once at import (works on glibc and musl, safe across fork)."""
    for lib_name in (None, "libc.so.6"):
        try:
            lib = ctypes.CDLL(lib_name, use_errno=True)
            if hasattr(lib, "prctl"):
                return lib
        except OSError:
            continue
    return None


_LIBC = _load_libc()


@dataclass(frozen=True)
class FileDigest:
    sha256: str
    size_bytes: int


@dataclass(frozen=True)
class BoundedReadResult:
    data: bytes
    truncated: bool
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
    if _LIBC is None:
        return
    try:
        rc = _LIBC.prctl(PR_SET_DUMPABLE, 0, 0, 0, 0)
        if rc != 0:
            raise OSError(ctypes.get_errno(), "prctl(PR_SET_DUMPABLE) failed")
        if no_new_privs:
            rc2 = _LIBC.prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0)
            if rc2 != 0:
                raise OSError(ctypes.get_errno(), "prctl(PR_SET_NO_NEW_PRIVS) failed")
    except OSError:
        if no_new_privs:
            raise


def open_regular_nofollow(
    base_dir: Path, rel_path: str, *, expected_uid: int | None = None
) -> tuple[int, os.stat_result] | None:
    """Walk `rel_path` beneath `base_dir` with `O_NOFOLLOW` at every component and verify regular file."""
    parts = [p for p in rel_path.split("/") if p]
    if not parts or any(p in (".", "..") for p in parts):
        return None
    dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    leaf_flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    cur_fd = -1
    try:
        cur_fd = os.open(str(base_dir), dir_flags)
        for comp in parts[:-1]:
            nxt = os.open(comp, dir_flags, dir_fd=cur_fd)
            os.close(cur_fd)
            cur_fd = nxt
        leaf_fd = os.open(parts[-1], leaf_flags, dir_fd=cur_fd)
    except OSError:
        return None
    finally:
        if cur_fd >= 0:
            try:
                os.close(cur_fd)
            except OSError:
                pass
    try:
        st = os.fstat(leaf_fd)
        if not stat.S_ISREG(st.st_mode):
            os.close(leaf_fd)
            return None
        if expected_uid is not None and st.st_uid != expected_uid:
            os.close(leaf_fd)
            return None
        return leaf_fd, st
    except OSError:
        try:
            os.close(leaf_fd)
        except OSError:
            pass
        return None


def read_fd_bounded(fd: int, limit: int) -> bytes:
    """Read at most `limit` bytes from open regular-file descriptor `fd` and close it."""
    buf = bytearray()
    try:
        while len(buf) < limit:
            chunk = os.read(fd, min(COPY_CHUNK_BYTES, limit - len(buf)))
            if not chunk:
                break
            buf.extend(chunk)
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
    return bytes(buf)


def hash_and_read_fd_bounded(fd: int, limit: int) -> BoundedReadResult:
    """Stream SHA-256 over full regular file `fd` while retaining at most `limit` bytes in RAM."""
    digest = hashlib.sha256()
    buf = bytearray()
    size = 0
    truncated = False
    try:
        while True:
            chunk = os.read(fd, COPY_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
            if len(buf) < limit:
                take = limit - len(buf)
                buf.extend(chunk[:take])
                if len(chunk) > take:
                    truncated = True
            else:
                truncated = True
    finally:
        try:
            os.close(fd)
        except OSError:
            pass
    return BoundedReadResult(data=bytes(buf), truncated=truncated, sha256=digest.hexdigest(), size_bytes=size)


def sha256_file(path: Path) -> FileDigest:
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open(str(path), flags)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise OSError(f"not a regular file: {path}")
        digest = hashlib.sha256()
        size = 0
        while True:
            chunk = os.read(fd, COPY_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
            size += len(chunk)
        return FileDigest(sha256=digest.hexdigest(), size_bytes=size)
    finally:
        os.close(fd)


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


def _atomic_kill_all_for_uid(worker_uid: int) -> None:
    """Atomically SIGKILL every process of `worker_uid` inside the container PID namespace via `kill(-1, SIGKILL)`."""
    if os.geteuid() != 0 or worker_uid <= 0:
        return
    try:
        subprocess.run(
            [sys.executable, "-I", "-c", "import os, signal; os.kill(-1, signal.SIGKILL)"],
            user=worker_uid,
            group=worker_uid,
            extra_groups=[],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5.0,
            check=False,
        )
    except Exception:
        pass


def kill_stray_worker_procs(worker_uid: int, protected_pgids: set[int]) -> None:
    """Deterministically `SIGKILL` every `worker_uid` process outside active managed services."""
    if not protected_pgids:
        if list_worker_procs(worker_uid):
            _atomic_kill_all_for_uid(worker_uid)
    for _ in range(10):
        victims = [proc.pid for proc in list_worker_procs(worker_uid) if proc.pgid not in protected_pgids]
        if not victims:
            return
        if not protected_pgids:
            _atomic_kill_all_for_uid(worker_uid)
        for pid in victims:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        time.sleep(0.02)
