"""Canonical clean-room path validation, untrusted tar filtering, and unpack helpers.

Shared across `sandboxes`, `euphoria`, and `greenhouse` so local Docker checks, `renew_main()` multi-container
grading, and Euphoria clean-room verification all enforce the exact same security boundary.
"""

from __future__ import annotations

import hashlib
import posixpath
import shlex
import tarfile
from pathlib import Path, PurePosixPath
from typing import Sequence

CLEAN_ROOM_KEY = "clean_room_paths"
SERVICES_KEY = "clean_room_services"
KEPT_MODE_BITS = 0o1777  # preserve mode + sticky bit; strip setuid (0o4000) and setgid (0o2000)
DROPPED_SHOWN = 50
COPY_CHUNK_BYTES = 65536
DEFAULT_MAX_BYTES = 2 * 1024 * 1024 * 1024       # 2 GiB post-expansion cap
DEFAULT_MAX_FILE_BYTES = 512 * 1024 * 1024       # 512 MiB per regular file
DEFAULT_MAX_MEMBERS = 100_000
USTAR_MAX_NAME = 100
USTAR_MAX_ID = 0o7777777
USTAR_MAX_SIZE = 0o77777777777

NEVER_CARRIED: tuple[str, ...] = (
    "/bin",
    "/sbin",
    "/etc",
    "/usr",
    "/lib",
    "/lib32",
    "/lib64",
    "/libx32",
    "/root",
    "/dev",
    "/proc",
    "/sys",
    "/run",
    "/tmp",
    "/tests",
    "/solution",
    "/logs",
    "/pristine",
    "/__modal",
    "/opt/gh_grader",
    "/opt/gh-grader",
    "/opt/gh_python",
    "/opt/gh-python",
    "/opt/uv-cache",
)


class CleanRoomValidationError(ValueError):
    """Raised when `clean_room_paths` declares an invalid or forbidden path."""


class DeliverableLimitError(RuntimeError):
    """Raised when a solver's packed deliverable violates member-count or post-expansion size caps."""


def is_tests_upload_path(target: str) -> bool:
    """Return True iff `target` resolves to `/tests` or a path strictly beneath `/tests/`."""
    raw = str(target or "")
    if "\x00" in raw or not raw.startswith("/"):
        return False
    norm = posixpath.normpath(raw)
    return norm == "/tests" or norm.startswith("/tests/")


def is_within_paths(path: str, paths: Sequence[str]) -> bool:
    """Return True iff normalized absolute POSIX `path` equals or lies below one of `paths`."""
    return any(path == root or path.startswith(root + "/") for root in paths)


def validate_clean_room_paths(paths: object) -> list[str]:
    """Validate and deduplicate `clean_room_paths` entries, rejecting `..`, `/`, NUL bytes, and OS/grader roots."""
    if not isinstance(paths, (list, tuple)) or not all(isinstance(p, str) for p in paths):
        raise CleanRoomValidationError(f"{CLEAN_ROOM_KEY} must be a list of absolute paths, got {paths!r}")
    validated: list[str] = []
    for raw in paths:
        if not raw or "\x00" in raw:
            raise CleanRoomValidationError(f"{CLEAN_ROOM_KEY}: invalid empty or NUL-containing path {raw!r}")
        parsed = PurePosixPath(raw)
        if not parsed.is_absolute() or ".." in parsed.parts:
            raise CleanRoomValidationError(f"{CLEAN_ROOM_KEY}: {raw!r} must be an absolute path without '..'")
        norm = posixpath.normpath(str(parsed))
        if norm == "/":
            raise CleanRoomValidationError(f"{CLEAN_ROOM_KEY}: '/' cannot be carried")
        for denied in NEVER_CARRIED:
            if norm == denied or norm.startswith(denied + "/") or denied.startswith(norm + "/"):
                raise CleanRoomValidationError(
                    f"{CLEAN_ROOM_KEY}: {raw!r} overlaps forbidden system/grader root {denied!r}"
                )
        if norm not in validated:
            validated.append(norm)
    return validated


def get_member_path(name: str) -> str | None:
    """Return the normalized absolute POSIX path a tar member extracts to under `/`, or None if unsafe."""
    if not name or "\x00" in name:
        return None
    parts = [part for part in PurePosixPath(name).parts if part not in ("/", "", ".")]
    if not parts or ".." in parts:
        return None
    return "/" + "/".join(parts)


def resolve_symlink_target(link_path: str, linkname: str) -> str | None:
    """Lexically resolve a symlink target against `link_path`'s parent directory, or None if invalid."""
    if not linkname or "\x00" in linkname:
        return None
    if linkname.startswith("/"):
        return posixpath.normpath(linkname)
    parent = posixpath.dirname(link_path)
    return posixpath.normpath(posixpath.join(parent, linkname))


def should_drop_bytecode_or_pth(path: str) -> bool:
    """Return True for compiled Python bytecode or `.pth` files that can poison fresh-container imports."""
    lower = path.lower()
    if lower.endswith(".pth"):
        return True
    if lower.endswith((".pyc", ".pyo")):
        return True
    return False


def fits_ustar(path: str, member: tarfile.TarInfo, content: tarfile.TarInfo) -> bool:
    """Return True iff `member` can be encoded cleanly in POSIX ustar without PAX extended headers."""
    rel_bytes = path.lstrip("/").encode("utf-8", errors="surrogateescape")
    if len(rel_bytes) > USTAR_MAX_NAME:
        return False
    if member.issym() and len(member.linkname.encode("utf-8", errors="surrogateescape")) > USTAR_MAX_NAME:
        return False
    if member.uid > USTAR_MAX_ID or member.gid > USTAR_MAX_ID or member.uid < 0 or member.gid < 0:
        return False
    if content.isreg() and content.size > USTAR_MAX_SIZE:
        return False
    return True


def make_clean_member(member: tarfile.TarInfo, path: str, content: tarfile.TarInfo) -> tarfile.TarInfo:
    """Build a fresh TarInfo stripping setuid/setgid bits and all PAX xattrs/capabilities."""
    info = tarfile.TarInfo(path.lstrip("/"))
    info.type = tarfile.REGTYPE if content.isreg() else member.type
    mode_source = content if member.islnk() else member
    info.mode = mode_source.mode & KEPT_MODE_BITS
    info.uid = max(0, int(member.uid))
    info.gid = max(0, int(member.gid))
    info.mtime = int(member.mtime)
    info.size = content.size if content.isreg() else 0
    info.linkname = member.linkname if member.issym() else ""
    return info


def get_drop_reason(
    member: tarfile.TarInfo,
    path: str | None,
    allowed_paths: Sequence[str],
    root_set: set[str],
    seen_links: set[str],
    kept: dict[str, tarfile.TarInfo],
    *,
    drop_pycache: bool,
) -> str | None:
    """Return a concise drop reason for `member`, or None when it may cross into the clean room."""
    if path is None:
        return "unsafe name"
    if not is_within_paths(path, allowed_paths):
        return "outside the declared paths"
    if not (member.isreg() or member.isdir() or member.issym() or member.islnk()):
        return "not a regular file, directory or symlink"
    if path in kept:
        return "duplicate"
    if any(str(parent) in seen_links for parent in PurePosixPath(path).parents):
        return "below a symlink"
    if member.issym():
        if path in root_set:
            return "symlink on declared root"
        target = resolve_symlink_target(path, member.linkname)
        if target is None or not is_within_paths(target, allowed_paths):
            return "symlink target escapes declared paths"
    if member.islnk():
        link_target = get_member_path(member.linkname)
        target_member = kept.get(link_target) if link_target else None
        if target_member is None or not target_member.isreg():
            return "a hard link to a file not carried"
    if drop_pycache and (member.isreg() or member.islnk()) and should_drop_bytecode_or_pth(path):
        return "python bytecode or .pth file"
    return None


def compute_file_sha256(path: Path) -> str:
    """Return the hex SHA-256 digest of `path` using bounded-memory reads."""
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(COPY_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def filter_archive(
    source: Path,
    target: Path,
    paths: Sequence[str],
    *,
    max_bytes: int = DEFAULT_MAX_BYTES,
    max_members: int = DEFAULT_MAX_MEMBERS,
    max_file_bytes: int = DEFAULT_MAX_FILE_BYTES,
    drop_pycache: bool = True,
) -> dict:
    """Filter an untrusted tar archive `source` into sanitized `target` under strict path, symlink, and size rules."""
    allowed = validate_clean_room_paths(list(paths))
    root_set = set(allowed)
    dropped: list[str] = []
    dropped_count = 0
    kept: dict[str, tarfile.TarInfo] = {}
    selected: list[tuple[tarfile.TarInfo, str, tarfile.TarInfo]] = []
    seen_links: set[str] = set()
    total_bytes = 0
    use_ustar = True

    with tarfile.open(source, "r:") as src:
        members: list[tarfile.TarInfo] = []
        for member in src:
            if len(members) >= max_members * 2:
                raise DeliverableLimitError(
                    f"clean-room archive exceeds raw member scan limit ({max_members * 2})"
                )
            members.append(member)
            if member.issym():
                link_path = get_member_path(member.name)
                if link_path is not None:
                    seen_links.add(link_path)

        for member in members:
            path = get_member_path(member.name)
            reason = get_drop_reason(
                member, path, allowed, root_set, seen_links, kept, drop_pycache=drop_pycache
            )
            if reason is not None:
                dropped_count += 1
                if len(dropped) < DROPPED_SHOWN:
                    dropped.append(f"{member.name}: {reason}")
                continue
            assert path is not None
            content = kept[get_member_path(member.linkname) or ""] if member.islnk() else member
            if len(selected) >= max_members:
                raise DeliverableLimitError(f"clean-room deliverable exceeds max_members ({max_members})")
            if content.isreg():
                if content.size > max_file_bytes:
                    raise DeliverableLimitError(
                        f"clean-room file {path} ({content.size} bytes) exceeds max_file_bytes ({max_file_bytes})"
                    )
                total_bytes += content.size
                if total_bytes > max_bytes:
                    raise DeliverableLimitError(
                        f"clean-room deliverable exceeds post-expansion max_bytes ({max_bytes})"
                    )
            kept[path] = content
            selected.append((member, path, content))
            if use_ustar and not fits_ustar(path, member, content):
                use_ustar = False

        tar_fmt = tarfile.USTAR_FORMAT if use_ustar else tarfile.PAX_FORMAT
        target.parent.mkdir(parents=True, exist_ok=True)
        with tarfile.open(target, "w:", format=tar_fmt) as dst:
            for member, path, content in selected:
                clean_info = make_clean_member(member, path, content)
                fileobj = src.extractfile(content) if content.isreg() else None
                dst.addfile(clean_info, fileobj)

    return {
        "members": len(selected),
        "bytes": total_bytes,
        "dropped_count": dropped_count,
        "dropped": dropped,
        "archive_sha256": compute_file_sha256(target),
    }


def prefix_tar_member_name(name: str, parent_prefix: str) -> str:
    """Prefix a `docker cp` tar member name (rooted at basename) with `parent_prefix` relative to `/`."""
    cleaned = name.lstrip("/")
    if cleaned.startswith("./"):
        cleaned = cleaned[2:]
    if not parent_prefix:
        return cleaned
    if not cleaned:
        return parent_prefix
    return f"{parent_prefix}/{cleaned}"


def merge_docker_cp_archives(entries: Sequence[tuple[str, Path]], raw_target: Path) -> None:
    """Combine per-path `docker cp <ctr>:<path> -` tar files into one root-relative raw tar archive."""
    raw_target.parent.mkdir(parents=True, exist_ok=True)
    with tarfile.open(raw_target, "w:", format=tarfile.PAX_FORMAT) as dst:
        for declared_path, cp_tar in entries:
            if not cp_tar.is_file() or cp_tar.stat().st_size == 0:
                continue
            parent = posixpath.dirname(declared_path).lstrip("/")
            with tarfile.open(cp_tar, "r:") as src:
                for member in src:
                    if "\x00" in member.name or ".." in PurePosixPath(member.name).parts:
                        continue
                    rel = prefix_tar_member_name(member.name, parent)
                    cloned = tarfile.TarInfo(rel)
                    cloned.type = member.type
                    cloned.mode = member.mode
                    cloned.uid = member.uid
                    cloned.gid = member.gid
                    cloned.mtime = member.mtime
                    cloned.size = member.size if member.isreg() else 0
                    if member.issym():
                        cloned.linkname = member.linkname
                    elif member.islnk():
                        cloned.linkname = prefix_tar_member_name(member.linkname, parent)
                    fileobj = src.extractfile(member) if member.isreg() else None
                    dst.addfile(cloned, fileobj)


def get_unpack_command(paths: Sequence[str], archive: str) -> str:
    """Build a POSIX `sh` command that replaces `paths` with the contents of `archive` (GNU and BusyBox tar safe)."""
    validated = validate_clean_room_paths(list(paths))
    quoted_archive = shlex.quote(archive)
    if not validated:
        return f"rm -f -- {quoted_archive}"
    clear_parts = []
    for path in validated:
        qp = shlex.quote(path)
        clear_parts.append(
            f'if command -v mountpoint >/dev/null 2>&1 && mountpoint -q {qp} 2>/dev/null; then '
            f'find {qp} -mindepth 1 -maxdepth 1 -exec rm -rf -- {{}} +; '
            f'else rm -rf -- {qp}; fi'
        )
    clear_cmd = " && ".join(clear_parts)
    extract_cmd = (
        f'if tar --version 2>/dev/null | grep -q "GNU tar"; then '
        f'tar --extract --numeric-owner --file {quoted_archive} --directory /; '
        f'else tar -x -f {quoted_archive} -C /; fi'
    )
    return f"set -e; {clear_cmd}; {extract_cmd}; rm -f -- {quoted_archive}"
