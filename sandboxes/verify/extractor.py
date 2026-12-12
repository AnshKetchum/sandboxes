"""Host-side fixed regular-file artifact extractor & read-only injector."""

from __future__ import annotations

import hashlib
import posixpath
import shlex
import tarfile
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Optional

from ..clean_room import COPY_CHUNK_BYTES
from ..docker_provider import DockerProvider
from ..errors import SandboxOpenError
from .docker_stat import (
    ContainerPathStat,
    ancestor_directories,
    is_lockable_parent_dir,
    stat_container_path,
)
from .spec import (
    ArtifactSpec,
    DeliverableManifest,
    ExtractedFileEntry,
    MAX_ARTIFACTS_TOTAL_BYTES,
    VerificationSpec,
    compute_manifest_sha256,
)


@dataclass(frozen=True)
class _UnpackedFile:
    size_bytes: int
    sha256: str
    rejection: Optional[str] = None


@dataclass(frozen=True)
class _SingleExtractResult:
    entry: ExtractedFileEntry
    rejection: Optional[str] = None
    missing_required: bool = False

# WHY: the owner is root and the worker is not, so nobody who runs solver code can write either way. Without the owner's write
# bit a test's own copy of the workspace (`cp -a`, `shutil.copytree`) was read-only too, and a correct program failed in it.
INJECTED_MODES = {"0444": "0644", "0555": "0755"}


def _absent_entry(art: ArtifactSpec, mode_str: Literal["0444", "0555"]) -> ExtractedFileEntry:
    return ExtractedFileEntry(
        path=art.path, present=False, required=art.required,
        sha256="", size_bytes=0, executable=art.executable, mode=mode_str,
    )


class ArtifactExtractor:
    """Extracts an exact, predefined list of regular files from a stopped solver container."""

    def ensure_stopped(self, provider: DockerProvider, container_id: str) -> None:
        """Stop `container_id` and verify `State.Running == false` before reading files."""
        inspect = provider._docker("inspect", "-f", "{{.State.Running}}", container_id, timeout=30)
        if inspect.returncode != 0:
            raise SandboxOpenError(f"cannot inspect solver container {container_id}: {inspect.stderr[-500:]}")
        if inspect.stdout.strip().lower() == "true":
            stop = provider._docker("stop", "-t", "5", container_id, timeout=60)
            if stop.returncode != 0:
                provider._docker("kill", container_id, timeout=30)
            recheck = provider._docker("inspect", "-f", "{{.State.Running}}", container_id, timeout=30)
            if recheck.returncode != 0 or recheck.stdout.strip().lower() == "true":
                raise SandboxOpenError(f"failed to stop solver container {container_id} before extraction")

    def extract(
        self, provider: DockerProvider, container_id: str, spec: VerificationSpec, trial_id: str, dest_dir: Path
    ) -> DeliverableManifest:
        """Extract every enumerated regular file in `spec.artifacts` into `dest_dir`."""
        self.ensure_stopped(provider, container_id)
        dest_dir = Path(dest_dir)
        files_root = dest_dir / "files"
        files_root.mkdir(parents=True, exist_ok=True)

        ancestor_cache: dict[str, ContainerPathStat] = {}
        entries: list[ExtractedFileEntry] = []
        rejected_reasons: list[str] = []
        missing_required: list[str] = []
        total_bytes = 0

        with tempfile.TemporaryDirectory(prefix="gh-extract-") as tmp:
            tmp_dir = Path(tmp)
            for idx, art in enumerate(sorted(spec.artifacts, key=lambda item: item.path)):
                outcome = self._extract_one(
                    provider=provider, container_id=container_id, art=art,
                    part_tar=tmp_dir / f"art_{idx}.tar", files_root=files_root,
                    ancestor_cache=ancestor_cache, current_total_bytes=total_bytes,
                )
                entries.append(outcome.entry)
                if outcome.entry.present:
                    total_bytes += outcome.entry.size_bytes
                if outcome.rejection:
                    rejected_reasons.append(outcome.rejection)
                if outcome.missing_required:
                    missing_required.append(art.path)

        manifest = DeliverableManifest(
            trial_id=trial_id, files=entries, total_bytes=total_bytes,
            manifest_sha256=compute_manifest_sha256(entries),
            rejected_reasons=rejected_reasons, missing_required=missing_required,
        )
        (dest_dir / "deliverable_manifest.json").write_text(manifest.model_dump_json(indent=2), encoding="utf-8")
        return manifest

    def _extract_one(
        self, *, provider: DockerProvider, container_id: str, art: ArtifactSpec,
        part_tar: Path, files_root: Path, ancestor_cache: dict[str, ContainerPathStat], current_total_bytes: int,
    ) -> _SingleExtractResult:
        mode_str: Literal["0444", "0555"] = "0555" if art.executable else "0444"
        absent = _absent_entry(art, mode_str)

        for anc in ancestor_directories(art.path):
            anc_stat = ancestor_cache.get(anc)
            if anc_stat is None:
                anc_stat = stat_container_path(provider, container_id, anc)
                ancestor_cache[anc] = anc_stat
            if anc_stat.exists and not anc_stat.is_dir:
                reason = (
                    f"ancestor {anc!r} of {art.path!r} is not a real directory "
                    f"(mode={anc_stat.mode}, linkTarget={anc_stat.link_target!r})"
                )
                return _SingleExtractResult(absent, rejection=reason, missing_required=art.required)

        stat = stat_container_path(provider, container_id, art.path)
        if not stat.exists:
            return _SingleExtractResult(absent, missing_required=art.required)
        if not stat.is_reg:
            reason = f"artifact {art.path!r} is not a regular file (mode={stat.mode}, linkTarget={stat.link_target!r})"
            return _SingleExtractResult(absent, rejection=reason, missing_required=art.required)
        if stat.size > art.max_bytes:
            reason = f"artifact {art.path!r} size {stat.size} exceeds max_bytes {art.max_bytes}"
            return _SingleExtractResult(absent, rejection=reason, missing_required=art.required)
        if current_total_bytes + stat.size > MAX_ARTIFACTS_TOTAL_BYTES:
            reason = f"artifact {art.path!r} pushes total extracted bytes over {MAX_ARTIFACTS_TOTAL_BYTES}"
            return _SingleExtractResult(absent, rejection=reason, missing_required=art.required)

        if not provider.export_container_path_tar(container_id, art.path, part_tar, timeout=180.0):
            return _SingleExtractResult(absent, missing_required=art.required)

        out_file = files_root / art.path.lstrip("/")
        out_file.parent.mkdir(parents=True, exist_ok=True)
        unpacked = self._unpack_single_regular_file(part_tar, out_file, art.path, art.max_bytes)
        if unpacked.rejection is not None:
            out_file.unlink(missing_ok=True)
            return _SingleExtractResult(absent, rejection=unpacked.rejection, missing_required=art.required)

        entry = ExtractedFileEntry(
            path=art.path, present=True, required=art.required,
            sha256=unpacked.sha256, size_bytes=unpacked.size_bytes, executable=art.executable, mode=mode_str,
        )
        return _SingleExtractResult(entry)

    def _unpack_single_regular_file(
        self, tar_path: Path, out_file: Path, declared_path: str, max_bytes: int
    ) -> _UnpackedFile:
        try:
            with tarfile.open(tar_path, "r:") as tf:
                members = tf.getmembers()
                if len(members) != 1:
                    return _UnpackedFile(0, "", f"artifact {declared_path!r} tar had {len(members)} members (expected 1)")
                member = members[0]
                if not member.isreg():
                    return _UnpackedFile(0, "", f"artifact {declared_path!r} tar member is not a regular file")
                if member.size < 0 or member.size > max_bytes:
                    return _UnpackedFile(0, "", f"artifact {declared_path!r} tar size {member.size} exceeds max_bytes {max_bytes}")
                stream = tf.extractfile(member)
                if stream is None:
                    return _UnpackedFile(0, "", f"artifact {declared_path!r} had unreadable stream")
                digest = hashlib.sha256()
                written = 0
                with out_file.open("wb") as handle:
                    while chunk := stream.read(COPY_CHUNK_BYTES):
                        written += len(chunk)
                        if written > max_bytes:
                            return _UnpackedFile(0, "", f"artifact {declared_path!r} stream exceeded max_bytes {max_bytes}")
                        digest.update(chunk)
                        handle.write(chunk)
                return _UnpackedFile(size_bytes=written, sha256=digest.hexdigest())
        except (tarfile.TarError, OSError) as exc:
            return _UnpackedFile(0, "", f"artifact {declared_path!r} unpack error: {exc}")

    def inject_into_verification_solver(
        self, provider: DockerProvider, container_id: str, manifest: DeliverableManifest, staged_dir: Path
    ) -> None:
        """Inject ONLY extracted regular files locked `root:root 0644/0755`, locking parents `0755`."""
        files_root = Path(staged_dir) / "files"
        lock_dirs: set[str] = set()

        for entry in manifest.files:
            parent = posixpath.dirname(entry.path)
            if is_lockable_parent_dir(parent):
                lock_dirs.add(parent)
                lock_dirs.update(anc for anc in ancestor_directories(entry.path) if is_lockable_parent_dir(anc))

            if entry.present:
                local_src = files_root / entry.path.lstrip("/")
                if not local_src.is_file():
                    raise SandboxOpenError(f"staged extracted file missing on host: {local_src}")
                prep = provider._docker(
                    "exec", "--user", "root", container_id, "sh", "-c",
                    f"mkdir -p {shlex.quote(parent)} && rm -rf {shlex.quote(entry.path)}", timeout=30,
                )
                if prep.returncode != 0:
                    raise SandboxOpenError(f"inject prep failed for {entry.path}: {prep.stderr[-500:]}")
                cp = provider._docker("cp", provider._host_path(local_src), f"{container_id}:{entry.path}", timeout=180)
                if cp.returncode != 0:
                    raise SandboxOpenError(f"inject docker cp failed for {entry.path}: {cp.stderr[-500:]}")
                lk = provider._docker(
                    "exec", "--user", "root", container_id, "sh", "-c",
                    f"chown 0:0 {shlex.quote(entry.path)} && chmod {INJECTED_MODES[entry.mode]} {shlex.quote(entry.path)}", timeout=30,
                )
                if lk.returncode != 0:
                    raise SandboxOpenError(f"inject chmod failed for {entry.path}: {lk.stderr[-500:]}")
            else:
                rm = provider._docker("exec", "--user", "root", container_id, "rm", "-f", entry.path, timeout=30)
                if rm.returncode != 0:
                    raise SandboxOpenError(f"inject rm failed for absent {entry.path}: {rm.stderr[-500:]}")

        for directory in sorted(lock_dirs, key=lambda d: d.count("/"), reverse=True):
            res = provider._docker(
                "exec", "--user", "root", container_id, "sh", "-c",
                f"if [ -d {shlex.quote(directory)} ]; then "
                f"chown 0:0 {shlex.quote(directory)} && chmod 0755 {shlex.quote(directory)}; fi",
                timeout=30,
            )
            if res.returncode != 0:
                raise SandboxOpenError(f"failed locking parent dir {directory}: {res.stderr[-500:]}")
