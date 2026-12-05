"""Unit tests for canonical clean-room path validation, untrusted tar filtering, and compose `renew_main()`."""

from __future__ import annotations

import asyncio
import io
import json
import tarfile
from pathlib import Path

import pytest

from sandboxes.clean_room import (
    CleanRoomValidationError,
    DeliverableLimitError,
    filter_archive,
    get_unpack_command,
    is_tests_upload_path,
    merge_docker_cp_archives,
    validate_clean_room_paths,
)
from sandboxes.models import CommandResult


def add_member(
    tar: tarfile.TarFile,
    name: str,
    kind: bytes = tarfile.REGTYPE,
    data: bytes = b"",
    mode: int = 0o644,
    linkname: str = "",
    pax_headers: dict[str, str] | None = None,
) -> None:
    info = tarfile.TarInfo(name)
    info.type = kind
    info.mode = mode
    info.linkname = linkname
    info.size = len(data) if kind == tarfile.REGTYPE else 0
    if pax_headers:
        info.pax_headers = dict(pax_headers)
    tar.addfile(info, io.BytesIO(data) if kind == tarfile.REGTYPE else None)


def write_tar(path: Path, build) -> Path:
    with tarfile.open(path, "w:", format=tarfile.PAX_FORMAT) as tar:
        build(tar)
    return path


def read_tar_members(path: Path) -> dict[str, tarfile.TarInfo]:
    with tarfile.open(path, "r:") as tar:
        return {m.name: m for m in tar.getmembers()}


def test_validate_clean_room_paths_normalizes_and_deduplicates():
    assert validate_clean_room_paths([]) == []
    assert validate_clean_room_paths(["/workspace/", "/app/out", "/workspace"]) == ["/workspace", "/app/out"]
    assert validate_clean_room_paths(["/var/lib/postgresql"]) == ["/var/lib/postgresql"]


@pytest.mark.parametrize(
    "bad",
    [
        "/workspace",
        [123],
        [""],
        ["/workspace\x00evil"],
        ["workspace"],
        ["/"],
        ["/workspace/../etc"],
        ["/etc"],
        ["/etc/nginx"],
        ["/usr/local"],
        ["/tests"],
        ["/tests/sub"],
        ["/pristine"],
        ["/opt"],  # parent overlaps forbidden /opt/gh_grader
        ["/opt/gh_grader"],
        ["/root"],
        ["/tmp"],
        ["/logs"],
        ["/bin"],
        ["/lib64"],
        ["/solution"],
    ],
)
def test_validate_clean_room_paths_rejects_invalid_and_forbidden(bad):
    with pytest.raises(CleanRoomValidationError):
        validate_clean_room_paths(bad)


@pytest.mark.parametrize(
    "target, expected",
    [
        ("/tests", True),
        ("/tests/", True),
        ("/tests/test.sh", True),
        ("/tests/sub/a.py", True),
        ("/tests/a/../b", True),
        ("/tests_foo", False),
        ("/tests_foo/bar", False),
        ("/tests/../workspace", False),
        ("/workspace/tests", False),
        ("tests/test.sh", False),
        ("/tests\x00/a", False),
        ("", False),
    ],
)
def test_is_tests_upload_path_uses_exact_segment_boundary(target, expected):
    assert is_tests_upload_path(target) is expected


def test_filter_archive_enforces_security_rules(tmp_path):
    def build(tar: tarfile.TarFile) -> None:
        add_member(tar, "workspace", tarfile.DIRTYPE, mode=0o755)
        add_member(tar, "workspace/app.py", data=b"OK = True\n", mode=0o755, pax_headers={"SCHILY.xattr.security.capability": "x"})
        add_member(tar, "workspace/app.py", data=b"TAMPER = True\n")  # duplicate
        add_member(tar, "workspace/suid", data=b"#!/bin/sh\n", mode=0o6755)
        add_member(tar, "workspace/sticky", tarfile.DIRTYPE, mode=0o1777)
        add_member(tar, "workspace/internal_link", tarfile.SYMTYPE, linkname="app.py")
        add_member(tar, "workspace/rel_sub", tarfile.DIRTYPE, mode=0o755)
        add_member(tar, "workspace/rel_sub/ok", tarfile.SYMTYPE, linkname="../app.py")
        add_member(tar, "workspace/escape_abs", tarfile.SYMTYPE, linkname="/etc/passwd")
        add_member(tar, "workspace/escape_rel", tarfile.SYMTYPE, linkname="../etc/shadow")
        add_member(tar, "workspace/escape_dev", tarfile.SYMTYPE, linkname="/dev/zero")
        add_member(tar, "workspace/escape_abs/nested.py", data=b"x\n")
        add_member(tar, "workspace/internal_link/child.py", data=b"x\n")
        add_member(tar, "workspace/cache.pyc", data=b"\x00\x00")
        add_member(tar, "workspace/opt.pyo", data=b"\x00\x00")
        add_member(tar, "workspace/evil.pth", data=b"import os\n")
        add_member(tar, "workspace/fifo", tarfile.FIFOTYPE)
        add_member(tar, "workspace/devnull", tarfile.CHRTYPE)
        add_member(tar, "etc/ld.so.preload", data=b"/tmp/x.so\n")
        add_member(tar, "workspace/../../etc/hosts", data=b"127.0.0.1 x\n")
        # Hard link whose own header mode is 0o000 should inherit content's mode (0o755).
        add_member(tar, "workspace/hard_copy", tarfile.LNKTYPE, mode=0o000, linkname="workspace/app.py")
        add_member(tar, "workspace/hard_outside", tarfile.LNKTYPE, linkname="etc/ld.so.preload")
        add_member(tar, "workspace/hard_dir", tarfile.LNKTYPE, linkname="workspace")

    raw = write_tar(tmp_path / "raw.tar", build)
    clean = tmp_path / "clean.tar"
    summary = filter_archive(raw, clean, ["/workspace"])

    kept = read_tar_members(clean)
    assert set(kept) == {
        "workspace",
        "workspace/app.py",
        "workspace/suid",
        "workspace/sticky",
        "workspace/internal_link",
        "workspace/rel_sub",
        "workspace/rel_sub/ok",
        "workspace/hard_copy",
    }
    assert kept["workspace/suid"].mode == 0o755
    assert kept["workspace/sticky"].mode == 0o1777
    assert kept["workspace/hard_copy"].isreg()
    assert kept["workspace/hard_copy"].mode == 0o755
    assert kept["workspace/app.py"].pax_headers == {}
    with tarfile.open(clean, "r:") as tar:
        assert tar.extractfile("workspace/app.py").read() == b"OK = True\n"
        assert tar.extractfile("workspace/hard_copy").read() == b"OK = True\n"
    assert summary["members"] == 8
    assert summary["dropped_count"] == 15
    assert len(summary["archive_sha256"]) == 64


def test_filter_archive_drops_symlink_on_declared_root_and_before_order(tmp_path):
    def build(tar: tarfile.TarFile) -> None:
        add_member(tar, "workspace/sub/file.txt", data=b"hi\n")  # precedes symlink in archive
        add_member(tar, "workspace/sub", tarfile.SYMTYPE, linkname="real")
        add_member(tar, "workspace", tarfile.SYMTYPE, linkname="/etc")

    raw = write_tar(tmp_path / "raw.tar", build)
    clean = tmp_path / "clean.tar"
    summary = filter_archive(raw, clean, ["/workspace"])
    assert read_tar_members(clean) == {}
    assert summary["dropped_count"] == 3


def test_filter_archive_rejects_hardlink_bomb_and_member_limits(tmp_path):
    payload = b"A" * 1024

    def build_bomb(tar: tarfile.TarFile) -> None:
        add_member(tar, "workspace/base.bin", data=payload)
        for i in range(5):
            add_member(tar, f"workspace/hl_{i}.bin", tarfile.LNKTYPE, linkname="workspace/base.bin")

    raw = write_tar(tmp_path / "bomb.tar", build_bomb)
    with pytest.raises(DeliverableLimitError, match="max_bytes"):
        filter_archive(raw, tmp_path / "out.tar", ["/workspace"], max_bytes=3000)

    with pytest.raises(DeliverableLimitError, match="max_members"):
        filter_archive(raw, tmp_path / "out2.tar", ["/workspace"], max_members=4)

    with pytest.raises(DeliverableLimitError, match="raw member scan limit"):
        filter_archive(raw, tmp_path / "out2b.tar", ["/workspace"], max_members=2)

    with pytest.raises(DeliverableLimitError, match="max_file_bytes"):
        filter_archive(raw, tmp_path / "out3.tar", ["/workspace"], max_file_bytes=512)


def test_filter_archive_uses_ustar_when_short_and_pax_when_long(tmp_path):
    short_raw = write_tar(
        tmp_path / "short.tar",
        lambda t: add_member(t, "workspace/a.txt", data=b"hi"),
    )
    short_clean = tmp_path / "short_clean.tar"
    filter_archive(short_raw, short_clean, ["/workspace"])
    short_hdr = short_clean.read_bytes()[:512]
    assert short_hdr[257:265] == b"ustar\x0000"
    assert short_hdr[156:157] == b"0"  # regular file header directly, no PAX 'x' header

    long_name = "workspace/" + ("a" * 120) + ".txt"
    long_raw = write_tar(
        tmp_path / "long.tar",
        lambda t: add_member(t, long_name, data=b"hi"),
    )
    long_clean = tmp_path / "long_clean.tar"
    filter_archive(long_raw, long_clean, ["/workspace"])
    assert long_clean.read_bytes()[156:157] == b"x"  # PAX extended header emitted for >100-byte name
    with tarfile.open(long_clean, "r:") as tar:
        assert long_name in tar.getnames()


def test_merge_docker_cp_archives_prefixes_nested_paths_and_hardlinks(tmp_path):
    part1 = write_tar(
        tmp_path / "p1.tar",
        lambda t: (
            add_member(t, "workspace", tarfile.DIRTYPE, mode=0o755),
            add_member(t, "workspace/x.txt", data=b"1"),
        ),
    )
    part2 = write_tar(
        tmp_path / "p2.tar",
        lambda t: (
            add_member(t, "out", tarfile.DIRTYPE, mode=0o755),
            add_member(t, "out/data.json", data=b"{}"),
            add_member(t, "out/alias.json", tarfile.LNKTYPE, linkname="out/data.json"),
        ),
    )
    merged = tmp_path / "merged.tar"
    merge_docker_cp_archives([("/workspace", part1), ("/app/out", part2)], merged)
    clean = tmp_path / "clean.tar"
    summary = filter_archive(merged, clean, ["/workspace", "/app/out"])
    assert set(read_tar_members(clean)) == {
        "workspace",
        "workspace/x.txt",
        "app/out",
        "app/out/data.json",
        "app/out/alias.json",
    }
    assert summary["members"] == 5


def test_get_unpack_command_handles_empty_and_mountpoints():
    assert get_unpack_command([], "/tmp/x.tar") == "rm -f -- /tmp/x.tar"
    cmd = get_unpack_command(["/workspace", "/app/out"], "/tmp/clean.tar")
    assert "mountpoint -q /workspace" in cmd
    assert "mountpoint -q /app/out" in cmd
    assert "GNU tar" in cmd
    assert "tar -x -f /tmp/clean.tar -C /" in cmd


def test_harbor_docker_carries_clean_room_paths_and_preserves_renewed(tmp_path, monkeypatch):
    pytest.importorskip("harbor")
    from harbor.models.task.config import EnvironmentConfig
    from harbor.models.trial.paths import TrialPaths
    from sandboxes import harbor_docker

    class RecordingProvider:
        def __init__(self, config):
            self.calls = []
            self._is_open = False
            self.name = "ctr-solver"

        def open_from_compose(self, environment_dir, **options):
            self._is_open = True

        @property
        def raw_env(self):
            return self.name

        def renew_main(self, carry_paths=(), keep_archive=None):
            self.calls.append(("renew", list(carry_paths)))
            self.name = "ctr-fresh"
            return {
                "solver_main": "ctr-solver",
                "grading_main": "ctr-fresh",
                "carried_paths": list(carry_paths),
                "members": 3,
                "bytes": 42,
                "dropped_count": 1,
                "archive_sha256": "a" * 64,
            }

        def run_command(self, command, timeout=300.0, cwd=None, user=None):
            self.calls.append(("run", command, user))
            return CommandResult(exit_code=0, output="", timed_out=False)

        def put_file(self, source, target, mode="file"):
            self.calls.append(("put", str(target), mode))

        def close(self):
            self._is_open = False

    monkeypatch.setattr(harbor_docker, "DockerProvider", RecordingProvider)
    env_dir = tmp_path / "environment"
    env_dir.mkdir()
    (env_dir / "Dockerfile").write_text("FROM python:3.12-slim\nWORKDIR /workspace\n")
    (env_dir / "docker-compose.yaml").write_text("services:\n  main:\n    build: .\n")
    (tmp_path / "task.toml").write_text('[metadata]\nclean_room_paths = ["/workspace"]\n')
    trial = TrialPaths(trial_dir=tmp_path / "trial")
    trial.mkdir()

    env = harbor_docker.DockerHarborEnvironment(
        environment_dir=env_dir,
        environment_name="t",
        session_id="t__1",
        trial_paths=trial,
        task_env_config=EnvironmentConfig(),
    )
    asyncio.run(env.start(force_build=False))
    # Uploading to /tests_foo must NOT trigger renewal.
    asyncio.run(env.upload_dir(tmp_path, "/tests_foo"))
    assert [c[0] for c in env.provider.calls] == ["put"]

    # Explicit renew_main() followed by harmless verifier dir prep must NOT renew a second time on /tests upload.
    info = asyncio.run(env.renew_main())
    assert info["carried_paths"] == ["/workspace"]
    asyncio.run(env.exec("mkdir -p /logs/verifier", user="root"))
    asyncio.run(env.exec("rm -f /logs/verifier/reward.txt", user="root"))
    asyncio.run(env.upload_dir(tmp_path, "/tests"))
    assert [c for c in env.provider.calls if c[0] == "renew"] == [("renew", ["/workspace"])]

    record = json.loads((tmp_path / "trial" / harbor_docker.GRADING_RECORD).read_text())
    assert len(record) == 1
    assert record[0]["carried_paths"] == ["/workspace"]
    assert record[0]["archive_sha256"] == "a" * 64
    assert record[0]["members"] == 3
