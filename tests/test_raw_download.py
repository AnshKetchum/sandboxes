"""A directory download extracts only inside its destination: the tar comes from the sandbox, so its members can try
to write anywhere on the host (`..`, absolute paths, a symlink followed by a member written through it)."""

import asyncio
import io
import tarfile

from sandboxes.raw import ExecResult, RawSandbox, SandboxSpec


class TarSandbox(RawSandbox):
    """Every remote path is a directory whose tar is the given bytes."""

    provider = "tar-test"
    hard_lifetime = False

    def __init__(self, tar_bytes: bytes):
        super().__init__(SandboxSpec(image="none"))
        self.tar_bytes = tar_bytes

    @classmethod
    async def list_live(cls):
        return []

    @classmethod
    async def kill(cls, sandbox_id):
        pass

    async def _create(self):
        pass

    async def _exec(self, command, cwd, env, timeout):
        return ExecResult(0, "DIR\n" if command.startswith("test -d") else "")

    async def _upload(self, data, remote_path):
        pass

    async def _download(self, remote_path):
        return self.tar_bytes

    async def _delete(self):
        pass


def make_tar(members: list) -> bytes:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for name, kind, value in members:
            info = tarfile.TarInfo(name)
            if kind == "file":
                info.size = len(value)
                tar.addfile(info, io.BytesIO(value))
            else:
                info.type, info.linkname = tarfile.SYMTYPE, value
                tar.addfile(info)
    return buf.getvalue()


def test_members_outside_the_destination_are_skipped_and_the_rest_extracted(tmp_path):
    outside = tmp_path / "host"
    outside.mkdir()
    data = make_tar([
        ("./kept.txt", "file", b"kept"),
        ("../escape.txt", "file", b"x"),
        (str(outside / "absolute.txt"), "file", b"x"),
        ("./link", "link", str(outside)),
        ("./link/through.txt", "file", b"x"),
        ("./rel", "link", "../host"),
        ("./rel/through.txt", "file", b"x"),
    ])
    dst = tmp_path / "dst"
    asyncio.run(TarSandbox(data).get_file("/logs/agent", dst))
    assert (dst / "kept.txt").read_bytes() == b"kept"
    assert not (tmp_path / "escape.txt").exists()
    assert list(outside.iterdir()) == []
    assert not (dst / "link").is_symlink() and not (dst / "rel").is_symlink()    # what was below them stays in dst
