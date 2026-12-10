"""Host-side Docker Engine path stat helpers (`HEAD /containers/{id}/archive`)."""

from __future__ import annotations

import base64
import http.client
import json
import os
import posixpath
import shlex
import socket
import urllib.parse
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any, Optional

from ..clean_room import NEVER_CARRIED
from ..docker_provider import DockerProvider
from ..errors import SandboxOpenError

GO_MODE_DIR = 1 << 31
GO_MODE_SYMLINK = 1 << 27
GO_MODE_DEVICE = 1 << 26
GO_MODE_NAMED_PIPE = 1 << 25
GO_MODE_SOCKET = 1 << 24
GO_MODE_CHAR_DEVICE = 1 << 20
GO_MODE_IRREGULAR = 1 << 19
GO_MODE_TYPE_MASK = (
    GO_MODE_DIR | GO_MODE_SYMLINK | GO_MODE_DEVICE | GO_MODE_NAMED_PIPE
    | GO_MODE_SOCKET | GO_MODE_CHAR_DEVICE | GO_MODE_IRREGULAR
)

DOCKER_SOCKET_PATH = "/var/run/docker.sock"


@dataclass(frozen=True)
class ContainerPathStat:
    """Metadata for a single path inside a Docker container."""

    exists: bool
    mode: int = 0
    size: int = 0
    link_target: str = ""

    @property
    def is_dir(self) -> bool:
        return self.exists and (self.mode & GO_MODE_TYPE_MASK) == GO_MODE_DIR and not self.link_target

    @property
    def is_reg(self) -> bool:
        return self.exists and (self.mode & GO_MODE_TYPE_MASK) == 0 and not self.link_target

    @property
    def is_symlink(self) -> bool:
        return self.exists and (bool(self.mode & GO_MODE_SYMLINK) or bool(self.link_target))


class UnixSocketHTTPConnection(http.client.HTTPConnection):
    """Minimal stdlib HTTP/1.1 client over `/var/run/docker.sock`."""

    def __init__(self, socket_path: str = DOCKER_SOCKET_PATH, timeout: float = 30.0):
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        sock.connect(self._socket_path)
        self.sock = sock


def parse_path_stat_header(raw_header: str | None) -> ContainerPathStat:
    if not raw_header:
        return ContainerPathStat(exists=False)
    data = json.loads(base64.b64decode(raw_header).decode("utf-8"))
    return ContainerPathStat(
        exists=True,
        mode=int(data.get("mode") or 0),
        size=int(data.get("size") or 0),
        link_target=str(data.get("linkTarget") or ""),
    )


def _stat_via_remote_host(remote_host: Any, url_path: str, remote_path: str, timeout: float) -> ContainerPathStat:
    cmd = f"curl -sI --unix-socket {DOCKER_SOCKET_PATH} {shlex.quote('http://localhost' + url_path)}"
    res = remote_host.run_command(cmd, timeout=timeout)
    if res.exit_code != 0:
        raise SandboxOpenError(f"remote docker stat {remote_path} failed: {res.output[-500:]}")
    status_code = 0
    stat_hdr: Optional[str] = None
    for idx, line in enumerate((res.output or "").splitlines()):
        if idx == 0 and line.startswith("HTTP/"):
            parts = line.split()
            if len(parts) >= 2 and parts[1].isdigit():
                status_code = int(parts[1])
        elif line.lower().startswith("x-docker-container-path-stat:"):
            stat_hdr = line.split(":", 1)[1].strip()
    if status_code == 404:
        return ContainerPathStat(exists=False)
    if status_code != 200:
        raise SandboxOpenError(f"remote docker stat {remote_path} returned HTTP {status_code}")
    return parse_path_stat_header(stat_hdr)


def _make_docker_http_conn(timeout: float) -> http.client.HTTPConnection:
    """Create an HTTPConnection honoring `DOCKER_HOST` (`unix://` or `tcp://`/`http://`), else `/var/run/docker.sock`."""
    raw_host = os.environ.get("DOCKER_HOST", "").strip()
    if not raw_host:
        return UnixSocketHTTPConnection(DOCKER_SOCKET_PATH, timeout=timeout)
    if raw_host.startswith("unix://"):
        return UnixSocketHTTPConnection(raw_host[len("unix://") :] or DOCKER_SOCKET_PATH, timeout=timeout)
    parsed = urllib.parse.urlparse(raw_host)
    if parsed.scheme in ("tcp", "http") and parsed.hostname:
        return http.client.HTTPConnection(parsed.hostname, parsed.port or 2375, timeout=timeout)
    return UnixSocketHTTPConnection(DOCKER_SOCKET_PATH, timeout=timeout)


def stat_container_path(
    provider: DockerProvider, container_id: str, remote_path: str, *, timeout: float = 30.0
) -> ContainerPathStat:
    """Query `HEAD /containers/{id}/archive?path=...` via Docker Engine API."""
    encoded = urllib.parse.quote(remote_path, safe="/")
    url_path = f"/containers/{urllib.parse.quote(container_id, safe='')}/archive?path={encoded}"

    remote_host = getattr(provider, "_host", None)
    if remote_host is not None:
        return _stat_via_remote_host(remote_host, url_path, remote_path, timeout)

    conn = _make_docker_http_conn(timeout)
    try:
        conn.request("HEAD", url_path)
        resp = conn.getresponse()
        resp.read()
        if resp.status == 404:
            return ContainerPathStat(exists=False)
        if resp.status != 200:
            raise SandboxOpenError(f"docker stat {container_id}:{remote_path} returned HTTP {resp.status}")
        return parse_path_stat_header(resp.getheader("X-Docker-Container-Path-Stat"))
    finally:
        conn.close()


def ancestor_directories(path: str) -> list[str]:
    """Return every ancestor directory from top-level down to immediate parent (excluding '/')."""
    parts = PurePosixPath(path).parts
    return ["/" + "/".join(parts[1 : idx + 1]) for idx in range(1, len(parts) - 1)]


def is_lockable_parent_dir(path: str) -> bool:
    """True when `path` is a non-system directory safe to lock `root:root 0555`."""
    norm = posixpath.normpath(path)
    if norm == "/":
        return False
    return not any(norm == denied or norm.startswith(denied + "/") for denied in NEVER_CARRIED)
