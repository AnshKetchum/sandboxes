"""Compose rewriting, sealed Docker network creation, and Supervisor bootstrap helpers."""

from __future__ import annotations

import json
import os
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from ..docker_provider import DockerProvider
from ..errors import ImageBuildError, SandboxOpenError
from .netmon import get_bridge_interface_for_network
from .spec import DEFAULT_VERIFIER_IMAGE, DEFAULT_WORKER_GID, DEFAULT_WORKER_UID, sha256_bytes
from .supervisor.protocol import (
    SUPERVISOR_AUDIT_PATH,
    SUPERVISOR_KEY_PATH,
    SUPERVISOR_MANIFEST_PATH,
    SUPERVISOR_REMOTE_DIR,
)

VERIFY_PKG_DIR = Path(__file__).resolve().parent
SUPERVISOR_SRC_DIR = VERIFY_PKG_DIR / "supervisor"
SANDBOXES_REPO_ROOT = VERIFY_PKG_DIR.parent.parent
VERIFIER_BASE_DOCKERFILE = VERIFY_PKG_DIR / "Dockerfile.verifier_base"

SUPERVISOR_CAPS: tuple[str, ...] = ("SETUID", "SETGID", "KILL", "CHOWN", "DAC_OVERRIDE", "FOWNER")
HASHED_SUFFIXES: frozenset[str] = frozenset({".py", ".mjs"})
VERIFIER_BASE_HASH_LABEL = "gh.verifier_base.sha256"
VERIFIER_BASE_INPUTS: tuple[str, ...] = (
    "sandboxes/verify/Dockerfile.verifier_base",
    "sandboxes/clean_room.py",
    "sandboxes/verify/supervisor/__init__.py",
    "sandboxes/verify/supervisor/protocol.py",
    "sandboxes/verify/spec.py",
    "sandboxes/verify/values.py",
    "sandboxes/verify/rpc.py",
    "sandboxes/verify/signing.py",
    "sandboxes/verify/client.py",
)
DANGEROUS_SIDECAR_KEYS: tuple[str, ...] = (
    "container_name",
    "ports",
    "network_mode",
    "privileged",
    "cap_add",
    "devices",
    "pid",
    "ipc",
    "uts",
    "userns_mode",
    "extra_hosts",
)


@dataclass(frozen=True)
class SupervisorFile:
    rel_posix: str
    host_path: Path


@dataclass(frozen=True)
class SidecarComposePlan:
    compose_doc: dict[str, Any]
    sidecar_names: tuple[str, ...]


def supervisor_inject_files(src_dir: Path = SUPERVISOR_SRC_DIR) -> list[SupervisorFile]:
    """Return every stdlib Supervisor & worker source file under `supervisor/` in sorted order."""
    files: list[SupervisorFile] = []
    for path in sorted(src_dir.rglob("*")):
        if "__pycache__" in path.parts or path.is_symlink() or not path.is_file():
            continue
        if path.suffix not in HASHED_SUFFIXES:
            continue
        files.append(SupervisorFile(rel_posix=path.relative_to(src_dir).as_posix(), host_path=path))
    return sorted(files, key=lambda item: item.rel_posix)


def compute_local_supervisor_sha256(src_dir: Path = SUPERVISOR_SRC_DIR) -> str:
    """Compute canonical SHA-256 of injected Supervisor + worker files (matches `integrity.py`)."""
    entries = [(item.rel_posix, sha256_bytes(item.host_path.read_bytes())) for item in supervisor_inject_files(src_dir)]
    return sha256_bytes(json.dumps(entries, separators=(",", ":")).encode("utf-8"))


def compute_verifier_base_sha256(repo_root: Path = SANDBOXES_REPO_ROOT) -> str:
    """Content hash of `Dockerfile.verifier_base` + every baked `sandboxes/verify` client module."""
    entries: list[tuple[str, str]] = []
    for rel in VERIFIER_BASE_INPUTS:
        path = repo_root / rel
        if path.is_file():
            entries.append((rel, sha256_bytes(path.read_bytes())))
    return sha256_bytes(json.dumps(entries, separators=(",", ":")).encode("utf-8"))


def _is_safe_sidecar_volume(entry: Any) -> bool:
    """Allow named volumes and relative `./` binds inside task `environment/`; block host paths and `..`."""
    if isinstance(entry, str):
        src = entry.split(":", 1)[0].strip()
    elif isinstance(entry, dict):
        if str(entry.get("type") or "").lower() == "tmpfs":
            return True
        src = str(entry.get("source") or "").strip()
    else:
        return False
    if not src:
        return True
    if src.startswith("/") or src.startswith("~") or ".." in Path(src).parts:
        return False
    return True


def ensure_verifier_base_image(
    provider: DockerProvider, tag: str = DEFAULT_VERIFIER_IMAGE, *, force_rebuild: bool = False
) -> str:
    """Ensure the shared `gh-verifier-base` image exists and matches current client/Dockerfile sources."""
    expected_sha = compute_verifier_base_sha256()
    if not force_rebuild and provider._image_exists(tag):
        if tag != DEFAULT_VERIFIER_IMAGE:
            return tag
        insp = provider._docker(
            "image", "inspect", "-f", f'{{{{index .Config.Labels "{VERIFIER_BASE_HASH_LABEL}"}}}}', tag, timeout=20
        )
        if insp.returncode == 0 and insp.stdout.strip() == expected_sha:
            return tag
    args = [
        "build", "-t", tag,
        "--label", f"{VERIFIER_BASE_HASH_LABEL}={expected_sha}",
        "-f", provider._host_path(VERIFIER_BASE_DOCKERFILE),
    ]
    net = (provider.config.extra or {}).get("build_network")
    if net:
        args += ["--network", str(net)]
    args.append(provider._host_path(SANDBOXES_REPO_ROOT))
    res = provider._docker(*args, timeout=900.0)
    if res.returncode != 0:
        raise ImageBuildError(f"failed building {tag}: {(res.stderr or res.stdout)[-1000:]}")
    return tag


def create_sealed_network(
    provider: DockerProvider, network_name: str, bridge_name: str, trial_id: str
) -> str:
    """Create a Docker `--internal` bridge network with a deterministic host bridge name."""
    res = provider._docker(
        "network", "create", "--driver", "bridge", "--internal",
        "-o", f"com.docker.network.bridge.name={bridge_name}",
        "--label", "sandboxes.managed=true",
        "--label", f"gh.trial_id={trial_id}",
        network_name,
        timeout=30,
    )
    if res.returncode != 0:
        raise SandboxOpenError(f"failed creating sealed network {network_name}: {res.stderr[-500:]}")
    return get_bridge_interface_for_network(provider, network_name) or bridge_name


def find_solver_python(provider: DockerProvider, container_id: str, solver_image: str) -> str:
    cmd = (
        "for py in /opt/venv/bin/python3 /usr/local/bin/python3 /usr/bin/python3 python3; do "
        "  if command -v \"$py\" >/dev/null 2>&1 || [ -x \"$py\" ]; then echo \"$py\"; exit 0; fi; "
        "done; exit 1"
    )
    res = provider._docker("exec", "--user", "0:0", container_id, "sh", "-c", cmd, timeout=20)
    if res.returncode != 0 or not res.stdout.strip():
        raise SandboxOpenError(f"solver image {solver_image!r} has no python3 for Supervisor")
    return res.stdout.strip().splitlines()[0].strip()


def bootstrap_supervisor(
    *,
    provider: DockerProvider,
    container_id: str,
    solver_image: str,
    trial_id: str,
    hmac_key: bytes,
    supervisor_port: int,
    manifest_file: Path,
) -> None:
    """Copy stdlib Supervisor, manifest, and ephemeral HMAC key into `solver` and wait until ready."""
    if not manifest_file.is_file():
        raise SandboxOpenError(f"missing staged deliverable_manifest.json at {manifest_file}")

    prep = provider._docker(
        "exec", "--user", "0:0", container_id, "sh", "-c",
        f"mkdir -p {SUPERVISOR_REMOTE_DIR}/workers /run/gh_supervisor && "
        f"chown 0:0 {SUPERVISOR_REMOTE_DIR} {SUPERVISOR_REMOTE_DIR}/workers /run/gh_supervisor && "
        f"chmod 0500 {SUPERVISOR_REMOTE_DIR} {SUPERVISOR_REMOTE_DIR}/workers && chmod 0700 /run/gh_supervisor",
        timeout=30,
    )
    if prep.returncode != 0:
        raise SandboxOpenError(f"supervisor prep failed: {prep.stderr[-500:]}")

    for item in supervisor_inject_files():
        cp = provider._docker(
            "cp", provider._host_path(item.host_path), f"{container_id}:{SUPERVISOR_REMOTE_DIR}/{item.rel_posix}", timeout=60
        )
        if cp.returncode != 0:
            raise SandboxOpenError(f"failed copying {item.rel_posix} into solver: {cp.stderr[-500:]}")

    cp_m = provider._docker("cp", provider._host_path(manifest_file), f"{container_id}:{SUPERVISOR_MANIFEST_PATH}", timeout=60)
    if cp_m.returncode != 0:
        raise SandboxOpenError(f"failed copying manifest into solver: {cp_m.stderr[-500:]}")

    with tempfile.TemporaryDirectory(prefix="gh-key-") as tmp:
        key_local = Path(tmp) / "hmac.key"
        key_local.write_text(hmac_key.hex(), encoding="utf-8")
        os.chmod(key_local, 0o600)
        cp_k = provider._docker("cp", provider._host_path(key_local), f"{container_id}:{SUPERVISOR_KEY_PATH}", timeout=30)
        if cp_k.returncode != 0:
            raise SandboxOpenError(f"failed injecting HMAC key: {cp_k.stderr[-500:]}")

    lk = provider._docker(
        "exec", "--user", "0:0", container_id, "sh", "-c",
        f"chown -R 0:0 {SUPERVISOR_REMOTE_DIR} /run/gh_supervisor && "
        f"chmod 0400 {SUPERVISOR_KEY_PATH} {SUPERVISOR_MANIFEST_PATH} && "
        f"find {SUPERVISOR_REMOTE_DIR} -type f -exec chmod 0400 {{}} + && "
        f"find {SUPERVISOR_REMOTE_DIR} -type d -exec chmod 0500 {{}} +",
        timeout=30,
    )
    if lk.returncode != 0:
        raise SandboxOpenError(f"failed locking supervisor dir: {lk.stderr[-500:]}")

    launch = provider._docker(
        "exec", "-d", "--user", "0:0", container_id,
        find_solver_python(provider, container_id, solver_image), "-I", f"{SUPERVISOR_REMOTE_DIR}/server.py",
        "--bind", "0.0.0.0", "--port", str(supervisor_port),
        "--trial-id", trial_id, "--key-file", SUPERVISOR_KEY_PATH,
        "--manifest", SUPERVISOR_MANIFEST_PATH, "--audit-log", SUPERVISOR_AUDIT_PATH,
        "--worker-uid", str(DEFAULT_WORKER_UID), "--worker-gid", str(DEFAULT_WORKER_GID),
        timeout=30,
    )
    if launch.returncode != 0:
        raise SandboxOpenError(f"failed starting Supervisor: {launch.stderr[-500:]}")

    deadline = time.monotonic() + 20.0
    while time.monotonic() < deadline:
        chk = provider._docker(
            "exec", "--user", "0:0", container_id, "sh", "-c",
            f"test -f {SUPERVISOR_AUDIT_PATH} && grep -q '\"started\"' {SUPERVISOR_AUDIT_PATH} && test ! -e {SUPERVISOR_KEY_PATH}",
            timeout=10,
        )
        if chk.returncode == 0:
            return
        time.sleep(0.15)
    diag = provider._docker("exec", "--user", "0:0", container_id, "sh", "-c", f"cat {SUPERVISOR_AUDIT_PATH} 2>&1 || true", timeout=10)
    raise SandboxOpenError(f"Supervisor did not become ready within 20s: {diag.stdout[-500:]}")


def sanitize_task_compose_doc(doc: dict[str, Any], *, seal_networks: bool = True) -> dict[str, Any]:
    """Strip host-escape keys (`ports`, `privileged`, `network_mode`, `cap_add`, host bind mounts) from all services."""
    out = dict(doc or {})
    raw_services = out.get("services")
    if isinstance(raw_services, dict):
        cleaned_services: dict[str, Any] = {}
        for sname, raw_cfg in raw_services.items():
            if not isinstance(raw_cfg, dict):
                cleaned_services[sname] = raw_cfg
                continue
            scfg = dict(raw_cfg)
            for bad_key in DANGEROUS_SIDECAR_KEYS:
                scfg.pop(bad_key, None)
            if isinstance(scfg.get("volumes"), list):
                safe_vols = [v for v in scfg["volumes"] if _is_safe_sidecar_volume(v)]
                if safe_vols:
                    scfg["volumes"] = safe_vols
                else:
                    scfg.pop("volumes", None)
            cleaned_services[sname] = scfg
        out["services"] = cleaned_services
    if seal_networks and isinstance(out.get("networks"), dict):
        sealed_nets: dict[str, Any] = {}
        for net_name, net_cfg in out["networks"].items():
            cfg = dict(net_cfg) if isinstance(net_cfg, dict) else {}
            cfg["internal"] = True
            sealed_nets[net_name] = cfg
        out["networks"] = sealed_nets
    return out


def build_sidecars_compose(
    task_compose_path: Path, service_net_name: str, labels: dict[str, str]
) -> SidecarComposePlan:
    """Strip `main` from a task Compose file and attach all sidecars to sealed `service_net_name`."""
    doc = yaml.safe_load(task_compose_path.read_text(encoding="utf-8")) or {}
    services = dict(doc.get("services") or {})
    services.pop("main", None)
    sidecar_names = tuple(sorted(services.keys()))
    if not sidecar_names:
        return SidecarComposePlan(compose_doc={}, sidecar_names=())

    for sname, raw_cfg in services.items():
        if not isinstance(raw_cfg, dict):
            continue
        scfg = dict(raw_cfg)
        for bad_key in DANGEROUS_SIDECAR_KEYS:
            scfg.pop(bad_key, None)
        if isinstance(scfg.get("volumes"), list):
            safe_vols = [v for v in scfg["volumes"] if _is_safe_sidecar_volume(v)]
            if safe_vols:
                scfg["volumes"] = safe_vols
            else:
                scfg.pop("volumes", None)
        deps = scfg.get("depends_on")
        if isinstance(deps, list):
            filtered = [d for d in deps if d != "main"]
            if filtered:
                scfg["depends_on"] = filtered
            else:
                scfg.pop("depends_on", None)
        elif isinstance(deps, dict):
            filtered_map = {k: v for k, v in deps.items() if k != "main"}
            if filtered_map:
                scfg["depends_on"] = filtered_map
            else:
                scfg.pop("depends_on", None)
        svc_labels = scfg.get("labels")
        if isinstance(svc_labels, dict):
            scfg["labels"] = {**svc_labels, **labels}
        elif isinstance(svc_labels, list):
            scfg["labels"] = [*svc_labels, *(f"{k}={v}" for k, v in labels.items())]
        else:
            scfg["labels"] = dict(labels)
        services[sname] = scfg

    raw_networks = doc.get("networks") if isinstance(doc.get("networks"), dict) else {}
    networks: dict[str, Any] = {}
    for net_name, net_cfg in raw_networks.items():
        if net_name == "default":
            continue
        cfg = dict(net_cfg) if isinstance(net_cfg, dict) else {}
        cfg["internal"] = True
        networks[net_name] = cfg
    networks["default"] = {"external": True, "name": service_net_name}

    out_doc: dict[str, Any] = {"services": services, "networks": networks}
    for key in ("volumes", "configs", "secrets"):
        if doc.get(key):
            out_doc[key] = doc[key]
    return SidecarComposePlan(compose_doc=out_doc, sidecar_names=sidecar_names)
