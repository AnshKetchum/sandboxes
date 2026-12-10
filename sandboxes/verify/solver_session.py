"""Shared sealed solver-phase session (`SealedSolverSession`).

Single source of truth for booting a hardened solver container (or Compose stack),
running solver/oracle commands as non-root `solver_user`, stopping `main`, auditing
`solver_net.jsonl`, extracting ONLY `[[verification.artifacts]]` host-side, and
tearing down ALL solver containers, volumes, and networks (Option A).

Used identically by Harbor (`harbor_env.py`), Euphoria (`split_verifier.py`), and
Greenhouse (`greenhouse/task/verify/precheck.py`).
"""

from __future__ import annotations

import shlex
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from ..docker_provider import DockerProvider
from ..errors import SandboxOpenError
from ..models import CommandResult, SandboxProviderConfig
from .audit import resolve_allowed_sidecars
from .compose import create_sealed_network
from .extractor import ArtifactExtractor
from .netmon import (
    NetworkAuditPolicy,
    NetworkMonitor,
    audit_network_events,
    get_bridge_interface_for_network,
    get_container_all_ips,
    get_container_ips,
)
from .spec import DeliverableManifest, VerificationSpec

SOLVER_CAPS_DROP: tuple[str, ...] = ("ALL",)
SOLVER_CAPS_ADD: tuple[str, ...] = ("CHOWN", "DAC_OVERRIDE", "FOWNER", "SETUID", "SETGID")
SOLVER_SECURITY_OPT: tuple[str, ...] = ("no-new-privileges:true",)
COMPOSE_FILENAME = "docker-compose.yaml"


@dataclass(frozen=True)
class SolverExtractionResult:
    """Typed output of stopping, auditing, and extracting from a solver session."""

    manifest: DeliverableManifest
    solver_image: str
    solver_net_violations: tuple[str, ...]


class SealedSolverSession:
    """Manages one sealed solver-phase container/Compose stack through Option A teardown."""

    def __init__(
        self,
        *,
        env_dir: Path,
        workdir: str,
        spec: VerificationSpec,
        trial_id: str,
        netmon_jsonl: Path,
        docker_image: Optional[str] = None,
        name_prefix: Optional[str] = None,
        labels: Optional[dict[str, str]] = None,
        cpus: Optional[float] = None,
        memory_mb: Optional[int] = None,
        build_timeout_sec: float = 1800.0,
    ):
        self.env_dir = Path(env_dir)
        self.workdir = workdir
        self.spec = spec
        self.trial_id = trial_id
        self.netmon_jsonl = Path(netmon_jsonl)
        self.docker_image = docker_image
        self.name_prefix = name_prefix or trial_id
        self.labels = dict(labels or {})
        self.cpus = cpus
        self.memory_mb = memory_mb
        self.build_timeout_sec = build_timeout_sec

        self.provider: Optional[DockerProvider] = None
        self.solver_image: str = ""
        self._sealed_net: Optional[str] = None
        self._netmon: Optional[NetworkMonitor] = None
        self._extracted: Optional[SolverExtractionResult] = None

    @property
    def uses_compose(self) -> bool:
        return (self.env_dir / COMPOSE_FILENAME).is_file()

    def start(self) -> None:
        provider = DockerProvider(SandboxProviderConfig(name="docker", cpu=self.cpus, memory_mb=self.memory_mb))
        self.provider = provider
        try:
            run_hex = uuid.uuid4().hex[:10]
            self.solver_image = self.docker_image or provider._build_context(self.env_dir, None, self.build_timeout_sec)

            if self.uses_compose:
                provider.open_from_compose(
                    self.env_dir, workdir=self.workdir, network="none", name_prefix=self.name_prefix,
                    labels=self.labels, cap_drop=SOLVER_CAPS_DROP, cap_add=SOLVER_CAPS_ADD,
                    security_opt=SOLVER_SECURITY_OPT, sanitize_services=True,
                )
                main_nets = get_container_ips(provider, provider.raw_env)
                bridges = [b for net in main_nets if (b := get_bridge_interface_for_network(provider, net)) is not None]
            else:
                net_name = f"gh-solv-{run_hex}"
                bridge = create_sealed_network(provider, net_name, f"gh-a{run_hex[:8]}", self.trial_id)
                self._sealed_net = net_name
                provider.open(
                    self.solver_image, workdir=self.workdir, network=net_name, name_prefix=self.name_prefix,
                    labels=self.labels, cap_drop=SOLVER_CAPS_DROP, cap_add=SOLVER_CAPS_ADD, security_opt=SOLVER_SECURITY_OPT,
                )
                bridges = [bridge]

            prep_cmd = (
                f"mkdir -p /logs/agent /logs/artifacts && rm -rf /logs/verifier /tests && "
                f"chown -R {shlex.quote(self.spec.solver_user)} /logs/agent /logs/artifacts 2>/dev/null || "
                f"chmod 0777 /logs/agent /logs/artifacts"
            )
            provider.run_command(prep_cmd, user="root", cwd="/", shell="sh -c", timeout=30)

            if bridges:
                self._netmon = NetworkMonitor(bridges, self.netmon_jsonl)
                self._netmon.start()
        except Exception:
            self.close()
            raise

    def exec_as_solver(
        self, command: str, *, cwd: Optional[str] = None, timeout: float = 300.0, user: Optional[str] = None
    ) -> CommandResult:
        if self.provider is None:
            raise SandboxOpenError("SealedSolverSession is not started")
        return self.provider.run_command(
            command, timeout=timeout, cwd=cwd or self.workdir, user=user or self.spec.solver_user
        )

    def put_file(self, src: Path, dst: str, *, mode: str = "file", permissions: Optional[str] = None) -> None:
        if self.provider is None:
            raise SandboxOpenError("SealedSolverSession is not started")
        self.provider.put_file(src, dst, mode=mode, permissions=permissions)

    def get_file(self, src: str, dst: Path) -> None:
        if self.provider is None:
            raise SandboxOpenError("SealedSolverSession is not started")
        self.provider.get_file(src, dst)

    def stop_and_extract(self, dest_dir: Path) -> SolverExtractionResult:
        """Stop `main`, audit solver traffic, extract fixed files, and destroy solver stack (Option A)."""
        if self._extracted is not None:
            return self._extracted
        provider, self.provider = self.provider, None
        netmon, self._netmon = self._netmon, None
        sealed_net, self._sealed_net = self._sealed_net, None
        if provider is None:
            if netmon is not None:
                netmon.stop()
            raise SandboxOpenError("SealedSolverSession is not open")

        solver_cid = provider.raw_env
        solver_ips = frozenset(get_container_all_ips(provider, solver_cid))
        allowed_names = resolve_allowed_sidecars(self.spec)
        allowed_sidecar_ips: set[str] = set()
        if provider._compose and allowed_names:
            ps = provider._docker(*provider._compose, "ps", "-q", timeout=20)
            for cid in ps.stdout.split():
                cid = cid.strip()
                if not cid or cid.startswith(solver_cid[:12]) or solver_cid.startswith(cid[:12]):
                    continue
                svc_res = provider._docker(
                    "inspect", "-f", '{{index .Config.Labels "com.docker.compose.service"}}', cid, timeout=20
                )
                svc_name = svc_res.stdout.strip() if svc_res.returncode == 0 else ""
                if svc_name in allowed_names:
                    allowed_sidecar_ips.update(get_container_all_ips(provider, cid))

        extractor = ArtifactExtractor()
        violations: tuple[str, ...] = ()
        try:
            extractor.ensure_stopped(provider, solver_cid)
            if netmon is not None:
                events = netmon.stop()
                audit = audit_network_events(
                    events,
                    NetworkAuditPolicy(
                        phase="solver",
                        solver_ips=solver_ips,
                        allowed_sidecar_ips=frozenset(allowed_sidecar_ips),
                    ),
                )
                violations = audit.violations
            manifest = extractor.extract(provider, solver_cid, self.spec, self.trial_id, Path(dest_dir))
            self._extracted = SolverExtractionResult(
                manifest=manifest, solver_image=self.solver_image, solver_net_violations=violations
            )
            return self._extracted
        finally:
            try:
                provider.close()
            finally:
                if sealed_net:
                    provider._docker("network", "rm", sealed_net, timeout=30)

    def close(self) -> None:
        """Tear down without extraction (safe to call even after `stop_and_extract`)."""
        provider, self.provider = self.provider, None
        netmon, self._netmon = self._netmon, None
        sealed_net, self._sealed_net = self._sealed_net, None
        if netmon is not None:
            try:
                netmon.stop()
            except Exception:
                pass
        if provider is not None:
            try:
                provider.close()
            except Exception:
                pass
            if sealed_net:
                try:
                    provider._docker("network", "rm", sealed_net, timeout=30)
                except Exception:
                    pass

    def __enter__(self) -> "SealedSolverSession":
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
