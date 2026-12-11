"""Unified Split-Container Verification Stack (`VerificationStack`).

Orchestrates the entire verification phase identically for ALL pipelines:
- Sealed internal `verify_net` (+ `service_net` and fresh Option A sidecars if Compose).
- Fresh `solver` container with read-only extracted deliverables + host-injected Supervisor.
- Clean `verifier` container (0 listening ports) with `/tests` and HMAC/SHA env vars.
- Host-side `netmon`, initial & final attestation, fail-closed `IntegrityReport`, and teardown.
"""

from __future__ import annotations

import datetime
import json
import os
import re
import secrets
import shutil
import subprocess
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

import yaml

from ..docker_provider import DockerProvider
from ..errors import SandboxOpenError
from ..models import CommandResult, SandboxProviderConfig
from .audit import (
    audit_supervisor_log,
    audit_verify_network,
    read_client_violations,
    read_reward_file,
    write_integrity_report,
)
from .compose import (
    SUPERVISOR_CAPS,
    bootstrap_supervisor,
    build_sidecars_compose,
    compute_local_supervisor_sha256,
    create_sealed_network,
    ensure_verifier_base_image,
)
from .extractor import ArtifactExtractor
from .netmon import NetworkMonitor
from .spec import DEFAULT_VERIFIER_IMAGE, DeliverableManifest, IntegrityReport, VerificationSpec
from .supervisor.protocol import VERIFIER_MANIFEST_PATH

_ATTEST_CMD = "python3 -c 'from sandboxes.verify import VerifierClient; VerifierClient.from_env().attest()'"


@dataclass(frozen=True)
class VerificationStackConfig:
    """Strongly typed configuration for one split-container verification run."""

    trial_id: str
    task_dir: Path
    solver_image: str
    spec: VerificationSpec
    manifest: DeliverableManifest
    staged_artifacts_dir: Path
    verifier_output_dir: Path
    solver_net_violations: tuple[str, ...] | list[str]
    labels: dict[str, str]
    cpus: Optional[float] = None
    memory_mb: Optional[int] = None


@dataclass(frozen=True)
class VerificationRunResult:
    """Typed outcome of `VerificationStack.run_tests(...)`."""

    exit_code: Optional[int]
    timed_out: bool
    output: str
    reward: Optional[float]
    report: IntegrityReport


class VerificationStack:
    """Manages isolated verification containers (`solver` + `verifier` + fresh `sidecars`)."""

    def __init__(self, config: VerificationStackConfig, provider: Optional[DockerProvider] = None):
        self.config = config
        self.provider = provider or DockerProvider(
            SandboxProviderConfig(name="docker", cpu=config.cpus, memory_mb=config.memory_mb)
        )
        self.extractor = ArtifactExtractor()
        self.run_hex = uuid.uuid4().hex[:10]
        self.verify_net_name = f"gh-vnet-{self.run_hex}"
        self.verify_bridge = f"gh-v{self.run_hex[:8]}"
        self.service_net_name = f"gh-snet-{self.run_hex}"
        self.service_bridge = f"gh-s{self.run_hex[:8]}"
        self.has_service_net = False

        self.solver_container: Optional[str] = None
        self.verifier_container: Optional[str] = None
        self.sidecar_compose_cmd: Optional[list[str]] = None
        self.sidecar_compose_dir: Optional[str] = None
        self.sidecar_names: tuple[str, ...] = ()

        self.hmac_key: bytes = secrets.token_bytes(32)
        self.expected_server_sha256: str = compute_local_supervisor_sha256()
        self.netmon: Optional[NetworkMonitor] = None
        self.started = False
        self.finalized = False
        self.integrity_report: Optional[IntegrityReport] = None
        self._archived_snapshot_dir: Optional[Path] = None

    def _resolve_verifier_image(self) -> str:
        for rel in ("verifier/Dockerfile", "tests/Dockerfile"):
            custom_df = self.config.task_dir / rel
            if custom_df.is_file():
                return self.provider._build_context(custom_df.parent, str(custom_df), 900.0)
        img = self.config.spec.verifier_image or DEFAULT_VERIFIER_IMAGE
        return ensure_verifier_base_image(self.provider, DEFAULT_VERIFIER_IMAGE) if img == DEFAULT_VERIFIER_IMAGE else img

    def _start_sidecars(self, bridges: list[str]) -> None:
        task_compose = self.config.task_dir / "environment" / "docker-compose.yaml"
        if not task_compose.is_file():
            return
        plan = build_sidecars_compose(task_compose, self.service_net_name, self.config.labels)
        if not plan.sidecar_names:
            return
        bridges.append(create_sealed_network(self.provider, self.service_net_name, self.service_bridge, self.config.trial_id))
        self.has_service_net = True
        self.sidecar_names = plan.sidecar_names
        compose_dir = tempfile.mkdtemp(prefix=f"gh-vsidecars-{self.run_hex}-")
        compose_file = Path(compose_dir) / "sidecars.yaml"
        compose_file.write_text(yaml.safe_dump(plan.compose_doc, sort_keys=False), encoding="utf-8")
        env_dir = self.provider._host_path(self.config.task_dir / "environment")
        self.sidecar_compose_cmd = [
            "compose", "-p", f"gh-vs-{self.run_hex}", "--project-directory", env_dir,
            "-f", self.provider._host_path(compose_file),
        ]
        self.sidecar_compose_dir = compose_dir
        up = self.provider._docker(*self.sidecar_compose_cmd, "up", "-d", "--wait", "--wait-timeout", "300", timeout=360)
        if up.returncode != 0:
            logs = self.provider._docker(*self.sidecar_compose_cmd, "logs", "--no-color", "--tail", "40", timeout=60)
            raise SandboxOpenError(f"verification sidecars failed: {up.stderr[-1500:]}\n{logs.stdout[-2000:]}")

    def _start_solver_container(self) -> str:
        solver_name = f"gh-vsolver-{self.run_hex}"
        # Track name BEFORE `docker run` so a timeout or mid-start error still reaps the container.
        self.solver_container = solver_name
        merged_labels = {"sandboxes.managed": "true", "gh.trial_id": self.config.trial_id, **self.config.labels}
        args = [
            "run", "-d", "--name", solver_name, "--network", self.verify_net_name, "--network-alias", "solver",
            "--user", "0:0", "--cap-drop=ALL", "--security-opt=no-new-privileges:true", "--pids-limit", "512",
            *(f"--cap-add={cap}" for cap in SUPERVISOR_CAPS),
        ]
        for k, v in merged_labels.items():
            args += ["--label", f"{k}={v}"]
        if self.config.cpus:
            args += ["--cpus", str(self.config.cpus)]
        if self.config.memory_mb:
            args += ["--memory", f"{self.config.memory_mb}m"]
        args += [self.config.solver_image, "sleep", "infinity"]
        res = self.provider._docker(*args, timeout=90)
        if res.returncode != 0:
            raise SandboxOpenError(f"failed starting verification solver: {res.stderr[-1000:]}")

        if self.has_service_net:
            conn = self.provider._docker("network", "connect", "--alias", "solver", self.service_net_name, solver_name, timeout=30)
            if conn.returncode != 0:
                raise SandboxOpenError(f"failed connecting solver to service_net: {conn.stderr[-500:]}")
        self.extractor.inject_into_verification_solver(
            self.provider, solver_name, self.config.manifest, self.config.staged_artifacts_dir
        )
        bootstrap_supervisor(
            provider=self.provider, container_id=solver_name, solver_image=self.config.solver_image,
            trial_id=self.config.trial_id, hmac_key=self.hmac_key,
            supervisor_port=self.config.spec.supervisor_port,
            manifest_file=self.config.staged_artifacts_dir / "deliverable_manifest.json",
        )
        return solver_name

    def _start_verifier_container(self) -> str:
        verifier_name = f"gh-verifier-{self.run_hex}"
        self.verifier_container = verifier_name
        merged_labels = {"sandboxes.managed": "true", "gh.trial_id": self.config.trial_id, **self.config.labels}
        args = [
            "run", "-d", "--name", verifier_name, "--network", self.verify_net_name, "--network-alias", "verifier",
            "--cap-drop=ALL", "--security-opt=no-new-privileges:true", "--pids-limit", "512",
            "-e", f"GH_VERIFY_URL=http://solver:{self.config.spec.supervisor_port}",
            "-e", f"GH_VERIFY_TRIAL_ID={self.config.trial_id}",
            "-e", f"GH_VERIFY_HMAC_KEY={self.hmac_key.hex()}",
            "-e", f"GH_VERIFY_SERVER_SHA256={self.expected_server_sha256}",
            "-e", f"GH_VERIFY_MANIFEST_SHA256={self.config.manifest.manifest_sha256}",
            "-e", f"GH_VERIFY_MANIFEST_PATH={VERIFIER_MANIFEST_PATH}",
        ]
        for k, v in merged_labels.items():
            args += ["--label", f"{k}={v}"]
        args += [self._resolve_verifier_image(), "sleep", "infinity"]
        res = self.provider._docker(*args, timeout=90)
        if res.returncode != 0:
            raise SandboxOpenError(f"failed starting verifier container: {res.stderr[-1000:]}")

        if self.has_service_net:
            conn = self.provider._docker("network", "connect", "--alias", "verifier", self.service_net_name, verifier_name, timeout=30)
            if conn.returncode != 0:
                raise SandboxOpenError(f"failed connecting verifier to service_net: {conn.stderr[-500:]}")

        mk = self.provider._docker("exec", "--user", "0:0", verifier_name, "sh", "-c", "mkdir -p /tests /logs/verifier /opt/gh_verifier", timeout=30)
        if mk.returncode != 0:
            raise SandboxOpenError(f"failed preparing verifier dirs: {mk.stderr[-500:]}")
        tests_dir = self.config.task_dir / "tests"
        if tests_dir.is_dir():
            cp = self.provider._docker("cp", self.provider._host_path(tests_dir) + "/.", f"{verifier_name}:/tests/", timeout=120)
            if cp.returncode != 0:
                raise SandboxOpenError(f"failed copying /tests into verifier: {cp.stderr[-500:]}")
            ch = self.provider._docker(
                "exec", "--user", "0:0", verifier_name, "sh", "-c",
                "chmod -R a+rX /tests && if [ -f /tests/test.sh ]; then chmod +x /tests/test.sh; fi", timeout=30,
            )
            if ch.returncode != 0:
                raise SandboxOpenError(f"failed chmod /tests in verifier: {ch.stderr[-500:]}")
        manifest_file = self.config.staged_artifacts_dir / "deliverable_manifest.json"
        cp_m = self.provider._docker("cp", self.provider._host_path(manifest_file), f"{verifier_name}:{VERIFIER_MANIFEST_PATH}", timeout=30)
        if cp_m.returncode != 0:
            raise SandboxOpenError(f"failed copying manifest into verifier: {cp_m.stderr[-500:]}")
        return verifier_name

    def _run_attestation(self) -> CommandResult:
        return self.exec_in_verifier(_ATTEST_CMD, timeout=30.0)

    def _archive_target_dir(self) -> Optional[Path]:
        root = os.environ.get("GH_SAVE_ARTIFACTS_DIR", "").strip()
        if not root:
            return None
        task_slug = re.sub(r"[^a-zA-Z0-9._-]+", "_", self.config.task_dir.name).strip("_") or "task"
        trial_slug = re.sub(r"[^a-zA-Z0-9._-]+", "_", self.config.trial_id).strip("_") or self.run_hex
        return Path(root) / task_slug / trial_slug

    def _maybe_archive_artifacts(self) -> None:
        dst = self._archive_target_dir()
        if dst is None:
            return
        src = self.config.staged_artifacts_dir
        if not src.is_dir():
            return
        if dst.exists():
            dst = dst.parent / f"{dst.name}_{self.run_hex}"
        dst.mkdir(parents=True, exist_ok=True)
        for item in ("files", "deliverable_manifest.json"):
            sp = src / item
            dp = dst / item
            if sp.is_dir():
                shutil.copytree(sp, dp, symlinks=True, dirs_exist_ok=True)
            elif sp.is_file():
                shutil.copy2(sp, dp)
        meta = {
            "task_dir": str(self.config.task_dir),
            "task_name": self.config.task_dir.name,
            "trial_id": self.config.trial_id,
            "solver_image": self.config.solver_image,
            "manifest_sha256": self.config.manifest.manifest_sha256,
            "labels": dict(self.config.labels),
            "saved_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }
        (dst / "snapshot_meta.json").write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
        self._archived_snapshot_dir = dst

    def start(self) -> None:
        if self.started:
            return
        self.config.verifier_output_dir.mkdir(parents=True, exist_ok=True)
        self._maybe_archive_artifacts()
        bridges: list[str] = []
        try:
            bridges.append(create_sealed_network(self.provider, self.verify_net_name, self.verify_bridge, self.config.trial_id))
            self._start_sidecars(bridges)
            self._start_solver_container()
            self._start_verifier_container()
            if getattr(self.provider, "_host", None) is None:
                self.netmon = NetworkMonitor(bridges, self.config.verifier_output_dir / "verify_net.jsonl")
                self.netmon.start()
            elif os.environ.get("GH_VERIFY_REQUIRE_NETMON") == "1":
                raise SandboxOpenError(
                    "GH_VERIFY_REQUIRE_NETMON=1 cannot be satisfied on RemoteDockerProvider without remote netmon"
                )
            att = self._run_attestation()
            if att.exit_code != 0:
                raise SandboxOpenError(f"initial Supervisor attestation failed: {att.output[-1000:]}")
            self.started = True
        except Exception:
            self.close()
            raise

    def _reap_verifier_children(self) -> None:
        """Kill any timed-out verifier child processes (except PID 1) so flock/seq locks cannot deadlock attestation."""
        if not self.verifier_container:
            return
        reap_py = (
            "import os, signal; me = os.getpid()\n"
            "for e in os.listdir('/proc'):\n"
            "  if e.isdigit() and int(e) not in (1, me):\n"
            "    try: os.kill(int(e), signal.SIGKILL)\n"
            "    except OSError: pass\n"
        )
        try:
            self.provider._docker("exec", "--user", "0:0", self.verifier_container, "python3", "-c", reap_py, timeout=15)
        except Exception:
            pass

    def exec_in_verifier(
        self, command: str, *, cwd: str = "/tests", env: Optional[dict[str, str]] = None,
        timeout: float = 600.0, user: Optional[str] = None,
    ) -> CommandResult:
        if not self.verifier_container:
            raise SandboxOpenError("VerificationStack is not started")
        args = ["exec"]
        if user:
            args += ["--user", str(user)]
        for k, v in (env or {}).items():
            args += ["-e", f"{k}={v}"]
        args += ["-w", cwd, self.verifier_container, "bash", "-lc", command]
        try:
            res = self.provider._docker(*args, timeout=timeout)
        except subprocess.TimeoutExpired:
            self._reap_verifier_children()
            return CommandResult(exit_code=None, output="", timed_out=True)
        return CommandResult(exit_code=res.returncode, output=(res.stdout + res.stderr)[-20000:])

    def run_tests(self, command: str = "bash /tests/test.sh", *, timeout: float = 600.0) -> VerificationRunResult:
        """Execute `command` inside `verifier`, finalize fail-closed audit, and parse `reward.txt`."""
        cmd_res = self.exec_in_verifier(command, timeout=timeout)
        report = self.finalize_and_audit(self.config.verifier_output_dir)
        reward = read_reward_file(self.config.verifier_output_dir)
        return VerificationRunResult(
            exit_code=cmd_res.exit_code, timed_out=cmd_res.timed_out,
            output=cmd_res.output, reward=reward, report=report,
        )

    def download_verifier_logs(self, target_dir: Optional[Path] = None) -> Path:
        dst = Path(target_dir or self.config.verifier_output_dir)
        dst.mkdir(parents=True, exist_ok=True)
        if self.verifier_container:
            self.provider._fetch(f"{self.verifier_container}:/logs/verifier/.", dst)
        return dst

    def finalize_and_audit(self, output_dir: Optional[Path] = None) -> IntegrityReport:
        """Run final attestation, stop netmon, download logs, audit fail-closed, and zero reward on breach."""
        if self.finalized and self.integrity_report is not None:
            return self.integrity_report
        out_dir = Path(output_dir or self.config.verifier_output_dir)
        out_dir.mkdir(parents=True, exist_ok=True)

        final_attest_errors: list[str] = []
        if self.verifier_container:
            fin = self._run_attestation()
            if fin.exit_code != 0:
                final_attest_errors.append(f"post-test attestation failed: {fin.output[-500:]}")

        self.download_verifier_logs(out_dir)
        verify_net = audit_verify_network(
            provider=self.provider, netmon=self.netmon,
            solver_container=self.solver_container, verifier_container=self.verifier_container,
            spec=self.config.spec, sidecar_compose_cmd=self.sidecar_compose_cmd, sidecar_names=self.sidecar_names,
        )
        sup_audit = audit_supervisor_log(
            self.provider, self.solver_container,
            expected_server_sha256=self.expected_server_sha256,
            expected_manifest_sha256=self.config.manifest.manifest_sha256,
        )
        report = write_integrity_report(
            trial_id=self.config.trial_id, manifest=self.config.manifest,
            staged_artifacts_dir=self.config.staged_artifacts_dir, out_dir=out_dir,
            expected_server_sha256=self.expected_server_sha256,
            solver_net_violations=self.config.solver_net_violations,
            verify_net=verify_net,
            supervisor_errors=[*sup_audit.errors, *final_attest_errors],
            client_violations=read_client_violations(out_dir),
            attestation_count=sup_audit.attestation_count,
            provider=self.provider, verifier_container=self.verifier_container,
        )
        self.integrity_report = report
        self.finalized = True
        if self._archived_snapshot_dir is not None:
            meta_p = self._archived_snapshot_dir / "snapshot_meta.json"
            if meta_p.is_file():
                try:
                    meta = json.loads(meta_p.read_text(encoding="utf-8"))
                    meta["original_reward"] = read_reward_file(out_dir)
                    meta["integrity_ok"] = bool(report.passed)
                    meta_p.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
                except Exception:
                    pass
        return report

    def close(self) -> None:
        if self.netmon is not None:
            try:
                self.netmon.stop()
            except Exception:
                pass
            self.netmon = None
        for cid in (self.verifier_container, self.solver_container):
            if cid:
                try:
                    self.provider._docker("rm", "-f", cid, timeout=60)
                except Exception:
                    pass
        self.verifier_container = None
        self.solver_container = None
        if self.sidecar_compose_cmd:
            try:
                self.provider._docker(
                    *self.sidecar_compose_cmd, "down", "-v", "--rmi", "local", "--remove-orphans", "--timeout", "10", timeout=180,
                )
            except Exception:
                pass
            self.sidecar_compose_cmd = None
        if self.sidecar_compose_dir:
            shutil.rmtree(self.sidecar_compose_dir, ignore_errors=True)
            self.sidecar_compose_dir = None
        for net in (self.verify_net_name, self.service_net_name):
            try:
                self.provider._docker("network", "rm", net, timeout=30)
            except Exception:
                pass
        self.started = False

    def __enter__(self) -> "VerificationStack":
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()
