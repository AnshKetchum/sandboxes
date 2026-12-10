"""Harbor `BaseEnvironment` adapter for the unified Split-Container Verification Runtime.

Works natively with stock `harbor` (`--env sandboxes.verify.harbor_env:SplitVerifierHarborEnvironment`)
and `petunia rubric --harbor-env ...`. Thinly delegates solver sessions to `SealedSolverSession`
and separate verifier sessions (`"__verifier__"` in `session_id`) to `VerificationStack`.
"""

from __future__ import annotations

import asyncio
import shlex
from pathlib import Path
from typing import Any, Optional

from harbor.environments.base import BaseEnvironment, ExecResult
from harbor.environments.capabilities import EnvironmentCapabilities, EnvironmentResourceCapabilities
from harbor.environments.definition import effective_exec_cwd

from ..docker_provider import DockerProvider
from ..errors import SandboxOpenError
from ..harbor_raw import dockerfile_workdir
from ..models import SandboxProviderConfig
from .solver_session import SealedSolverSession
from .spec import DeliverableManifest, SolverPhaseRecord, VerificationSpec, load_verification_spec
from .stack import VerificationStack, VerificationStackConfig

EXEC_TIMEOUT_S = 86400
EXTRACTED_SUBDIR = "extracted_deliverables"
SOLVER_PHASE_FILE = "solver_phase.json"


class SplitVerifierHarborEnvironment(BaseEnvironment):
    """Harbor `BaseEnvironment` implementing unified split-container verification for all task types."""

    LEDGER_NATIVE = False

    def __init__(self, *args: Any, lifetime_s: Optional[int] = None, labels: Optional[dict[str, str]] = None, **kwargs: Any):
        self._lifetime_s = lifetime_s
        self.labels = {**dict(labels or {}), **({"sandboxes.lifetime_s": str(lifetime_s)} if lifetime_s else {})}
        self.solver_session: Optional[SealedSolverSession] = None
        self.verify_stack: Optional[VerificationStack] = None
        self._solver_user: str = "solver"
        super().__init__(*args, **kwargs)

    @staticmethod
    def type() -> str:
        return "sandboxes-split"

    @classmethod
    def resource_capabilities(cls) -> EnvironmentResourceCapabilities:
        return EnvironmentResourceCapabilities(cpu_limit=True, memory_limit=True)

    @property
    def capabilities(self) -> EnvironmentCapabilities:
        # Advertise allowlist/dynamic policy so Harbor accepts Petunia's `fix_compose()` sidecar
        # allowlists while our Docker bridges remain strictly `--internal` (zero external egress).
        return EnvironmentCapabilities(
            disable_internet=True,
            network_allowlist=True,
            network_allowlist_hostnames=True,
            dynamic_network_policy=True,
            docker_compose=True,
            mounted=False,
        )

    async def set_network_policy(self, policy: Any) -> None:
        # Networks are always sealed `--internal` bridges audited out-of-band by `netmon`.
        return None

    @property
    def is_verifier_session(self) -> bool:
        return "__verifier__" in (self.session_id or "")

    @property
    def task_dir(self) -> Path:
        return Path(self.environment_dir).resolve().parent

    @property
    def task_env_dir(self) -> Path:
        return self.task_dir / "environment"

    @property
    def provider(self) -> Optional[DockerProvider]:
        return self.solver_session.provider if self.solver_session is not None else None

    def _validate_definition(self) -> None:
        if self.is_verifier_session:
            if not (self.task_dir / "tests").is_dir():
                raise RuntimeError(f"split-verifier: {self.task_dir} has no tests/")
            return
        if not (self.task_env_dir / "Dockerfile").is_file() and not self.task_env_config.docker_image:
            raise RuntimeError(f"split-verifier: {self.task_env_dir} has no Dockerfile or docker_image")

    def get_workdir(self) -> str:
        if self.is_verifier_session:
            return "/tests"
        return self.task_env_config.workdir or dockerfile_workdir(self.task_env_dir) or "/"

    def _trial_dir(self) -> Path:
        return Path(self.trial_paths.trial_dir)

    def _extracted_dir(self) -> Path:
        return self._trial_dir() / EXTRACTED_SUBDIR

    def _load_spec(self) -> VerificationSpec:
        spec = load_verification_spec(self.task_dir / "task.toml")
        if spec is None:
            raise SandboxOpenError(f"SplitVerifierHarborEnvironment requires [verification] in {self.task_dir / 'task.toml'}")
        return spec

    def _open_solver_session(self) -> None:
        spec = self._load_spec()
        self._solver_user = spec.solver_user
        trial_dir = self._trial_dir()
        trial_dir.mkdir(parents=True, exist_ok=True)
        session = SealedSolverSession(
            env_dir=self.task_env_dir,
            workdir=self.get_workdir(),
            spec=spec,
            trial_id=self.session_id or trial_dir.name,
            netmon_jsonl=trial_dir / "solver_net.jsonl",
            docker_image=self.task_env_config.docker_image or None,
            name_prefix=self.session_id,
            labels=self.labels,
            cpus=self._effective_cpus or None,
            memory_mb=self._effective_memory_mb or None,
            build_timeout_sec=float(self.task_env_config.build_timeout_sec or 1800.0),
        )
        session.start()
        self.solver_session = session

    def stop_and_extract_solver(self) -> SolverPhaseRecord:
        """Stop solver container, audit solver network, extract fixed files, and tear down Option A."""
        session, self.solver_session = self.solver_session, None
        trial_dir = self._trial_dir()
        phase_path = trial_dir / SOLVER_PHASE_FILE
        if session is None:
            if phase_path.is_file():
                return SolverPhaseRecord.model_validate_json(phase_path.read_text(encoding="utf-8"))
            return SolverPhaseRecord(trial_id=self.session_id or trial_dir.name, solver_image="")

        extracted = session.stop_and_extract(self._extracted_dir())
        record = SolverPhaseRecord(
            trial_id=extracted.manifest.trial_id,
            solver_image=extracted.solver_image,
            solver_net_violations=list(extracted.solver_net_violations),
        )
        phase_path.write_text(record.model_dump_json(indent=2), encoding="utf-8")
        return record

    def _open_verifier_session(self) -> None:
        spec = self._load_spec()
        trial_dir = self._trial_dir()
        extracted_dir = self._extracted_dir()
        manifest_path = extracted_dir / "deliverable_manifest.json"
        if not manifest_path.is_file():
            raise SandboxOpenError(f"verifier session missing deliverable_manifest.json at {manifest_path}")
        manifest = DeliverableManifest.model_validate_json(manifest_path.read_text(encoding="utf-8"))

        phase_path = trial_dir / SOLVER_PHASE_FILE
        phase = SolverPhaseRecord.model_validate_json(phase_path.read_text(encoding="utf-8")) if phase_path.is_file() else None
        provider = DockerProvider(
            SandboxProviderConfig(name="docker", cpu=self._effective_cpus or None, memory_mb=self._effective_memory_mb or None)
        )
        solver_image = (phase.solver_image if phase else "") or self.task_env_config.docker_image
        if not solver_image:
            solver_image = provider._build_context(self.task_env_dir, None, 1800.0)

        cfg = VerificationStackConfig(
            trial_id=manifest.trial_id, task_dir=self.task_dir, solver_image=solver_image, spec=spec,
            manifest=manifest, staged_artifacts_dir=extracted_dir,
            verifier_output_dir=Path(self.trial_paths.verifier_dir),
            solver_net_violations=tuple(phase.solver_net_violations) if phase else (),
            labels=self.labels, cpus=self._effective_cpus or None, memory_mb=self._effective_memory_mb or None,
        )
        stack = VerificationStack(cfg, provider=provider)
        stack.start()
        self.verify_stack = stack

    def _stop_verifier_session(self) -> None:
        stack, self.verify_stack = self.verify_stack, None
        if stack is not None:
            try:
                if not stack.finalized:
                    stack.finalize_and_audit(Path(self.trial_paths.verifier_dir))
            finally:
                stack.close()

    async def start(self, force_build: bool) -> None:
        await asyncio.to_thread(self._open_verifier_session if self.is_verifier_session else self._open_solver_session)

    async def stop(self, delete: bool) -> None:
        await asyncio.to_thread(self._stop_verifier_session if self.is_verifier_session else self.stop_and_extract_solver)

    def _copy_into_verifier_artifacts(self, src: Path, target_path: str, *, is_dir: bool) -> None:
        if not (self.verify_stack and self.verify_stack.verifier_container and target_path.startswith("/logs/artifacts")):
            return
        cid = self.verify_stack.verifier_container
        prov = self.verify_stack.provider
        parent = target_path if is_dir else str(Path(target_path).parent)
        mk = prov._docker("exec", "--user", "0:0", cid, "mkdir", "-p", parent, timeout=30)
        if mk.returncode != 0:
            raise SandboxOpenError(f"failed creating {parent} in verifier: {mk.stderr[-300:]}")
        host_src = prov._host_path(src).rstrip("/") + ("/." if is_dir else "")
        dst = f"{cid}:{target_path.rstrip('/') + ('/' if is_dir else '')}"
        cp = prov._docker("cp", host_src, dst, timeout=120)
        if cp.returncode != 0:
            raise SandboxOpenError(f"failed copying {src} into verifier {target_path}: {cp.stderr[-300:]}")

    async def upload_file(self, source_path: str | Path, target_path: str) -> None:
        if self.is_verifier_session:
            await asyncio.to_thread(self._copy_into_verifier_artifacts, Path(source_path), target_path, is_dir=False)
            return
        if self.solver_session is None:
            raise SandboxOpenError("solver sandbox is not open")
        await asyncio.to_thread(self.solver_session.put_file, Path(source_path), target_path)

    async def upload_dir(self, source_dir: str | Path, target_dir: str) -> None:
        if self.is_verifier_session:
            await asyncio.to_thread(self._copy_into_verifier_artifacts, Path(source_dir), target_dir, is_dir=True)
            return
        if self.solver_session is None:
            raise SandboxOpenError("solver sandbox is not open")
        perm = "a+rX" if target_dir.rstrip("/") == "/solution" else "a+rwX"
        await asyncio.to_thread(self.solver_session.put_file, Path(source_dir), target_dir, mode="dir", permissions=perm)

    async def download_file(self, source_path: str, target_path: str | Path) -> None:
        if self.is_verifier_session:
            if self.verify_stack and self.verify_stack.verifier_container:
                Path(target_path).parent.mkdir(parents=True, exist_ok=True)
                await asyncio.to_thread(
                    self.verify_stack.provider._fetch, f"{self.verify_stack.verifier_container}:{source_path}", target_path
                )
            return
        if self.solver_session is None:
            raise SandboxOpenError("solver sandbox is not open")
        await asyncio.to_thread(self.solver_session.get_file, source_path, Path(target_path))

    async def download_dir(self, source_dir: str, target_dir: str | Path) -> None:
        Path(target_dir).mkdir(parents=True, exist_ok=True)
        if self.is_verifier_session:
            if self.verify_stack is None:
                raise SandboxOpenError("verifier stack is not open")
            if source_dir.rstrip("/") == "/logs/verifier":
                await asyncio.to_thread(self.verify_stack.finalize_and_audit, Path(target_dir))
                return
            if self.verify_stack.verifier_container:
                await asyncio.to_thread(
                    self.verify_stack.provider._fetch,
                    f"{self.verify_stack.verifier_container}:{source_dir.rstrip('/')}/.", target_dir,
                )
            return
        if self.solver_session is None:
            raise SandboxOpenError("solver sandbox is not open")
        await asyncio.to_thread(self.solver_session.get_file, source_dir.rstrip("/") + "/.", Path(target_dir))

    async def download_dir_filtered(self, source_dir: str, target_dir: str | Path, **kwargs: Any) -> None:
        await self.download_dir(source_dir, target_dir)

    def _exec_solver_sync(
        self, command: str, cwd: Optional[str], env: Optional[dict[str, str]], timeout_sec: Optional[int], user: Any
    ) -> ExecResult:
        if self.solver_session is None:
            raise SandboxOpenError("solver sandbox is not open")
        resolved_user = self._resolve_user(user)
        merged_env = self._merge_env(env) or {}
        exports = "".join(f"export {k}={shlex.quote(str(v))}; " for k, v in merged_env.items())
        workdir = effective_exec_cwd(cwd, self.task_env_config.workdir, self.get_workdir())
        result = self.solver_session.exec_as_solver(
            exports + command,
            timeout=float(timeout_sec if timeout_sec is not None else EXEC_TIMEOUT_S),
            cwd=workdir,
            user=str(resolved_user) if resolved_user is not None else self._solver_user,
        )
        return ExecResult(stdout=result.output, stderr="", return_code=124 if result.timed_out else (result.exit_code or 0))

    def _exec_verifier_sync(
        self, command: str, cwd: Optional[str], env: Optional[dict[str, str]], timeout_sec: Optional[int], user: Any
    ) -> ExecResult:
        if self.verify_stack is None:
            raise SandboxOpenError("verifier stack is not open")
        resolved_user = self._resolve_user(user)
        res = self.verify_stack.exec_in_verifier(
            command, cwd=cwd or "/tests", env=self._merge_env(env) or {},
            timeout=float(timeout_sec if timeout_sec is not None else EXEC_TIMEOUT_S),
            user=str(resolved_user) if resolved_user is not None else "0:0",
        )
        return ExecResult(stdout=res.output, stderr="", return_code=124 if res.timed_out else (res.exit_code or 0))

    async def exec(
        self, command: str, cwd: Optional[str] = None, env: Optional[dict[str, str]] = None,
        timeout_sec: Optional[int] = None, user: Any = None,
    ) -> ExecResult:
        fn = self._exec_verifier_sync if self.is_verifier_session else self._exec_solver_sync
        return await asyncio.to_thread(fn, command, cwd, env, timeout_sec, user)
