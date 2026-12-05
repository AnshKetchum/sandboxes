"""A harbor environment on local docker, through DockerProvider: a task with environment/docker-compose.yaml comes up as its
whole stack (open_from_compose: `main` is the sandbox the agent and the verifier run in, the services beside it), any other
task as its Dockerfile's container (open_from_dockerfile). Harbor's own docker environment cannot run a sealed compose task:
its no-network sidecar takes over the network of every service, so a seeder cannot reach the services it seeds.

A compose task is graded in a fresh `main` of the same stack (DockerProvider.renew_main, when the verifier uploads the tests):
the services keep the state the solver left, and nothing it changed inside its workstation reaches the grade.

The provider is synchronous, so each call runs in a thread: one process's sessions on this environment do not block each other.
Docker has no provider-side lifetime; a stack ends at stop(), or by its labels (`sandboxes stop --run ...`, fleet.stop)."""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import time
import tomllib
from pathlib import Path
from typing import Optional, Sequence

from harbor.environments.base import BaseEnvironment, ExecResult
from harbor.environments.capabilities import EnvironmentCapabilities, EnvironmentResourceCapabilities
from harbor.environments.definition import effective_exec_cwd

from .clean_room import CLEAN_ROOM_KEY, is_tests_upload_path, validate_clean_room_paths
from .docker_provider import DockerProvider
from .remote_docker_provider import RemoteDockerProvider
from .harbor_raw import dockerfile_workdir
from .models import SandboxProviderConfig

COMPOSE_FILE = "docker-compose.yaml"
TESTS_DIR = "/tests"            # where harbor's and euphoria's verifiers upload the tests, right before grading
EXEC_TIMEOUT_S = 86400          # harbor passes none for an agent's long commands; the agent's own limits end those
GRADING_RECORD = "grading_main.json"    # in the trial folder: which `main` the solver worked in and which one graded


class DockerHarborEnvironment(BaseEnvironment):
    LEDGER_NATIVE = False           # track_env records its cost-ledger entry (docker prices at 0)

    def __init__(self, *args, lifetime_s: Optional[int] = None, labels: Optional[dict] = None,
                 clean_room_paths: Optional[Sequence[str]] = None, **kwargs):
        # docker never ends a stack itself: the lifetime goes on its labels (sandboxes.lifetime_s) for cleanup by age
        self._lifetime_s = lifetime_s
        self.labels = {**dict(labels or {}), **({"sandboxes.lifetime_s": str(lifetime_s)} if lifetime_s else {})}
        self._explicit_clean_room_paths = (
            validate_clean_room_paths(list(clean_room_paths)) if clean_room_paths is not None else None
        )
        self.provider: Optional[DockerProvider] = None
        self._renewed = False
        super().__init__(*args, **kwargs)

    @staticmethod
    def type() -> str:
        return "sandboxes-docker"

    @classmethod
    def resource_capabilities(cls) -> EnvironmentResourceCapabilities:
        return EnvironmentResourceCapabilities(cpu_limit=True, memory_limit=True)

    @property
    def capabilities(self) -> EnvironmentCapabilities:
        return EnvironmentCapabilities(disable_internet=True, docker_compose=True)

    @property
    def uses_compose(self) -> bool:
        return (Path(self.environment_dir) / COMPOSE_FILE).is_file()

    @property
    def _sandbox_name(self) -> str:
        """The `main` container's name, for the cost ledger's entry (harbor_adapter._sandbox_id)."""
        return self.provider.raw_env if self.provider is not None and self.provider._is_open else ""

    def _validate_definition(self):
        if not (Path(self.environment_dir) / "Dockerfile").is_file():
            raise RuntimeError(f"docker: {self.environment_dir} has no Dockerfile")

    def get_workdir(self) -> str:
        return self.task_env_config.workdir or dockerfile_workdir(self.environment_dir) or "/"

    def make_provider(self) -> DockerProvider:
        return DockerProvider(SandboxProviderConfig(name="docker", cpu=self._effective_cpus or None,
                                                    memory_mb=self._effective_memory_mb or None))

    def open_provider(self) -> None:
        provider = self.make_provider()
        options = dict(workdir=self.get_workdir(), network="none" if self._network_disabled else "bridge",
                       name_prefix=self.session_id, labels=self.labels)
        if self.uses_compose:
            provider.open_from_compose(self.environment_dir, **options)
        else:
            provider.open_from_dockerfile(self.environment_dir, **options)
        self.provider = provider

    async def start(self, force_build: bool):
        await asyncio.to_thread(self.open_provider)

    async def stop(self, delete: bool):
        provider, self.provider = self.provider, None
        if provider is not None:
            await asyncio.to_thread(provider.close)

    def require(self) -> DockerProvider:
        if self.provider is None:
            raise RuntimeError("Sandbox not found. Please start the environment first.")
        return self.provider

    def get_clean_room_paths(self) -> list[str]:
        """Paths to carry across `renew_main()`: explicit constructor argument, else `task.toml` `[metadata]`."""
        if self._explicit_clean_room_paths is not None:
            return list(self._explicit_clean_room_paths)
        task_toml = Path(self.environment_dir).parent / "task.toml"
        if not task_toml.is_file():
            return []
        try:
            parsed = tomllib.loads(task_toml.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError):
            return []
        raw = (parsed.get("metadata") or {}).get(CLEAN_ROOM_KEY)
        if not raw:
            return []
        return validate_clean_room_paths(raw)

    def perform_renew_main(self, carry_paths: Optional[Sequence[str]] = None, *,
                           keep_archive: Optional[Path] = None, fail_on_record_error: bool = False) -> dict:
        """Replace `main` on the running compose stack, optionally carrying validated `carry_paths`."""
        provider = self.require()
        solver_main = provider.raw_env
        paths = validate_clean_room_paths(list(carry_paths)) if carry_paths is not None else self.get_clean_room_paths()
        if paths or keep_archive is not None:
            info = provider.renew_main(carry_paths=paths, keep_archive=keep_archive)
        else:
            info = provider.renew_main()
        if not isinstance(info, dict):
            info = {"solver_main": solver_main, "grading_main": provider.raw_env, "carried_paths": []}
        self._renewed = True
        self._record_grading_main(solver_main, provider.raw_env, info=info, fail_on_error=fail_on_record_error)
        return info

    async def renew_main(self, carry_paths: Optional[Sequence[str]] = None, *,
                         keep_archive: Optional[Path] = None) -> dict:
        """Explicit clean-room renewal for compose stacks (used by euphoria before uploading `/tests`)."""
        return await asyncio.to_thread(
            self.perform_renew_main, carry_paths, keep_archive=keep_archive, fail_on_record_error=True
        )

    def renew_for_grading(self, target: str) -> None:
        """Grading starts when the verifier uploads the tests to /tests (harbor's and euphoria's verifiers both do, right
        before test.sh): a compose task is then graded in a fresh `main` on the same stack, carrying only validated
        `clean_room_paths` (empty for service-only tasks), while sidecar services keep the state the solver left."""
        if self._renewed or not self.uses_compose or not is_tests_upload_path(target):
            return
        self.perform_renew_main()

    def _record_grading_main(self, solver_main: str, grading_main: str, *,
                             info: Optional[dict] = None, fail_on_error: bool = False) -> None:
        """Evidence in the trial folder that each grade comes from a fresh `main`, not the one the work ran in."""
        trial_dir = getattr(getattr(self, "trial_paths", None), "trial_dir", None)
        if trial_dir is None or not Path(trial_dir).is_dir():
            return
        record = Path(trial_dir) / GRADING_RECORD
        entry = {"solver_main": solver_main, "grading_main": grading_main, "renewed_at": time.time()}
        if isinstance(info, dict):
            for key in ("carried_paths", "members", "bytes", "dropped_count", "archive_sha256"):
                if key in info:
                    entry[key] = info[key]
        try:
            entries = json.loads(record.read_text()) if record.is_file() else []
            entries.append(entry)
            record.write_text(json.dumps(entries, indent=1))
        except (OSError, ValueError) as e:
            if fail_on_error:
                raise RuntimeError(f"could not record grading_main.json: {e!r}") from e
            print(f"[sandboxes] harbor_docker: could not record the grading main: {e!r}", flush=True)

    async def upload_file(self, source_path, target_path: str):
        await asyncio.to_thread(self.renew_for_grading, target_path)
        await asyncio.to_thread(self.require().put_file, source_path, target_path)

    async def upload_dir(self, source_dir, target_dir: str):
        await asyncio.to_thread(self.renew_for_grading, target_dir)
        await asyncio.to_thread(self.require().put_file, source_dir, target_dir, mode="dir")

    async def download_file(self, source_path: str, target_path):
        await asyncio.to_thread(self.require().get_file, source_path, target_path)

    async def download_dir(self, source_dir: str, target_dir):
        Path(target_dir).mkdir(parents=True, exist_ok=True)
        await asyncio.to_thread(self.require().get_file, source_dir.rstrip("/") + "/.", target_dir)

    def get_command(self, command: str, env: Optional[dict[str, str]], user) -> str:
        """`command` with the environment's and the call's variables exported, run as `user` when that is not root."""
        user = self._resolve_user(user)
        exports = "".join(f"export {key}={shlex.quote(str(value))}; " for key, value in (self._merge_env(env) or {}).items())
        full = exports + command
        if user is not None and str(user) not in ("root", "0"):
            full = f"su {shlex.quote(str(user))} -s /bin/bash -c {shlex.quote(full)}"
        return full

    async def exec(self, command: str, cwd: Optional[str] = None, env: Optional[dict[str, str]] = None,
                   timeout_sec: Optional[int] = None, user=None) -> ExecResult:
        # Keep `_renewed` across harmless verifier setup commands (`rm -f /logs/verifier/reward.txt`,
        # `mkdir -p /logs/verifier`) executed between explicit `renew_main()` and `upload_dir("/tests")`.
        stripped = (command or "").strip()
        if not (self._renewed and stripped.startswith(("rm -f /logs/verifier", "mkdir -p /logs/verifier"))):
            self._renewed = False
        resolved_user = self._resolve_user(user)
        full = self.get_command(command, env, user)
        workdir = effective_exec_cwd(cwd, self.task_env_config.workdir, self.get_workdir())
        run_kwargs: dict = dict(timeout=timeout_sec if timeout_sec is not None else EXEC_TIMEOUT_S, cwd=workdir)
        if resolved_user is not None and str(resolved_user) in ("root", "0"):
            run_kwargs["user"] = "root"
        result = await asyncio.to_thread(self.require().run_command, full, **run_kwargs)
        return ExecResult(stdout=result.output, stderr="", return_code=124 if result.timed_out else (result.exit_code or 0))


class RemoteDockerHarborEnvironment(DockerHarborEnvironment):
    """The same environment with its docker host in a cloud VM (RemoteDockerProvider): one VM per session, the task's whole
    stack inside it, `main` the sandbox the agent and the verifier use. The VM's provider and size come from
    SANDBOX_REMOTE_DOCKER_HOST (default modal), SANDBOX_REMOTE_DOCKER_CPU (4) and SANDBOX_REMOTE_DOCKER_MEMORY_MB (8192);
    the VM provider writes its own cost-ledger entries."""

    LEDGER_NATIVE = True

    @staticmethod
    def type() -> str:
        return "sandboxes-docker-remote"

    def make_provider(self) -> DockerProvider:
        extra = {"host": os.environ.get("SANDBOX_REMOTE_DOCKER_HOST", "modal"),
                 "host_cpu": float(os.environ.get("SANDBOX_REMOTE_DOCKER_CPU", "4")),
                 "host_memory_mb": int(os.environ.get("SANDBOX_REMOTE_DOCKER_MEMORY_MB", "8192"))}
        lifetime_min = max(1, int(self._lifetime_s) // 60) if self._lifetime_s else None
        return RemoteDockerProvider(SandboxProviderConfig(name="docker-remote", cpu=self._effective_cpus or None,
                                                          memory_mb=self._effective_memory_mb or None, extra=extra,
                                                          **({"auto_delete_minutes": lifetime_min} if lifetime_min else {})))

