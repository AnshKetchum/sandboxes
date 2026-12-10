"""Fail-closed post-verification auditing and `IntegrityReport` assembly."""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Optional, Sequence

from ..docker_provider import DockerProvider
from .netmon import (
    NetworkAuditPolicy,
    NetworkAuditResult,
    NetworkMonitor,
    audit_network_events,
    get_container_all_ips,
)
from .spec import DeliverableManifest, IntegrityReport, VerificationSpec
from .supervisor.protocol import SUPERVISOR_AUDIT_PATH, VERIFIER_VIOLATIONS_FILENAME


def resolve_allowed_sidecars(spec: VerificationSpec) -> set[str]:
    """Honor explicit `network_policy.allowed_sidecars` (including `[]`), else fall back to `spec.sidecars`."""
    if "allowed_sidecars" in spec.network_policy.model_fields_set:
        return set(spec.network_policy.allowed_sidecars)
    return set(spec.sidecars)


@dataclass(frozen=True)
class SupervisorLogAudit:
    """Typed result of auditing Supervisor's root-owned JSONL audit trail."""

    errors: tuple[str, ...]
    attestation_count: int


def collect_sidecar_ips(
    provider: DockerProvider, sidecar_compose_cmd: Optional[list[str]], sidecar_names: Sequence[str]
) -> dict[str, set[str]]:
    if not sidecar_compose_cmd:
        return {}
    out: dict[str, set[str]] = {}
    for sname in sidecar_names:
        ps = provider._docker(*sidecar_compose_cmd, "ps", "-q", sname, timeout=20)
        for cid in ps.stdout.split():
            if cid.strip():
                out.setdefault(sname, set()).update(get_container_all_ips(provider, cid.strip()))
    return out


def audit_supervisor_log(
    provider: DockerProvider,
    solver_container: Optional[str],
    *,
    expected_server_sha256: str,
    expected_manifest_sha256: str,
) -> SupervisorLogAudit:
    """Read and validate every line of Supervisor's root-owned JSONL audit log (fail-closed)."""
    if not solver_container:
        return SupervisorLogAudit(errors=("solver container missing during audit",), attestation_count=0)
    res = provider._docker("exec", "--user", "0:0", solver_container, "cat", SUPERVISOR_AUDIT_PATH, timeout=20)
    if res.returncode != 0:
        return SupervisorLogAudit(errors=(f"could not read supervisor audit log: {res.stderr[-300:]}",), attestation_count=0)

    errors: list[str] = []
    attest_count = 0
    has_started = False
    for lineno, line in enumerate(res.stdout.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            row = json.loads(line)
        except ValueError:
            errors.append(f"corrupted supervisor audit JSONL at line {lineno}")
            continue
        if not isinstance(row, dict):
            errors.append(f"non-object supervisor audit entry at line {lineno}")
            continue
        ev = row.get("event")
        if ev == "started":
            has_started = True
        if ev in ("auth_denied", "perm_denied"):
            errors.append(f"supervisor {ev} on {row.get('path')}: {row.get('reason')}")
        for err in row.get("tamper_errors") or []:
            if str(err) not in errors:
                errors.append(str(err))
        if row.get("server_sha256") and row["server_sha256"] != expected_server_sha256:
            errors.append("supervisor audit log recorded server_sha256 mismatch")
        if row.get("manifest_sha256") and row["manifest_sha256"] != expected_manifest_sha256:
            errors.append("supervisor audit log recorded manifest_sha256 mismatch")
        if ev == "ok" and row.get("path") == "/v1/attest":
            attest_count += 1
    if not has_started:
        errors.append("supervisor audit log missing 'started' event")
    if attest_count < 2:
        errors.append(f"supervisor audit log recorded only {attest_count} attestations (expected >= 2)")
    return SupervisorLogAudit(errors=tuple(errors), attestation_count=attest_count)


def read_client_violations(out_dir: Path) -> list[str]:
    vfile = out_dir / VERIFIER_VIOLATIONS_FILENAME
    if not vfile.is_file():
        return []
    violations: list[str] = []
    for line in vfile.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        try:
            violations.append(str(json.loads(line).get("reason") or line))
        except ValueError:
            violations.append(line)
    return violations


def audit_verify_network(
    *,
    provider: DockerProvider,
    netmon: Optional[NetworkMonitor],
    solver_container: Optional[str],
    verifier_container: Optional[str],
    spec: VerificationSpec,
    sidecar_compose_cmd: Optional[list[str]],
    sidecar_names: Sequence[str],
) -> NetworkAuditResult:
    """Stop `netmon` and audit verification-phase packets against declared `allowed_sidecars`."""
    if netmon is None or not solver_container or not verifier_container:
        return NetworkAuditResult(violations=(), sidecar_traffic=())
    events = netmon.stop()
    solver_ips = frozenset(get_container_all_ips(provider, solver_container))
    verifier_ips = frozenset(get_container_all_ips(provider, verifier_container))
    sidecar_ip_map = collect_sidecar_ips(provider, sidecar_compose_cmd, sidecar_names)

    # Strictly honor declared sidecars (explicit `allowed_sidecars=[]` blocks all sidecars).
    allowed_names = resolve_allowed_sidecars(spec)
    allowed_ips: set[str] = set()
    ip_to_name: dict[str, str] = {}
    for sname, ips in sidecar_ip_map.items():
        if sname in allowed_names:
            allowed_ips.update(ips)
            for ip in ips:
                ip_to_name[ip] = sname
    return audit_network_events(
        events,
        NetworkAuditPolicy(
            phase="verify",
            solver_ips=solver_ips,
            verifier_ips=verifier_ips,
            allowed_sidecar_ips=frozenset(allowed_ips),
            sidecar_ip_to_name=ip_to_name,
        ),
    )


def override_reward_to_zero(provider: DockerProvider, verifier_container: Optional[str], out_dir: Path) -> None:
    """Force reward to 0.0 both on host output dir and inside `verifier` container."""
    (out_dir / "reward.txt").write_text("0.0\n", encoding="utf-8")
    reward_json = out_dir / "reward.json"
    if reward_json.is_file():
        try:
            data = json.loads(reward_json.read_text(encoding="utf-8"))
            zeroed = {k: 0.0 for k in data} if isinstance(data, dict) else {"reward": 0.0}
        except ValueError:
            zeroed = {"reward": 0.0}
        reward_json.write_text(json.dumps(zeroed, indent=2), encoding="utf-8")
    if verifier_container:
        provider._docker(
            "exec", "--user", "0:0", verifier_container, "sh", "-c",
            "printf '0.0\\n' > /logs/verifier/reward.txt && rm -f /logs/verifier/reward.json",
            timeout=15,
        )


def read_reward_file(out_dir: Path) -> Optional[float]:
    reward_txt = out_dir / "reward.txt"
    if not reward_txt.is_file():
        return None
    try:
        return float(reward_txt.read_text(encoding="utf-8").strip())
    except ValueError:
        return None


def write_integrity_report(
    *,
    trial_id: str,
    manifest: DeliverableManifest,
    staged_artifacts_dir: Path,
    out_dir: Path,
    expected_server_sha256: str,
    solver_net_violations: Sequence[str],
    verify_net: NetworkAuditResult,
    supervisor_errors: Sequence[str],
    client_violations: Sequence[str],
    attestation_count: int,
    provider: DockerProvider,
    verifier_container: Optional[str],
) -> IntegrityReport:
    """Assemble and persist `integrity_report.json`, zeroing reward if any violation occurred."""
    extractor_rejections = list(manifest.rejected_reasons)
    all_violations = [
        *extractor_rejections,
        *solver_net_violations,
        *verify_net.violations,
        *supervisor_errors,
        *client_violations,
    ]
    passed = not all_violations
    if not passed:
        override_reward_to_zero(provider, verifier_container, out_dir)

    manifest_src = staged_artifacts_dir / "deliverable_manifest.json"
    if manifest_src.is_file():
        shutil.copy2(manifest_src, out_dir / "deliverable_manifest.json")

    report = IntegrityReport(
        trial_id=trial_id,
        passed=passed,
        reward_overridden_to_zero=not passed,
        violations=all_violations,
        extractor_rejections=extractor_rejections,
        missing_required_artifacts=list(manifest.missing_required),
        solver_net_violations=list(solver_net_violations),
        verify_net_violations=list(verify_net.violations),
        sidecar_traffic=list(verify_net.sidecar_traffic),
        supervisor_tamper_errors=list(supervisor_errors),
        verifier_client_violations=list(client_violations),
        deliverable_manifest_sha256=manifest.manifest_sha256,
        supervisor_server_sha256=expected_server_sha256,
        attestation_count=attestation_count,
    )
    (out_dir / "integrity_report.json").write_text(report.model_dump_json(indent=2), encoding="utf-8")
    return report
