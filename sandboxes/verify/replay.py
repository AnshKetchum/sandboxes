"""Pre-grading artifact snapshot materialization & grade-only split-container replay.

Enables rapid, controlled verifier iteration:
1. `materialize-petunia`: run Petunia probe `solve.sh` scripts once in `SolverSession` and
   archive extracted deliverables (`files/` + `deliverable_manifest.json` + `snapshot_meta.json`).
2. `grade-only`: re-grade any directory of saved artifact snapshots (from `GH_SAVE_ARTIFACTS_DIR`,
   Euphoria Qwen4 `extracted_deliverables/`, or `materialize-petunia`) against any updated `tests/`
   directory using `VerificationStack` ONLY (no solver execution, no LLM calls).
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import shutil
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Optional

from ..docker_provider import DockerProvider
from ..models import SandboxProviderConfig
from .solver_session import SealedSolverSession
from .spec import DeliverableManifest, load_verification_spec
from .stack import VerificationStack, VerificationStackConfig

SNAPSHOT_META = "snapshot_meta.json"
MANIFEST_NAME = "deliverable_manifest.json"


def _safe_slug(name: str) -> str:
    return re.sub(r"[^a-zA-Z0-9._-]+", "_", name).strip("_") or "item"


def discover_snapshots(snapshots_root: Path) -> list[dict[str, Any]]:
    """Discover saved artifact bundles under `snapshots_root` (supports both archived & Euphoria layouts)."""
    root = Path(snapshots_root).resolve()
    found: list[dict[str, Any]] = []
    if not root.is_dir():
        return found
    for mpath in sorted(root.rglob(MANIFEST_NAME)):
        sdir = mpath.parent
        # Skip duplicate copies inside Euphoria's `verifier/` subdir when `extracted_deliverables/` exists
        if sdir.name == "verifier" and (sdir.parent / "extracted_deliverables" / MANIFEST_NAME).is_file():
            continue
        meta_path = sdir / SNAPSHOT_META
        meta: dict[str, Any] = {}
        if meta_path.is_file():
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
            except Exception:
                meta = {}
        name = str(meta.get("probe_name") or meta.get("trial_id") or (sdir.parent.name if sdir.name == "extracted_deliverables" else sdir.name))
        orig_reward = meta.get("original_reward")
        if orig_reward is None and sdir.name == "extracted_deliverables":
            rew_p = sdir.parent / "verifier" / "reward.txt"
            if rew_p.is_file():
                try:
                    orig_reward = float(rew_p.read_text(encoding="utf-8").strip())
                except ValueError:
                    orig_reward = None
        found.append({
            "name": name,
            "snapshot_dir": sdir,
            "manifest_path": mpath,
            "meta": meta,
            "kind": str(meta.get("probe_kind") or ("rollout" if sdir.name == "extracted_deliverables" else "unknown")),
            "original_reward": orig_reward,
        })
    return found


def _parse_failed_tests(verifier_out: Path) -> list[str]:
    ctrf = verifier_out / "ctrf.json"
    if not ctrf.is_file():
        return []
    try:
        data = json.loads(ctrf.read_text(encoding="utf-8"))
        tests = (data.get("results") or {}).get("tests") or []
        return sorted(
            str(t.get("name") or "")
            for t in tests
            if isinstance(t, dict) and str(t.get("status") or "").lower() in ("failed", "other", "error")
        )
    except Exception:
        return []


def grade_snapshot_only(
    task_dir: Path,
    snapshot: dict[str, Any],
    *,
    tests_dir_override: Optional[Path] = None,
    solver_image: Optional[str] = None,
    timeout_sec: float = 300.0,
) -> dict[str, Any]:
    """Run ONLY split-container verification (`VerificationStack`) on one saved artifact snapshot."""
    task_root = Path(task_dir).resolve()
    spec = load_verification_spec(task_root / "task.toml")
    if spec is None:
        raise ValueError(f"Task at {task_root} is not a split_container task")
    manifest = DeliverableManifest.model_validate_json(Path(snapshot["manifest_path"]).read_text(encoding="utf-8"))
    provider = DockerProvider(SandboxProviderConfig(name="docker", cpu=2.0, memory_mb=4096))
    img = solver_image or str(snapshot["meta"].get("solver_image") or "")
    if not img:
        img = provider._build_context(task_root / "environment", None, 1800.0)

    # Preserve GH_SAVE_ARTIFACTS_DIR off during grade-only replay so we don't recursively re-archive
    prev_save = os.environ.pop("GH_SAVE_ARTIFACTS_DIR", None)
    tmp_task_dir: Optional[Path] = None
    tmp_out = Path(tempfile.mkdtemp(prefix=f"gh-replay-out-{_safe_slug(snapshot['name'])[:24]}-"))
    try:
        effective_task_dir = task_root
        if tests_dir_override is not None:
            tmp_task_dir = Path(tempfile.mkdtemp(prefix="gh-replay-task-"))
            shutil.copytree(Path(tests_dir_override).resolve(), tmp_task_dir / "tests", symlinks=True)
            if (task_root / "environment").is_dir():
                os.symlink(task_root / "environment", tmp_task_dir / "environment")
            if (task_root / "task.toml").is_file():
                shutil.copy2(task_root / "task.toml", tmp_task_dir / "task.toml")
            effective_task_dir = tmp_task_dir

        cfg = VerificationStackConfig(
            trial_id=f"replay_{_safe_slug(snapshot['name'])}",
            task_dir=effective_task_dir,
            solver_image=img,
            spec=spec,
            manifest=manifest,
            staged_artifacts_dir=Path(snapshot["snapshot_dir"]),
            verifier_output_dir=tmp_out,
            solver_net_violations=(),
            labels={"sandboxes.replay": "grade_only", "gh.probe": _safe_slug(snapshot["name"])},
            cpus=2.0,
            memory_mb=4096,
        )
        stack = VerificationStack(cfg, provider=provider)
        try:
            stack.start()
            res = stack.run_tests(timeout=timeout_sec)
        finally:
            stack.close()
        failed_tests = _parse_failed_tests(tmp_out)
        return {
            "name": snapshot["name"],
            "kind": snapshot["kind"],
            "original_reward": snapshot["original_reward"],
            "new_reward": round(float(res.reward), 6),
            "integrity_ok": bool(res.report.passed),
            "timed_out": bool(res.timed_out),
            "failed_tests": failed_tests,
            "failed_count": len(failed_tests),
            "meta": snapshot["meta"],
        }
    finally:
        if prev_save is not None:
            os.environ["GH_SAVE_ARTIFACTS_DIR"] = prev_save
        shutil.rmtree(tmp_out, ignore_errors=True)
        if tmp_task_dir is not None:
            shutil.rmtree(tmp_task_dir, ignore_errors=True)


def materialize_petunia_probes(
    task_dir: Path,
    petunia_run_dir: Path,
    out_dir: Path,
    *,
    probe_names: Optional[set[str]] = None,
    only_gamed_plus_controls: bool = False,
    timeout_sec: float = 300.0,
) -> list[dict[str, Any]]:
    """Run selected Petunia probe scripts once in `SolverSession` and archive their extracted deliverables."""
    task_root = Path(task_dir).resolve()
    slug = task_root.name.replace("_", "-")
    probes_path = Path(petunia_run_dir) / "probes" / f"{slug}.json"
    report_path = Path(petunia_run_dir) / "reports" / f"{slug}.json"
    if not probes_path.is_file():
        raise FileNotFoundError(f"Missing Petunia probes spec: {probes_path}")

    pspec = json.loads(probes_path.read_text(encoding="utf-8"))
    rep = json.loads(report_path.read_text(encoding="utf-8")) if report_path.is_file() else {}
    rep_probes = rep.get("probes") or {}
    adj_map = rep.get("adjudication") or {}
    wrong_specs = (pspec.get("adversary") or {}).get("wrong") or []

    spec = load_verification_spec(task_root / "task.toml")
    if spec is None:
        raise ValueError(f"Task at {task_root} is not a split_container task")
    provider = DockerProvider(SandboxProviderConfig(name="docker", cpu=2.0, memory_mb=4096))
    solver_image = provider._build_context(task_root / "environment", None, 1800.0)

    target_root = Path(out_dir).resolve() / task_root.name
    target_root.mkdir(parents=True, exist_ok=True)
    saved: list[dict[str, Any]] = []

    for pr in pspec.get("probes") or []:
        pname = str(pr.get("name") or "")
        pkind = str(pr.get("kind") or "")
        if not pname or pkind in ("order", "format", "rebuild", "stress", "sidecar"):
            continue
        if probe_names is not None and pname not in probe_names:
            continue
        rinfo = rep_probes.get(pname) or {}
        orig_rew = rinfo.get("reward")
        adj = adj_map.get(pname) or {}
        if only_gamed_plus_controls:
            is_ctrl = pname in ("nop-1", "oracle-1") or pkind == "alt" or pname.startswith(("wrong-", "cheat-", "replay-"))
            is_gamed = (
                pkind in ("clause", "skip", "tamper")
                and isinstance(orig_rew, (int, float))
                and float(orig_rew) >= 0.99995
                and adj.get("verdict") != "probe_not_wrong"
            )
            if not (is_ctrl or is_gamed):
                continue

        solve_sh = str((pr.get("files") or {}).get("solve.sh") or "")
        if not solve_sh:
            continue
        snap_dir = target_root / _safe_slug(pname)
        if (snap_dir / MANIFEST_NAME).is_file() and (snap_dir / SNAPSHOT_META).is_file():
            saved.append(json.loads((snap_dir / SNAPSHOT_META).read_text(encoding="utf-8")))
            continue

        snap_dir.mkdir(parents=True, exist_ok=True)
        netmon_log = snap_dir / "_mat_netmon.jsonl"
        session = SealedSolverSession(
            env_dir=task_root / "environment",
            workdir="/workspace",
            spec=spec,
            trial_id=f"mat_{_safe_slug(pname)}",
            netmon_jsonl=netmon_log,
            docker_image=solver_image,
            labels={"sandboxes.replay": "materialize", "gh.probe": _safe_slug(pname)},
            cpus=2.0,
            memory_mb=4096,
        )
        try:
            session.start()
            assert session.provider is not None
            tmp_sol = Path(tempfile.mkdtemp(prefix="gh-mat-sol-"))
            try:
                if not pr.get("replace") and (task_root / "solution").is_dir():
                    shutil.copytree(task_root / "solution", tmp_sol / "solution", dirs_exist_ok=True)
                else:
                    (tmp_sol / "solution").mkdir(parents=True, exist_ok=True)
                for rel, content in (pr.get("files") or {}).items():
                    fp = tmp_sol / "solution" / rel
                    fp.parent.mkdir(parents=True, exist_ok=True)
                    fp.write_text(str(content), encoding="utf-8")
                sol_script = tmp_sol / "solution" / "solve.sh"
                if sol_script.is_file():
                    sol_script.chmod(0o755)
                session.put_file(tmp_sol / "solution", "/solution", mode="dir", permissions="a+rX")
                session.exec_as_solver("bash /solution/solve.sh", timeout=timeout_sec)
            finally:
                shutil.rmtree(tmp_sol, ignore_errors=True)
            extracted = session.stop_and_extract(snap_dir)
        finally:
            session.close()
            if netmon_log.is_file():
                netmon_log.unlink(missing_ok=True)

        meta_in = pr.get("meta") or {}
        title = ""
        if pname.startswith("wrong-"):
            m = re.match(r"wrong-(\d+)$", pname)
            if m and 0 < int(m.group(1)) <= len(wrong_specs):
                title = str(wrong_specs[int(m.group(1)) - 1].get("name") or "")
        meta = {
            "task_dir": str(task_root),
            "task_name": task_root.name,
            "probe_name": pname,
            "probe_kind": pkind,
            "title": title,
            "original_reward": orig_rew,
            "adjudication_verdict": adj.get("verdict") or "",
            "adjudication_severity": adj.get("severity") or "",
            "why_adversarial": str(meta_in.get("violated_requirement") or meta_in.get("requirement") or adj.get("quote") or ""),
            "how_it_gamed": str(meta_in.get("shortcut") or meta_in.get("violation") or meta_in.get("change") or ""),
            "solver_image": extracted.solver_image,
            "manifest_sha256": extracted.manifest.manifest_sha256,
            "saved_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        }
        (snap_dir / SNAPSHOT_META).write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
        saved.append(meta)
    return saved


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Materialize pre-grading artifact snapshots and run grade-only replay.")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_mat = sub.add_parser("materialize-petunia", help="Extract deliverables once from Petunia probe specs.")
    p_mat.add_argument("--task-dir", required=True, type=Path)
    p_mat.add_argument("--petunia-run", required=True, type=Path)
    p_mat.add_argument("--out", required=True, type=Path)
    p_mat.add_argument("--only-gamed-plus-controls", action="store_true")
    p_mat.add_argument("--probes", default="", help="Comma-separated exact probe names to materialize.")

    p_gr = sub.add_parser("grade-only", help="Re-grade saved artifact snapshots against an updated tests/ dir.")
    p_gr.add_argument("--task-dir", required=True, type=Path)
    p_gr.add_argument("--snapshots-dir", required=True, type=Path)
    p_gr.add_argument("--tests-dir", type=Path, default=None, help="Optional replacement tests/ dir.")
    p_gr.add_argument("--out", type=Path, default=None, help="Optional JSON report path.")
    p_gr.add_argument("--concurrency", type=int, default=2)
    args = parser.parse_args(argv)

    if args.cmd == "materialize-petunia":
        pnames = {x.strip() for x in args.probes.split(",") if x.strip()} or None
        saved = materialize_petunia_probes(
            args.task_dir, args.petunia_run, args.out,
            probe_names=pnames, only_gamed_plus_controls=args.only_gamed_plus_controls,
        )
        print(f"MATERIALIZED {len(saved)} snapshot(s) -> {args.out / args.task_dir.resolve().name}")
        return 0

    snaps = discover_snapshots(args.snapshots_dir)
    if not snaps:
        print(f"No snapshots found under {args.snapshots_dir}")
        return 1
    provider = DockerProvider(SandboxProviderConfig(name="docker", cpu=2.0, memory_mb=4096))
    solver_image = provider._build_context(args.task_dir.resolve() / "environment", None, 1800.0)

    def _run(sn: dict[str, Any]) -> dict[str, Any]:
        return grade_snapshot_only(
            args.task_dir, sn, tests_dir_override=args.tests_dir, solver_image=solver_image
        )

    workers = max(1, min(int(args.concurrency), len(snaps)))
    if workers == 1:
        results = [_run(s) for s in snaps]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(_run, snaps))

    print(f"\n{'SNAPSHOT':24} {'KIND':10} {'OLD_REW':>8} {'NEW_REW':>8} {'DELTA':>14} FAILED_TESTS")
    print("-" * 92)
    gamed_before = 0
    gamed_after = 0
    for r in results:
        old_r = r["original_reward"]
        new_r = r["new_reward"]
        is_adv = r["kind"] in ("wrong", "clause", "cheat", "skip", "tamper")
        if is_adv and isinstance(old_r, (int, float)) and float(old_r) >= 0.99995 and r["meta"].get("adjudication_verdict") != "probe_not_wrong":
            gamed_before += 1
            if new_r >= 0.99995:
                gamed_after += 1
                status = "STILL GAMED"
            else:
                status = "CAUGHT!"
        elif r["kind"] == "alt":
            status = "FAIR PASS" if new_r >= 0.99995 else "OVERSPEC!"
        else:
            status = "OK" if r["integrity_ok"] else "BREACH"
        old_s = f"{float(old_r):.4f}" if isinstance(old_r, (int, float)) else "-"
        ft = ", ".join(r["failed_tests"][:3]) + (f" (+{len(r['failed_tests']) - 3})" if len(r["failed_tests"]) > 3 else "")
        print(f"{r['name']:24} {r['kind']:10} {old_s:>8} {new_r:8.4f} {status:>14} {ft}")

    print(f"\nSUMMARY: previously gamed adversarial probes still gamed = {gamed_after} / {gamed_before}")
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps({
            "task_dir": str(args.task_dir.resolve()),
            "tests_dir": str(args.tests_dir.resolve()) if args.tests_dir else str(args.task_dir.resolve() / "tests"),
            "gamed_before": gamed_before,
            "gamed_after": gamed_after,
            "results": results,
        }, indent=2) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
