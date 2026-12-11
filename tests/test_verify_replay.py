from __future__ import annotations

import json
from pathlib import Path

from sandboxes.verify.replay import _parse_failed_tests, discover_snapshots
from sandboxes.verify.spec import DeliverableManifest, VerificationSpec
from sandboxes.verify.stack import VerificationStack, VerificationStackConfig


def _write_manifest(d: Path, trial_id: str) -> DeliverableManifest:
    d.mkdir(parents=True, exist_ok=True)
    (d / "files").mkdir(exist_ok=True)
    (d / "files" / "app.py").write_text("print('hi')\n", encoding="utf-8")
    m = DeliverableManifest(
        trial_id=trial_id,
        files=[],
        total_bytes=0,
        manifest_sha256="4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
    )
    (d / "deliverable_manifest.json").write_text(m.model_dump_json(indent=2), encoding="utf-8")
    return m


def test_archive_artifacts_hook_writes_snapshot_and_discover(tmp_path: Path, monkeypatch) -> None:
    archive_root = tmp_path / "archive"
    staged = tmp_path / "staged"
    task_dir = tmp_path / "env_01_demo"
    task_dir.mkdir()
    manifest = _write_manifest(staged, "trial_wrong_1")

    monkeypatch.setenv("GH_SAVE_ARTIFACTS_DIR", str(archive_root))
    cfg = VerificationStackConfig(
        trial_id="trial_wrong_1",
        task_dir=task_dir,
        solver_image="python:3.11-slim",
        spec=VerificationSpec(),
        manifest=manifest,
        staged_artifacts_dir=staged,
        verifier_output_dir=tmp_path / "out",
        solver_net_violations=(),
        labels={"probe": "wrong-1"},
    )
    stack = VerificationStack(cfg)
    stack._maybe_archive_artifacts()

    snaps = discover_snapshots(archive_root)
    assert len(snaps) == 1
    assert snaps[0]["name"] == "trial_wrong_1"
    assert (snaps[0]["snapshot_dir"] / "files" / "app.py").is_file()
    assert snaps[0]["meta"]["solver_image"] == "python:3.11-slim"


def test_discover_snapshots_reads_euphoria_layout_and_skips_verifier_dup(tmp_path: Path) -> None:
    trial = tmp_path / "env_01__try1"
    _write_manifest(trial / "extracted_deliverables", "env_01__try1")
    _write_manifest(trial / "verifier", "env_01__try1")
    (trial / "verifier" / "reward.txt").write_text("0.9697\n", encoding="utf-8")

    snaps = discover_snapshots(tmp_path)
    assert len(snaps) == 1
    assert snaps[0]["name"] == "env_01__try1"
    assert snaps[0]["kind"] == "rollout"
    assert snaps[0]["original_reward"] == 0.9697


def test_parse_failed_tests_from_ctrf(tmp_path: Path) -> None:
    (tmp_path / "ctrf.json").write_text(json.dumps({
        "results": {
            "tests": [
                {"name": "test_ok", "status": "passed"},
                {"name": "test_c38_global_dup", "status": "failed"},
                {"name": "test_c14_status", "status": "error"},
            ]
        }
    }), encoding="utf-8")
    assert _parse_failed_tests(tmp_path) == ["test_c14_status", "test_c38_global_dup"]
