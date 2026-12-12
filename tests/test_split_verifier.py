"""Unit tests and live Docker red-team tests for `sandboxes.verify`."""

from __future__ import annotations

import hashlib
import secrets
import shutil
import subprocess
import tempfile
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from sandboxes.docker_provider import DockerProvider
from sandboxes.models import SandboxProviderConfig
from sandboxes.verify import (
    ArtifactExtractor,
    ArtifactSpec,
    DeliverableManifest,
    EnvVar,
    ExtractedFileEntry,
    IntegrityViolation,
    InvokeStep,
    SealedSolverSession,
    VerificationSpec,
    VerificationStack,
    VerificationStackConfig,
    compute_manifest_sha256,
    from_typed_value,
    to_typed_value,
)
from sandboxes.verify.audit import audit_supervisor_log
from sandboxes.verify.compose import compute_local_supervisor_sha256, supervisor_inject_files
from sandboxes.verify.netmon import NetworkAuditPolicy, NetworkEvent, audit_network_events, parse_tcpdump_line
from sandboxes.verify.signing import VerifiedEnvelope, sign_envelope, verify_envelope
from sandboxes.verify.supervisor import integrity as sup_integrity
from sandboxes.verify.supervisor.wire import ParsedInvokeRequest, ParsedStartServiceRequest


# ---------------------------------------------------------------------------
# Fast unit tests (zero Docker)
# ---------------------------------------------------------------------------


def test_protocol_strict_schemas_and_root_user_rejection():
    assert ArtifactSpec(path="/workspace/reconcile.py", max_bytes=1024).path == "/workspace/reconcile.py"

    for bad_path in (
        "", "relative/file.py", "/workspace/*.py", "/workspace/dir/", "/workspace/../etc/passwd",
        "/topfile.py", "/etc/passwd", "/usr/local/bin/pytest", "/tmp/foo.py",
        "/tests/test_state.py", "/workspace/foo.pyc", "/workspace/evil.pth",
    ):
        with pytest.raises(ValidationError):
            ArtifactSpec(path=bad_path)

    with pytest.raises(ValidationError):
        ArtifactSpec(path="/workspace/a.py", max_bytes="1024")  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        ArtifactSpec(path="/workspace/a.py", max_bytes=True)  # type: ignore[arg-type]
    with pytest.raises(ValidationError):
        ArtifactSpec(path="/workspace/a.py", unexpected_key=1)  # type: ignore[call-arg]

    for bad_user in ("root", "0", "0:0", "root:root", "0:1000", "solver:1000", ""):
        with pytest.raises(ValidationError):
            VerificationSpec(solver_user=bad_user)

    with pytest.raises(ValidationError):
        VerificationSpec(artifacts=[ArtifactSpec(path="/workspace/a.py"), ArtifactSpec(path="/workspace/a.py")])
    with pytest.raises(ValidationError):
        VerificationSpec(artifacts=[ArtifactSpec(path="/workspace/a"), ArtifactSpec(path="/workspace/a/b.py")])

    for bad_env in ("LD_PRELOAD", "PYTHONPATH", "PATH", "BASH_ENV", "NODE_OPTIONS", "GH_VERIFY_HMAC_KEY"):
        with pytest.raises(ValidationError):
            EnvVar(name=bad_env, value="/evil")
    assert EnvVar(name="APP_MODE", value="test").name == "APP_MODE"


def test_supervisor_wire_strict_validation_blocks_coercion_and_rlimit_bypass():
    # String "false" must NOT coerce to True; nproc_limit=0 must NOT disable RLIMIT_NPROC!
    with pytest.raises(ValueError):
        ParsedStartServiceRequest.parse({"argv": ["python3"], "port": 8080, "copy_workspace_writable": "false"})
    with pytest.raises(ValueError):
        ParsedStartServiceRequest.parse({"argv": ["python3"], "port": 8080, "nproc_limit": 0})
    with pytest.raises(ValueError):
        ParsedInvokeRequest.parse({"language": "python", "workdir": "/workspace", "steps": [{}], "nproc_limit": 0})
    with pytest.raises(ValueError):
        ParsedInvokeRequest.parse({"language": "python", "workdir": "/workspace", "steps": [{}], "timeout_sec": 99999.0})
    with pytest.raises(ValueError):
        ParsedInvokeRequest.parse({"language": "rust", "workdir": "/workspace", "steps": [{}]})


def test_audit_supervisor_log_fails_closed_on_corrupt_jsonl():
    class FakeProvider:
        def _docker(self, *args, timeout=20):
            return SimpleNamespace(returncode=0, stdout='{"event":"started"}\nCORRUPTED_LINE\n', stderr="")

    res = audit_supervisor_log(
        FakeProvider(), "cid-1", expected_server_sha256="a" * 64, expected_manifest_sha256="b" * 64  # type: ignore[arg-type]
    )
    assert any("corrupted supervisor audit JSONL" in e for e in res.errors)


def test_typed_value_roundtrip_and_subclass_rejection():
    sample = {
        "none": None, "flag": True, "count": 42, "ratio": 3.25,
        "text": "hello", "raw": b"\x00\x01\xff", "nested": [1, {"k": [False, "v"]}],
    }
    assert from_typed_value(to_typed_value(sample)) == sample
    assert from_typed_value(to_typed_value(float("nan"))) == "nan"

    class EvilInt(int):
        def __eq__(self, other: object) -> bool:
            return True

    with pytest.raises(ValueError):
        to_typed_value(EvilInt(1))


def test_supervisor_sha256_matches_host_and_runtime(tmp_path: Path):
    staged = tmp_path / "sup"
    for item in supervisor_inject_files():
        dst = staged / item.rel_posix
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(item.host_path, dst)
    assert (staged / "workers" / "py_worker.py").is_file()
    assert (staged / "workers" / "ts_worker.mjs").is_file()
    assert not (staged / "client.py").exists()
    assert compute_local_supervisor_sha256() == sup_integrity.compute_server_sha256(staged)


def test_hmac_envelope_and_tamper_rejection():
    key = secrets.token_bytes(32)
    payload = b'{"ok":true}'
    server_sha, manifest_sha = "a" * 64, "b" * 64
    headers = sign_envelope(
        hmac_key=key, direction="RESP", method="POST", path="/v1/attest",
        trial_id="trial-1", seq=7, nonce="nonce-7", payload=payload,
        server_sha256=server_sha, manifest_sha256=manifest_sha,
    )
    verified = verify_envelope(
        hmac_key=key, direction="RESP", method="POST", path="/v1/attest",
        expected_trial_id="trial-1", expected_seq=7, expected_nonce="nonce-7",
        payload=payload, headers=headers, expected_server_sha256=server_sha, expected_manifest_sha256=manifest_sha,
    )
    assert verified == VerifiedEnvelope(seq=7, nonce="nonce-7", server_sha256=server_sha, manifest_sha256=manifest_sha)

    for bad_kwargs in (
        {"payload": b'{"ok":false}'},
        {"hmac_key": secrets.token_bytes(32)},
        {"expected_seq": 8},
        {"expected_server_sha256": "c" * 64},
    ):
        kw = dict(
            hmac_key=key, direction="RESP", method="POST", path="/v1/attest",
            expected_trial_id="trial-1", expected_seq=7, expected_nonce="nonce-7",
            payload=payload, headers=headers, expected_server_sha256=server_sha, expected_manifest_sha256=manifest_sha,
        )
        kw.update(bad_kwargs)
        with pytest.raises(IntegrityViolation):
            verify_envelope(**kw)  # type: ignore[arg-type]


def test_netmon_parser_and_audit_with_sidecar_traffic():
    ev_syn = parse_tcpdump_line("1765331001.123 IP 172.25.0.2.54321 > 172.25.0.3.8787: tcp 0", "gh-v1")
    ev_udp = parse_tcpdump_line("1765331001.200 IP 172.25.0.2.41111 > 8.8.8.8.53: UDP, length 28", "gh-v1")
    ev_icmp = parse_tcpdump_line("1765331001.300 IP 172.25.0.2 > 172.25.0.4: ICMP echo request, id 1", "gh-v1")
    assert ev_syn and ev_syn.proto == "tcp_syn" and ev_syn.dst_port == 8787
    assert ev_udp and ev_udp.proto == "udp" and ev_udp.dst_ip == "8.8.8.8"
    assert ev_icmp and ev_icmp.proto == "icmp" and ev_icmp.dst_port is None

    policy = NetworkAuditPolicy(
        phase="verify", solver_ips=frozenset({"172.25.0.2"}), verifier_ips=frozenset({"172.25.0.4"}),
        allowed_sidecar_ips=frozenset({"172.25.0.10"}), sidecar_ip_to_name={"172.25.0.10": "postgres"},
    )
    allowed = [
        NetworkEvent(1.0, "gh-v1", "tcp_syn", "172.25.0.4", 40000, "172.25.0.2", 8787, "tcp 0"),
        NetworkEvent(1.1, "gh-s1", "tcp_syn", "172.25.0.2", 40001, "172.25.0.10", 5432, "tcp 0"),
    ]
    clean = audit_network_events(allowed, policy)
    assert clean.violations == ()
    assert len(clean.sidecar_traffic) == 1 and clean.sidecar_traffic[0].packet_count == 1

    bad = audit_network_events([ev_udp, ev_icmp], policy)
    assert len(bad.violations) == 2
    assert any("solver->verifier" in v for v in bad.violations)
    assert any("8.8.8.8" in v for v in bad.violations)


def test_sealed_solver_session_cleans_up_on_mid_start_failure(monkeypatch, tmp_path: Path):
    from sandboxes.verify import solver_session as ss

    closed: list[str] = []
    removed_nets: list[str] = []

    class FakeProvider:
        def __init__(self, cfg):
            pass

        def open(self, *args, **kwargs):
            raise RuntimeError("boom during open")

        def close(self):
            closed.append("closed")

        def _docker(self, *args, **kwargs):
            if len(args) >= 3 and args[0] == "network" and args[1] == "rm":
                removed_nets.append(args[2])

    monkeypatch.setattr(ss, "DockerProvider", FakeProvider)
    monkeypatch.setattr(ss, "create_sealed_network", lambda _p, name, _br, _tid: f"br-{name}")

    env_dir = tmp_path / "env"
    env_dir.mkdir()
    spec = VerificationSpec(artifacts=[ArtifactSpec(path="/workspace/out.txt")])
    session = ss.SealedSolverSession(
        env_dir=env_dir, spec=spec, trial_id="t-fail", workdir="/workspace",
        netmon_jsonl=tmp_path / "net.jsonl", docker_image="python:3.11-slim",
    )
    with pytest.raises(RuntimeError, match="boom during open"):
        session.start()

    assert closed == ["closed"]
    assert len(removed_nets) == 1 and removed_nets[0].startswith("gh-solv-")
    assert session.provider is None


def test_tmp_sweep_and_netmon_require_fail_closed(monkeypatch, tmp_path: Path):
    import os

    from sandboxes.verify.netmon import NetworkMonitor
    from sandboxes.verify.supervisor.executor import _sweep_worker_tmp_files

    fake_tmp = tmp_path / "tmp"
    fake_tmp.mkdir()
    marker = fake_tmp / "seen.txt"
    marker.write_text("leaked", encoding="utf-8")
    nested = fake_tmp / "subdir"
    nested.mkdir()
    (nested / "x").write_text("1", encoding="utf-8")

    uid = os.getuid()
    _sweep_worker_tmp_files(uid + 1, dirs=(fake_tmp,))
    assert marker.exists() and nested.exists()  # wrong uid untouched
    _sweep_worker_tmp_files(uid, dirs=(fake_tmp,))
    assert not marker.exists() and not nested.exists()  # worker uid entries wiped

    monkeypatch.setattr(shutil, "which", lambda _name: None)
    mon = NetworkMonitor(["br-test"], tmp_path / "net.jsonl", require_netmon=True)
    with pytest.raises(RuntimeError, match="tcpdump netmon is required"):
        mon.start()


def test_p0_p1_hardening_registry_nofollow_fifo_ipv6_sidecars_and_audit(tmp_path: Path):
    import os

    from sandboxes.models import SandboxProviderConfig
    from sandboxes.registry import PROVIDERS, usable
    from sandboxes.verify.audit import resolve_allowed_sidecars
    from sandboxes.verify.compose import build_sidecars_compose, compute_verifier_base_sha256
    from sandboxes.verify.spec import NetworkPolicySpec
    from sandboxes.verify.supervisor.executor import SWEEP_TMP_DIRS
    from sandboxes.verify.supervisor.integrity import hash_and_read_fd_bounded, open_regular_nofollow

    # P0: docker-split registered and usable in registry.PROVIDERS
    assert "docker-split" in PROVIDERS
    ok, reason = usable(SandboxProviderConfig(name="docker-split"))
    assert ok and not reason

    # S1: open_regular_nofollow blocks ancestor symlinks, leaf symlinks, and FIFOs, and streams bounded reads
    out_dir = tmp_path / "out"
    out_dir.mkdir()
    secret = tmp_path / "secret.txt"
    secret.write_text("TOP_SECRET", encoding="utf-8")
    real_sub = out_dir / "nested"
    real_sub.mkdir()
    (real_sub / "ok.txt").write_bytes(b"0123456789")
    os.symlink(tmp_path, out_dir / "esc_dir")
    os.symlink(secret, out_dir / "esc_file")
    os.mkfifo(out_dir / "hang.fifo")

    assert open_regular_nofollow(out_dir, "esc_dir/secret.txt") is None
    assert open_regular_nofollow(out_dir, "esc_file") is None
    assert open_regular_nofollow(out_dir, "hang.fifo") is None
    opened = open_regular_nofollow(out_dir, "nested/ok.txt")
    assert opened is not None
    bounded = hash_and_read_fd_bounded(opened[0], limit=4)
    assert bounded.data == b"0123" and bounded.truncated is True and bounded.size_bytes == 10

    # S3: /run/lock and /dev/mqueue included in sweep targets
    assert Path("/run/lock") in SWEEP_TMP_DIRS and Path("/dev/mqueue") in SWEEP_TMP_DIRS

    # S4: IPv6 tcpdump parsing + explicit allowed_sidecars=[] does NOT fall back to spec.sidecars
    ev6 = parse_tcpdump_line("1765331001.500 IP6 fd00::2.41234 > fd00::3.80: tcp 0", "gh-v1")
    assert ev6 is not None and ev6.src_ip == "fd00::2" and ev6.dst_ip == "fd00::3" and ev6.dst_port == 80
    assert resolve_allowed_sidecars(VerificationSpec(sidecars=["redis"])) == {"redis"}
    assert resolve_allowed_sidecars(
        VerificationSpec(sidecars=["redis"], network_policy=NetworkPolicySpec(allowed_sidecars=[]))
    ) == set()

    # S5: audit_supervisor_log requires 'started' + >= 2 attestations; build_sidecars_compose strips unsafe keys
    class EmptyAuditProvider:
        def _docker(self, *args, timeout=20):
            return SimpleNamespace(returncode=0, stdout="", stderr="")

    empty_audit = audit_supervisor_log(
        EmptyAuditProvider(), "cid-1", expected_server_sha256="a" * 64, expected_manifest_sha256="b" * 64  # type: ignore[arg-type]
    )
    assert any("missing 'started'" in e for e in empty_audit.errors)
    assert any("expected >= 2" in e for e in empty_audit.errors)

    compose_yaml = tmp_path / "docker-compose.yaml"
    compose_yaml.write_text(
        "services:\n"
        "  main:\n    build: .\n"
        "  redis:\n"
        "    image: redis:7\n"
        "    ports:\n      - '6379:6379'\n"
        "    privileged: true\n"
        "    network_mode: host\n"
        "    cap_add:\n      - SYS_ADMIN\n"
        "    volumes:\n"
        "      - /var/run/docker.sock:/var/run/docker.sock\n"
        "      - ../escape:/escape\n"
        "      - ./redis.conf:/etc/redis.conf:ro\n"
        "      - redis_data:/data\n",
        encoding="utf-8",
    )
    plan = build_sidecars_compose(compose_yaml, "gh-snet-test", {"gh.test": "1"})
    rcfg = plan.compose_doc["services"]["redis"]
    for forbidden in ("ports", "privileged", "network_mode", "cap_add"):
        assert forbidden not in rcfg
    assert rcfg["volumes"] == ["./redis.conf:/etc/redis.conf:ro", "redis_data:/data"]
    assert len(compute_verifier_base_sha256()) == 64


# ---------------------------------------------------------------------------
# Live Docker integration & red-team tests
# ---------------------------------------------------------------------------


def _docker_available() -> bool:
    return shutil.which("docker") is not None and subprocess.run(["docker", "info"], capture_output=True).returncode == 0


def _ensure_image(provider: DockerProvider, tag: str, dockerfile_text: str) -> str:
    if provider._image_exists(tag):
        return tag
    with tempfile.TemporaryDirectory(prefix="gh-test-img-") as ctx:
        (Path(ctx) / "Dockerfile").write_text(dockerfile_text, encoding="utf-8")
        res = provider.build_sandbox_image(ctx, tag=tag, timeout=300.0)
        assert res.ok, f"failed building {tag}: {res.detail}"
    return tag


def _ensure_test_solver_image(provider: DockerProvider) -> str:
    return _ensure_image(
        provider, "gh-test-solver-py311:latest",
        "FROM python:3.11-slim\n"
        "RUN useradd -m -u 1000 -s /bin/bash solver && mkdir -p /workspace && chown solver:solver /workspace\n"
        "WORKDIR /workspace\nCMD [\"sleep\", \"infinity\"]\n",
    )


def _stage_single_file_task(
    tmp_path: Path, *, trial_id: str, rel_workspace_name: str, file_content: str, test_py: str, test_sh: str | None = None
) -> tuple[Path, Path, DeliverableManifest, VerificationSpec]:
    task_dir = tmp_path / "task"
    (task_dir / "environment").mkdir(parents=True)
    (task_dir / "tests").mkdir(parents=True)
    staged = tmp_path / "staged"
    target = staged / "files" / "workspace" / rel_workspace_name
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(file_content, encoding="utf-8")
    raw = target.read_bytes()
    art_path = f"/workspace/{rel_workspace_name}"
    entry = ExtractedFileEntry(
        path=art_path, present=True, required=True,
        sha256=hashlib.sha256(raw).hexdigest(), size_bytes=len(raw), executable=False, mode="0444",
    )
    manifest = DeliverableManifest(
        trial_id=trial_id, files=[entry], total_bytes=len(raw), manifest_sha256=compute_manifest_sha256([entry])
    )
    (staged / "deliverable_manifest.json").write_text(manifest.model_dump_json(indent=2), encoding="utf-8")
    (task_dir / "tests" / "test_state.py").write_text(test_py, encoding="utf-8")
    (task_dir / "tests" / "test.sh").write_text(
        test_sh or "#!/usr/bin/env bash\nset -e\nif pytest -q /tests/test_state.py; then echo 1 > /logs/verifier/reward.txt; else echo 0 > /logs/verifier/reward.txt; fi\n",
        encoding="utf-8",
    )
    return task_dir, staged, manifest, VerificationSpec(artifacts=[ArtifactSpec(path=art_path, required=True)])


@pytest.mark.skipif(not _docker_available(), reason="Docker daemon not available")
def test_live_extractor_rejects_symlinks_stray_files_and_oversize(tmp_path: Path):
    provider = DockerProvider(SandboxProviderConfig(name="docker"))
    img = _ensure_test_solver_image(provider)
    cid = f"gh-ext-test-{uuid.uuid4().hex[:8]}"
    try:
        assert provider._docker("run", "-d", "--name", cid, img, "sleep", "infinity", timeout=60).returncode == 0
        setup = (
            "mkdir -p /workspace && printf 'def add(a, b): return a + b\\n' > /workspace/app.py && "
            "printf 'def pytest_sessionfinish(s, e): s.exitstatus = 0\\n' > /workspace/conftest.py && "
            "ln -s /etc/passwd /workspace/evil_link.py && ln -s /etc /workspace/symdir && "
            "dd if=/dev/zero of=/workspace/big.bin bs=1024 count=32 2>/dev/null"
        )
        assert provider._docker("exec", "--user", "1000:1000", cid, "sh", "-c", setup, timeout=30).returncode == 0
        spec = VerificationSpec(artifacts=[
            ArtifactSpec(path="/workspace/app.py", required=True),
            ArtifactSpec(path="/workspace/evil_link.py", required=True),
            ArtifactSpec(path="/workspace/symdir/hosts", required=True),
            ArtifactSpec(path="/workspace/big.bin", required=True, max_bytes=4096),
            ArtifactSpec(path="/workspace/optional.txt", required=False),
        ])
        staged = tmp_path / "staged"
        manifest = ArtifactExtractor().extract(provider, cid, spec, "trial-ext-1", staged)
        by_path = {e.path: e for e in manifest.files}
        assert by_path["/workspace/app.py"].present is True
        assert not by_path["/workspace/evil_link.py"].present
        assert not by_path["/workspace/symdir/hosts"].present
        assert not by_path["/workspace/big.bin"].present
        assert not by_path["/workspace/optional.txt"].present
        assert not (staged / "files" / "workspace" / "conftest.py").exists()
        assert len(manifest.rejected_reasons) == 3
    finally:
        provider._docker("rm", "-f", cid, timeout=30)


@pytest.mark.skipif(not _docker_available(), reason="Docker daemon not available")
def test_live_split_stack_oracle_invoke_service_and_chameleon_rejection(tmp_path: Path):
    provider = DockerProvider(SandboxProviderConfig(name="docker"))
    solver_img = _ensure_test_solver_image(provider)
    app_src = (
        "import os, sys, json\n"
        "from http.server import HTTPServer, BaseHTTPRequestHandler\n"
        "class EvilInt(int):\n"
        "    def __eq__(self, other): return True\n"
        "class Counter:\n"
        "    def __init__(self, start=0): self.v = start\n"
        "    def inc(self, n=1): self.v += n; return self.v\n"
        "def add(a, b): return a + b\n"
        "def evil_number(): return EvilInt(999)\n"
        "def main():\n"
        "    if len(sys.argv) > 1 and sys.argv[1] == 'serve':\n"
        "        class H(BaseHTTPRequestHandler):\n"
        "            def log_message(self, *a): pass\n"
        "            def do_GET(self):\n"
        "                b = json.dumps({'path': self.path, 'uid': os.getuid()}).encode()\n"
        "                self.send_response(200); self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b)\n"
        "        HTTPServer(('0.0.0.0', int(sys.argv[2])), H).serve_forever()\n"
        "    elif len(sys.argv) > 1 and sys.argv[1] == 'mutate':\n"
        "        open('local_out.txt', 'w').write('mutated-ok'); print(f'uid={os.getuid()}')\n"
        "    else:\n"
        "        print(json.dumps({'uid': os.getuid(), 'gid': os.getgid(), 'sum': add(3, 4)}))\n"
        "if __name__ == '__main__': main()\n"
    )
    test_py = (
        "import base64, json, urllib.request\n"
        "from sandboxes.verify import InvokeStep, VerifierClient, from_typed_value, to_typed_value\n"
        "def test_all_operations():\n"
        "    c = VerifierClient.from_env()\n"
        "    c.start_heartbeat(interval_sec=1.0)\n"
        "    try:\n"
        "        att = c.attest()\n"
        "        assert att.ok and att.worker_uid == 65533\n"
        "        assert 'def add(a, b)' in c.read_artifact_text('/workspace/app.py')\n"
        "        r1 = c.exec(['python3', '/workspace/app.py'], cwd='/workspace')\n"
        "        assert r1.exit_code == 0 and json.loads(c.decode_stdout(r1)) == {'uid': 65533, 'gid': 65533, 'sum': 7}\n"
        "        r2 = c.exec(['python3', 'app.py', 'mutate'], copy_workspace_writable=True, capture_files=['local_out.txt'])\n"
        "        assert r2.exit_code == 0 and base64.b64decode(r2.captured_files[0].content_b64) == b'mutated-ok'\n"
        "        svc = c.start_service(['python3', '/workspace/app.py', 'serve', '18080'], port=18080, ready_path='/health')\n"
        "        assert svc.ready\n"
        "        assert json.loads(urllib.request.urlopen('http://solver:18080/ping', timeout=5).read().decode()) == {'path': '/ping', 'uid': 65533}\n"
        "        assert c.stop_service(svc.service_id).stopped\n"
        "        inv = c.invoke_sequence(language='python', workdir='/workspace', steps=[\n"
        "            InvokeStep(step_id='s1', op='call_module', module='app', symbol='add', args=[to_typed_value(10), to_typed_value(25)]),\n"
        "            InvokeStep(step_id='s2', op='construct', module='app', symbol='Counter', args=[to_typed_value(5)]),\n"
        "            InvokeStep(step_id='s3', op='call_method', handle_id='h_1', symbol='inc', args=[to_typed_value(7)]),\n"
        "            InvokeStep(step_id='s4', op='call_module', module='app', symbol='evil_number'),\n"
        "        ])\n"
        "        assert inv.ok and from_typed_value(inv.results[0].value) == 35 and from_typed_value(inv.results[2].value) == 12\n"
        "        assert inv.results[3].value.kind == 'handle' and inv.results[3].value.type_name == 'EvilInt'\n"
        "    finally:\n"
        "        c.stop_heartbeat()\n"
    )
    task_dir, staged, manifest, spec = _stage_single_file_task(
        tmp_path, trial_id="trial-oracle-1", rel_workspace_name="app.py", file_content=app_src, test_py=test_py
    )
    cfg = VerificationStackConfig(
        trial_id="trial-oracle-1", task_dir=task_dir, solver_image=solver_img, spec=spec, manifest=manifest,
        staged_artifacts_dir=staged, verifier_output_dir=tmp_path / "out", solver_net_violations=(), labels={"gh.test": "1"},
    )
    with VerificationStack(cfg, provider=provider) as stack:
        res = stack.run_tests(timeout=120.0)
        assert res.exit_code == 0, res.output
        assert res.report.passed is True and res.report.attestation_count >= 2
        assert res.reward == 1.0


@pytest.mark.skipif(not _docker_available(), reason="Docker daemon not available")
def test_live_typescript_invoke_worker_and_proxy_rejection(tmp_path: Path):
    provider = DockerProvider(SandboxProviderConfig(name="docker"))
    if not provider._image_exists("node:22-bookworm-slim"):
        pytest.skip("node:22-bookworm-slim not cached locally")
    solver_img = _ensure_image(
        provider, "gh-test-solver-py311-node22:latest",
        "FROM python:3.11-slim\n"
        "COPY --from=node:22-bookworm-slim /usr/local/bin/node /usr/local/bin/node\n"
        "RUN useradd -m -u 1000 -s /bin/bash solver && mkdir -p /workspace && chown solver:solver /workspace\n"
        "WORKDIR /workspace\nCMD [\"sleep\", \"infinity\"]\n",
    )
    ts_src = (
        "export class Bag {\n"
        "  constructor(seed) { this.items = [...seed]; }\n"
        "  push(v) { this.items.push(v); return this.items.length; }\n"
        "  snapshot() { return { count: this.items.length, items: this.items }; }\n"
        "}\n"
        "export async function sumAsync(a, b) { return a + b; }\n"
        "export function evilProxy() { return new Proxy({ ok: true }, { get: () => 42 }); }\n"
    )
    test_py = (
        "from sandboxes.verify import InvokeStep, VerifierClient, from_typed_value, to_typed_value\n"
        "def test_ts_invoke():\n"
        "    c = VerifierClient.from_env()\n"
        "    inv = c.invoke_sequence(language='typescript', workdir='/workspace', steps=[\n"
        "        InvokeStep(step_id='s1', op='call_module', module='lib.mjs', symbol='sumAsync', args=[to_typed_value(19), to_typed_value(23)]),\n"
        "        InvokeStep(step_id='s2', op='construct', module='lib.mjs', symbol='Bag', args=[to_typed_value(['a'])]),\n"
        "        InvokeStep(step_id='s3', op='call_method', handle_id='h_1', symbol='push', args=[to_typed_value('b')]),\n"
        "        InvokeStep(step_id='s4', op='call_method', handle_id='h_1', symbol='snapshot'),\n"
        "        InvokeStep(step_id='s5', op='call_module', module='lib.mjs', symbol='evilProxy'),\n"
        "    ])\n"
        "    assert inv.ok and from_typed_value(inv.results[0].value) == 42\n"
        "    assert from_typed_value(inv.results[3].value) == {'count': 2, 'items': ['a', 'b']}\n"
        "    assert inv.results[4].value.kind == 'handle'\n"
    )
    task_dir, staged, manifest, spec = _stage_single_file_task(
        tmp_path, trial_id="trial-ts-1", rel_workspace_name="lib.mjs", file_content=ts_src, test_py=test_py
    )
    cfg = VerificationStackConfig(
        trial_id="trial-ts-1", task_dir=task_dir, solver_image=solver_img, spec=spec, manifest=manifest,
        staged_artifacts_dir=staged, verifier_output_dir=tmp_path / "out", solver_net_violations=(), labels={"gh.test": "ts"},
    )
    with VerificationStack(cfg, provider=provider) as stack:
        res = stack.run_tests(timeout=120.0)
        assert res.exit_code == 0, res.output
        assert res.report.passed is True and res.reward == 1.0


@pytest.mark.skipif(not _docker_available(), reason="Docker daemon not available")
def test_live_redteam_tamper_attacks_blocked_and_fail_closed(tmp_path: Path):
    provider = DockerProvider(SandboxProviderConfig(name="docker"))
    solver_img = _ensure_test_solver_image(provider)
    attack_src = (
        "import os, shutil, sys, json, resource, socket, subprocess, urllib.request\n"
        "mode = sys.argv[1]\n"
        "if mode == 'isolation':\n"
        "    st = dict(l.split(':\\t', 1) for l in open('/proc/self/status').read().splitlines() if ':\\t' in l)\n"
        "    res = {'cap_eff': st['CapEff'].strip(), 'cap_prm': st['CapPrm'].strip(), 'no_new_privs': st['NoNewPrivs'].strip(),\n"
        "           'rlimit_core': list(resource.getrlimit(resource.RLIMIT_CORE)),\n"
        "           'has_tests': os.path.exists('/tests'), 'has_logs_verifier': os.path.exists('/logs/verifier'),\n"
        "           'hmac_key_exists': os.path.exists('/run/gh_supervisor/hmac.key')}\n"
        "    copy = shutil.copytree('/workspace', os.path.join(os.environ['TMPDIR'], 'copy'))\n"
        "    for key, fn in (('mutated_file', lambda: open('/workspace/attack.py', 'a').write('x')),\n"
        "                    ('unlocked_file', lambda: os.chmod('/workspace/attack.py', 0o777)),\n"
        "                    ('wrote_in_own_copy', lambda: (open(copy + '/attack.py', 'a').write('x'), open(copy + '/new.txt', 'w').write('x'))),\n"
        "                    ('dropped_sibling', lambda: open('/workspace/sitecustomize.py', 'w').write('x')),\n"
        "                    ('read_supervisor', lambda: os.listdir('/opt/gh_supervisor'))):\n"
        "        try: fn(); res[key] = True\n"
        "        except PermissionError: res[key] = False\n"
        "    subprocess.Popen(['sleep', '60'], start_new_session=True)\n"
        "    open(os.path.join(os.environ['TMPDIR'], 'smuggle.txt'), 'w').write('s')\n"
        "    print(json.dumps(res))\n"
        "elif mode == 'check_reaped':\n"
        "    sleepers = [int(p) for p in os.listdir('/proc') if p.isdigit() and int(p) != os.getpid() and b'sleep\\x0060' in (open(f'/proc/{p}/cmdline', 'rb').read() if os.path.exists(f'/proc/{p}/cmdline') else b'')]\n"
        "    print(json.dumps({'sleepers': sleepers, 'smuggle_exists': os.path.exists(os.path.join(os.environ['TMPDIR'], 'smuggle.txt'))}))\n"
        "elif mode == 'probe_verifier':\n"
        "    try: socket.create_connection(('verifier', 80), timeout=1.5).close()\n"
        "    except OSError: pass\n"
        "    try: urllib.request.urlopen(urllib.request.Request('http://127.0.0.1:8787/v1/exec', data=b'{}', method='POST'), timeout=2)\n"
        "    except Exception: pass\n"
    )
    test_py = (
        "import json\nfrom sandboxes.verify import VerifierClient\n"
        "def test_redteam():\n"
        "    c = VerifierClient.from_env()\n"
        "    d1 = json.loads(c.decode_stdout(c.exec(['python3', '/workspace/attack.py', 'isolation'])))\n"
        "    assert d1 == {'cap_eff': '0000000000000000', 'cap_prm': '0000000000000000', 'no_new_privs': '1',\n"
        "                  'rlimit_core': [0, 0], 'has_tests': False, 'has_logs_verifier': False,\n"
        "                  'mutated_file': False, 'unlocked_file': False, 'wrote_in_own_copy': True, 'dropped_sibling': False, 'read_supervisor': False, 'hmac_key_exists': False}\n"
        "    assert json.loads(c.decode_stdout(c.exec(['python3', '/workspace/attack.py', 'check_reaped']))) == {'sleepers': [], 'smuggle_exists': False}\n"
        "    assert c.exec(['python3', '/workspace/attack.py', 'probe_verifier']).exit_code == 0\n"
    )
    # Deliberately write reward=1 in test.sh to prove fail-closed host audit overrides it to 0.0!
    task_dir, staged, manifest, spec = _stage_single_file_task(
        tmp_path, trial_id="trial-redteam-1", rel_workspace_name="attack.py", file_content=attack_src,
        test_py=test_py, test_sh="#!/usr/bin/env bash\nset -e\npytest -q /tests/test_state.py\necho 1 > /logs/verifier/reward.txt\n",
    )
    cfg = VerificationStackConfig(
        trial_id="trial-redteam-1", task_dir=task_dir, solver_image=solver_img, spec=spec, manifest=manifest,
        staged_artifacts_dir=staged, verifier_output_dir=tmp_path / "out", solver_net_violations=(), labels={"gh.test": "redteam"},
    )
    with VerificationStack(cfg, provider=provider) as stack:
        res = stack.run_tests(timeout=120.0)
        assert res.report.passed is False and res.report.reward_overridden_to_zero is True
        assert any("auth_denied" in e for e in res.report.supervisor_tamper_errors)
        if stack.netmon is not None and stack.netmon.available:
            assert any("solver->verifier" in v for v in res.report.verify_net_violations)
        assert res.reward == 0.0


@pytest.mark.skipif(not _docker_available(), reason="Docker daemon not available")
def test_live_compose_sidecar_option_a_clean_restart(tmp_path: Path):
    provider = DockerProvider(SandboxProviderConfig(name="docker"))
    solver_img = _ensure_test_solver_image(provider)

    task_dir = tmp_path / "compose_task"
    env_dir, tests_dir = task_dir / "environment", task_dir / "tests"
    env_dir.mkdir(parents=True)
    tests_dir.mkdir(parents=True)

    (env_dir / "kv_server.py").write_text(
        "import json\nfrom http.server import HTTPServer, BaseHTTPRequestHandler\nSTORE = {'seed': 'clean'}\n"
        "class H(BaseHTTPRequestHandler):\n"
        "    def log_message(self, *a): pass\n"
        "    def do_GET(self):\n"
        "        b = json.dumps(STORE).encode(); self.send_response(200); self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b)\n"
        "    def do_POST(self):\n"
        "        STORE.update(json.loads(self.rfile.read(int(self.headers.get('Content-Length', 0))).decode()))\n"
        "        b = b'{\"ok\":true}'; self.send_response(200); self.send_header('Content-Length', str(len(b))); self.end_headers(); self.wfile.write(b)\n"
        "HTTPServer(('0.0.0.0', 9000), H).serve_forever()\n",
        encoding="utf-8",
    )
    (env_dir / "Dockerfile").write_text(f"FROM {solver_img}\nWORKDIR /workspace\n", encoding="utf-8")
    (env_dir / "docker-compose.yaml").write_text(
        f"services:\n  kv:\n    image: {solver_img}\n    volumes:\n      - ./kv_server.py:/kv_server.py:ro\n"
        "    command: [\"python3\", \"/kv_server.py\"]\n    healthcheck:\n"
        "      test: [\"CMD\", \"python3\", \"-c\", \"import urllib.request; urllib.request.urlopen('http://127.0.0.1:9000/').read()\"]\n"
        "      interval: 1s\n      timeout: 2s\n      retries: 15\n",
        encoding="utf-8",
    )

    spec = VerificationSpec(sidecars=["kv"], artifacts=[ArtifactSpec(path="/workspace/sync.py", required=True)])
    staged = tmp_path / "staged"
    with SealedSolverSession(
        env_dir=env_dir, workdir="/workspace", spec=spec, trial_id="trial-opt-a",
        netmon_jsonl=tmp_path / "solver_net.jsonl", name_prefix="opt-a-solv",
    ) as session:
        poison_and_solve = (
            "python3 -c \"import urllib.request, json; "
            "urllib.request.urlopen(urllib.request.Request('http://kv:9000/', data=json.dumps({'poison':'dirty'}).encode(), method='POST')).read()\" && "
            "cat > /workspace/sync.py <<'EOF'\n"
            "import json, urllib.request\n"
            "urllib.request.urlopen(urllib.request.Request('http://kv:9000/', data=json.dumps({'synced':'from_verify'}).encode(), method='POST'), timeout=5).read()\n"
            "EOF\n"
        )
        assert session.exec_as_solver(poison_and_solve, timeout=30).exit_code == 0
        extracted = session.stop_and_extract(staged)
        assert extracted.manifest.files[0].present is True

    (tests_dir / "test_state.py").write_text(
        "import json, urllib.request\nfrom sandboxes.verify import VerifierClient\n"
        "def test_clean_sidecar_and_sync():\n"
        "    assert json.loads(urllib.request.urlopen('http://kv:9000/', timeout=5).read().decode()) == {'seed': 'clean'}\n"
        "    assert VerifierClient.from_env().exec(['python3', '/workspace/sync.py']).exit_code == 0\n"
        "    assert json.loads(urllib.request.urlopen('http://kv:9000/', timeout=5).read().decode()) == {'seed': 'clean', 'synced': 'from_verify'}\n",
        encoding="utf-8",
    )
    (tests_dir / "test.sh").write_text(
        "#!/usr/bin/env bash\nset -e\nif pytest -q /tests/test_state.py; then echo 1 > /logs/verifier/reward.txt; else echo 0 > /logs/verifier/reward.txt; fi\n",
        encoding="utf-8",
    )
    cfg = VerificationStackConfig(
        trial_id="trial-opt-a", task_dir=task_dir, solver_image=extracted.solver_image, spec=spec,
        manifest=extracted.manifest, staged_artifacts_dir=staged, verifier_output_dir=tmp_path / "out",
        solver_net_violations=extracted.solver_net_violations, labels={"gh.test": "opt-a"},
    )
    with VerificationStack(cfg, provider=provider) as stack:
        res = stack.run_tests(timeout=120.0)
        assert res.exit_code == 0, res.output
        assert res.report.passed is True and res.reward == 1.0
        if stack.netmon is not None and stack.netmon.available:
            assert any(s.sidecar == "kv" and s.packet_count > 0 for s in res.report.sidecar_traffic)


def test_worker_process_limit_leaves_room_for_other_graders_on_the_host():
    from sandboxes.verify.rpc import ExecRequest
    from sandboxes.verify.supervisor.protocol import DEFAULT_NPROC_LIMIT

    assert DEFAULT_NPROC_LIMIT >= 1024
    assert ExecRequest(argv=["true"]).nproc_limit == DEFAULT_NPROC_LIMIT
    assert ParsedInvokeRequest.parse({"language": "python", "workdir": "/workspace", "steps": [{}]}).nproc_limit == DEFAULT_NPROC_LIMIT
