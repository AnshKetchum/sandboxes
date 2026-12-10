# Split-Container Verification Runtime (`sandboxes.verify`)

`sandboxes.verify` provides a tamper-resistant, two-container verification runtime shared by Greenhouse, Euphoria, Harbor, and Petunia Rubric.

## Why Split-Container Verification

In-container verification runs `pytest` inside the same container where the solver had write access (and often `root`). Even with a single-container clean room, running verifier code inside the solver image exposes `pytest`, `reward.txt`, stdlib/site-packages, and sidecar state to tampering.

`sandboxes.verify` eliminates this structurally:
1. **Non-root solver phase (`solver_session.py`):** Solver runs as non-root `solver_user` with `--cap-drop=ALL` (plus only `CHOWN, DAC_OVERRIDE, FOWNER, SETUID, SETGID` needed for root setup/user-switch), `no-new-privileges`, and `--internal` networking.
2. **Host-side fixed-file extraction (`extractor.py`):** After stopping the solver container, `ArtifactExtractor` copies out **only** the exact regular files listed in `[[verification.artifacts]]` (rejecting symlinks, ancestor-dir symlinks, directories, globs, FIFOs/devices, `.pyc`/`.pth`, system roots, and oversized files) and writes `deliverable_manifest.json`.
3. **Teardown:** The solver container and any solver-phase Compose sidecars are destroyed completely.
4. **Fresh verification stack (`stack.py`, `compose.py`, `netmon.py`):**
   - Boots a fresh solver image + fresh Compose sidecars on a new `--internal` Docker network.
   - Injects extracted deliverables as `root:root` read-only (`0444`/`0555`).
   - Runs the Supervisor (`supervisor/server.py`) with `PR_SET_DUMPABLE=0` and an unlinked ephemeral HMAC-SHA256 v1 key.
   - Attaches host `tcpdump` (`netmon.py`) to the verification bridge.
5. **Separate verifier container (`Dockerfile.verifier_base`):**
   - Runs `gh-verifier-base:latest` with `/tests` copied into the isolated verifier container (`chmod a+rX`), `/logs/verifier` writable for pytest/CTRF/reward output, `--cap-drop=ALL`, and zero open ports.
   - Tests communicate exclusively over signed HTTP RPC (`client.py:VerifierClient`) to `http://solver:8787`.
6. **Per-call worker isolation (`supervisor/executor.py`, `workers/py_worker.py`, `workers/ts_worker.mjs`):**
   - Executes solver commands/invocations as `UID 65533` under `env -i`, `python3 -I`, `RLIMIT_CORE=0`, `RLIMIT_NPROC`, inside root-owned `req_dir`/`meta/` (`0711`) with `O_NOFOLLOW` bounded captures and inherited pipe-FD `invoke_result`.
   - Verifies pre- and post-call SHA-256 of Supervisor code and every deliverable, atomically kills stray UID 65533 processes (`kill(-1, SIGKILL)`), and sweeps UID 65533 entries from `/tmp` (excluding `/tmp/gh_work`), `/var/tmp`, `/dev/shm`, `/run/lock`, `/var/lock`, `/dev/mqueue`, discovered `0o002` directories, and SysV IPC segments between calls.
   - `py_worker.py` and `ts_worker.mjs` snapshot stdlib functions before importing solver code and serialize only exact primitives/containers (`type(obj) is ...` / `util.types.isProxy`), assigning opaque handles `"h_1"`, `"h_2"`, ... to objects.
7. **Fail-closed audit (`audit.py`):** Any manifest, HMAC, attestation, or `netmon` packet violation forces `reward.txt = 0.0`.

## Setup

### 1. Build `gh-verifier-base:latest`

```bash
cd /root/ansh/sandboxes
docker build -f sandboxes/verify/Dockerfile.verifier_base -t gh-verifier-base:latest .
```

### 2. Enable Fail-Closed Network Auditing in Production

```bash
export GH_VERIFY_REQUIRE_NETMON=1
```

Requires `tcpdump` on the Docker host. When set, missing/failed packet capture aborts verification fail-closed rather than silently continuing without packet inspection.

### 3. Run with Harbor / Petunia Rubric

```bash
GH_VERIFY_REQUIRE_NETMON=1 petunia rubric /path/to/tasks \
  --out /path/to/out \
  --harbor-env sandboxes.verify.harbor_env:SplitVerifierHarborEnvironment
```

## Module Map (`sandboxes/verify/`)

| Module | Responsibility |
|---|---|
| `spec.py` | Strict Pydantic v2 (`extra="forbid"`) schemas: `VerificationSpec`, `ArtifactSpec`, `NetworkPolicySpec`, `DeliverableManifest`, `IntegrityReport`, `load_verification_spec` |
| `signing.py` | Ephemeral HMAC-SHA256 v1 request/response signing, canonical envelopes, nonce replay defense |
| `values.py` | Strictly typed cross-container value serialization (`TypedValue`, `HandleRef`, `MapEntry`, `to_typed_value`, `from_typed_value`) |
| `rpc.py` | Typed RPC request/response models (`ExecRequest`, `InvokeSequenceRequest`, `StartServiceRequest`, `ReadArtifactRequest`, `InputFile`, `OutputFileCapture`) |
| `client.py` | Verifier-side `VerifierClient` (`exec`, `invoke_sequence`, `start_service`, `stop_service`, `read_artifact`, `read_artifact_bytes`, `read_artifact_text`, `attest`) |
| `docker_stat.py` | Host-side stopped-container path inspection (symlink/ancestor-dir/regular-file checks) |
| `extractor.py` | `ArtifactExtractor`: deterministic fixed-file host extraction + `deliverable_manifest.json` |
| `solver_session.py` | Non-root hardened solver container/Compose session lifecycle |
| `compose.py` | Compose YAML parsing, sidecar sanitization, fresh verification-sidecar bring-up |
| `netmon.py` | Host `tcpdump` bridge monitor + unauthorized-packet detector (`GH_VERIFY_REQUIRE_NETMON=1`) |
| `stack.py` | `VerificationStack`: fresh solver + Supervisor + sidecars + verifier + `netmon` orchestrator |
| `audit.py` | `IntegrityReport` assembly and fail-closed `reward.txt` enforcement |
| `harbor_env.py` | `SplitVerifierHarborEnvironment`: drop-in Harbor `BaseEnvironment` for Euphoria & Petunia Rubric |
| `supervisor/` | In-container root Supervisor (`server.py`, `auth.py`, `executor.py`, `integrity.py`, `services.py`, `wire.py`, `workers/py_worker.py`, `workers/ts_worker.mjs`) |

## `VerifierClient` Quick Reference

```python
from sandboxes.verify import (
    InputFile,
    InvokeStep,
    VerifierClient,
    from_typed_value,
    to_typed_value,
)
from sandboxes.verify.values import HandleRef, MapEntry

client = VerifierClient.from_env()

# 1. Execute CLI / script as UID 65533
res = client.exec(
    ["/bin/sh", "-c", 'python3 -I /workspace/app.py "$GH_INPUT_DIR/in.txt" "$GH_OUTPUT_DIR/out.txt"'],
    cwd="/workspace",
    input_files=[InputFile.from_text("in.txt", "data")],
    capture_files=["out.txt"],
)
assert res.exit_code == 0, res.stderr
assert res.captured_files[0].text() == "expected"

# 2. Invoke Python/TypeScript API in ephemeral worker (handles are h_1, h_2, ...)
seq = client.invoke_sequence(
    language="python",
    workdir="/workspace",
    steps=[
        InvokeStep(step_id="c", op="construct", module="mylib", symbol="Engine",
                   args=[to_typed_value(42)]),
        InvokeStep(step_id="r", op="call_method", handle_id="h_1", symbol="run"),
    ],
)
assert seq.ok
assert from_typed_value(seq.results[1].value) == "ok"

# 3. Start/stop HTTP service inside solver container
import httpx
svc = client.start_service(["python3", "-I", "/workspace/srv.py"], port=8000, cwd="/workspace", ready_path="/health")
resp = httpx.get("http://solver:8000/status", timeout=10.0)
assert resp.status_code == 200
client.stop_service(svc.service_id)

# 4. Read declared deliverable bytes/text
cfg = client.read_artifact_text("/workspace/config.yaml")
```

## Checks

```bash
# Unit + live Docker split-verifier suite
pytest tests/test_split_verifier.py tests/test_clean_room.py tests/test_docker_provider.py tests/test_harbor_docker.py
```
