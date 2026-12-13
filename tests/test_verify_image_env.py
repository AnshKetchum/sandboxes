"""Test commands see what the task's image sets for its programs, and nothing that belongs to the verifier, the cluster or a home folder."""

from sandboxes.verify.supervisor.executor import get_image_env


def test_only_the_images_own_variables_reach_a_test_command():
    kept = {"GOPATH": "/go", "PYTHONPATH": "/workspace/src", "JAVA_HOME": "/usr/lib/jvm/java-17", "GOFLAGS": "-mod=vendor", "PGPORT": "5432"}
    dropped = {
        "PATH": "/evil", "HOME": "/home/solver", "GH_VERIFY_HMAC_KEY": "x", "KUBERNETES_SERVICE_HOST": "10.0.0.1", "DB_PORT_5432_TCP": "tcp://x",
        "OPENROUTER_API_KEY": "x", "AWS_SECRET_ACCESS": "x", "PGPASSWORD": "x", "LD_PRELOAD": "/x.so", "GOCACHE": "/home/solver/.cache/go-build",
        "CARGO_HOME": "/root/.cargo", "HOSTNAME": "pod", "LANG": "C",
    }
    assert get_image_env({**kept, **dropped}) == kept
