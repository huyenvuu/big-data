"""k8s/hdfs.sh up: how the Hadoop image reaches the workers, with fake kind, docker and kubectl on PATH."""
import os
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
WORKERS = ("aero-worker", "aero-worker2", "aero-worker3")


def up(tmp_path, has_image=()):
    """`hdfs.sh up`; the workers in `has_image` already hold apache/hadoop:3.3.6."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    has = " ".join(has_image)
    fakes = {
        "kind": f'echo "kind $*" >> {log}; echo aero-control-plane; ' + "; ".join(f"echo {w}" for w in WORKERS),
        "docker": f'echo "docker $*" >> {log}; case "$*" in '
                  '"save --help") echo "      --platform strings   Save only the given platform(s)";; '
                  '"version --format"*) echo linux/amd64;; '
                  f'"exec "*" crictl inspecti"*) for w in {has}; do [ "$2" = "$w" ] && echo sha256:hadoop; done;; '
                  "esac",
        # what `status` greps for at the end: a report and a healthy file system
        "kubectl": f'echo "kubectl $*" >> {log}; case "$*" in *dfsadmin*) echo "Live datanodes (3):";; '
                   '*fsck*) echo "The filesystem under path /history is HEALTHY";; esac',
    }
    for name, body in fakes.items():
        path = bin_dir / name
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)
    env = dict(os.environ, KIND="kind", PATH=f"{bin_dir}:{os.environ['PATH']}")
    result = subprocess.run(["bash", "k8s/hdfs.sh", "up"], cwd=REPO, env=env, capture_output=True, text=True, timeout=60)
    return result, log.read_text()


def test_the_image_is_streamed_into_each_worker_without_a_temp_file(tmp_path):
    # kind load writes the whole image to a temp file on the host disk first
    result, calls = up(tmp_path)
    assert result.returncode == 0, result.stderr
    assert "kind load" not in calls
    assert "docker save --platform linux/amd64 apache/hadoop:3.3.6" in calls
    for worker in WORKERS:
        assert f"docker exec -i {worker} ctr --namespace=k8s.io images import" in calls
    assert "docker exec -i aero-control-plane" not in calls  # only the workers run pods


def test_only_workers_without_the_pinned_image_get_it(tmp_path):
    result, calls = up(tmp_path, has_image=("aero-worker", "aero-worker3"))
    assert result.returncode == 0, result.stderr
    assert "docker exec -i aero-worker2 ctr" in calls
    assert "docker exec -i aero-worker ctr" not in calls and "docker exec -i aero-worker3 ctr" not in calls


def test_a_rerun_with_the_image_everywhere_loads_nothing(tmp_path):
    result, calls = up(tmp_path, has_image=WORKERS)
    assert result.returncode == 0, result.stderr
    assert "docker save" not in calls
    assert "on every worker" in result.stdout
