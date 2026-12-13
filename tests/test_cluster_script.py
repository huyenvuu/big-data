"""k8s/cluster.sh up: the checks it makes before it touches anything.

KIND=false makes the script stop at `kind create cluster`, after the checks, without Docker.
"""
import os
import stat
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]


def up(*args):
    env = dict(os.environ, KIND="false", PATH=os.environ["PATH"])
    return subprocess.run(["bash", "k8s/cluster.sh", "up", *map(str, args)], cwd=REPO, env=env,
                          capture_output=True, text=True, timeout=60)


@pytest.fixture
def master(tmp_path):
    (tmp_path / "master" / "flights").mkdir(parents=True)
    return tmp_path / "master"


def mode(path):
    return stat.S_IMODE(path.stat().st_mode)


def test_a_new_shared_folder_is_opened_to_the_pods(master, tmp_path):
    shared = tmp_path / "shared"
    up(master, shared)
    assert mode(shared) == 0o1777
    assert (shared / ".aero-shared").exists()


def test_a_folder_with_files_of_its_own_is_refused(master, tmp_path):
    shared = tmp_path / "project"
    shared.mkdir(mode=0o755)
    (shared / "notes.txt").write_text("mine")
    result = up(master, shared)
    assert result.returncode != 0
    assert "not empty" in result.stderr
    assert mode(shared) == 0o755


def test_a_folder_the_cluster_used_before_is_accepted(master, tmp_path):
    shared = tmp_path / "shared"
    (shared / "spark-events").mkdir(parents=True)
    (shared / "stream").mkdir()
    up(master, shared)
    assert mode(shared) == 0o1777


def test_a_holdout_folder_without_flights_is_refused(master, tmp_path):
    result = up(master, tmp_path / "shared", tmp_path / "missing-holdout")
    assert result.returncode != 0
    assert "flights/" in result.stderr
    assert not (tmp_path / "shared").exists()


def doctor(tmp_path, instances, watches, kube_system=""):
    """Run `cluster.sh doctor` with a fake sysctl and kubectl first on PATH."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fakes = {
        "sysctl": f'case "$2" in fs.inotify.max_user_instances) echo {instances};; *) echo {watches};; esac',
        "kubectl": f"printf '%s' '{kube_system}'",
    }
    for name, body in fakes.items():
        path = bin_dir / name
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)
    env = dict(os.environ, KIND="false", PATH=f"{bin_dir}:{os.environ['PATH']}")
    return subprocess.run(["bash", "k8s/cluster.sh", "doctor"], cwd=REPO, env=env,
                          capture_output=True, text=True, timeout=60)


def test_doctor_names_the_inotify_limit_after_a_reboot(tmp_path):
    # the defaults a reboot restores: kube-proxy then crashes with "too many open files"
    result = doctor(tmp_path, 128, 65536)
    assert result.returncode == 1
    assert "sudo sysctl fs.inotify.max_user_instances=512 fs.inotify.max_user_watches=524288" in result.stderr
    assert "/etc/sysctl.d/" in result.stderr


def test_doctor_lists_crashing_system_pods(tmp_path):
    pods = "kube-proxy-7x4vz   0/1   CrashLoopBackOff   30   17h\ncoredns-1   1/1   Running   3   17h\n"
    result = doctor(tmp_path, 512, 524288, pods)
    assert result.returncode == 1
    assert "kube-proxy-7x4vz" in result.stderr and "coredns-1" not in result.stderr


def test_doctor_passes_on_a_healthy_host(tmp_path):
    result = doctor(tmp_path, 512, 524288, "coredns-1   1/1   Running   3   17h\n")
    assert result.returncode == 0, result.stderr


def rerun_up(tmp_path, master, metrics_server_exists):
    """`cluster.sh up` on a cluster that exists, with fake kind, docker and kubectl that log their calls."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    get_metrics = "exit 0" if metrics_server_exists else "exit 1"
    fakes = {
        "kind": f'echo "kind $*" >> {log}; case "$*" in "get clusters") echo aero;; "get nodes"*) echo aero-worker;; esac',
        "docker": f'echo "docker $*" >> {log}',
        "kubectl": f'echo "kubectl $*" >> {log}; case "$*" in *"get deployment metrics-server"*) {get_metrics};; esac',
    }
    for name, body in fakes.items():
        path = bin_dir / name
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)
    env = dict(os.environ, KIND="kind", PATH=f"{bin_dir}:{os.environ['PATH']}")
    result = subprocess.run(["bash", "k8s/cluster.sh", "up", str(master), str(tmp_path / "shared")], cwd=REPO,
                            env=env, capture_output=True, text=True, timeout=60)
    return result, log.read_text()


def test_a_rerun_leaves_an_installed_metrics_server_alone(master, tmp_path):
    # a rerun without Internet must not fail on the GitHub URL, nor add --kubelet-insecure-tls again
    result, calls = rerun_up(tmp_path, master, metrics_server_exists=True)
    assert result.returncode == 0, result.stderr
    assert "metrics-server/releases" not in calls
    assert "kubelet-insecure-tls" not in calls


def test_a_new_cluster_gets_the_metrics_server(master, tmp_path):
    result, calls = rerun_up(tmp_path, master, metrics_server_exists=False)
    assert result.returncode == 0, result.stderr
    assert "metrics-server/releases" in calls and "kubelet-insecure-tls" in calls
