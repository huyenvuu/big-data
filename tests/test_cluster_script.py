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


def doctor(tmp_path, instances, watches, kube_system="", kubectl=None):
    """Run `cluster.sh doctor` with a fake sysctl and kubectl first on PATH."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fakes = {
        "sysctl": f'case "$2" in fs.inotify.max_user_instances) echo {instances};; *) echo {watches};; esac',
        "kubectl": kubectl or f"printf '%s' '{kube_system}'",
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


def test_doctor_lists_running_pods_that_are_not_ready(tmp_path):
    pods = "etcd-aero-control-plane   0/1   Running   0   2m\ncoredns-1   1/1   Running   3   17h\n"
    result = doctor(tmp_path, 512, 524288, pods)
    assert result.returncode == 1
    assert "etcd-aero-control-plane" in result.stderr and "coredns-1" not in result.stderr


def test_doctor_points_to_clock_after_the_clock_jumped_back(tmp_path):
    # seen 2026-12-13: kind made a new API server certificate while the host clock was ahead
    fail = ('echo "Unable to connect to the server: tls: failed to verify certificate: x509: certificate has '
            'expired or is not yet valid: current time 2026-12-13T17:48:29+07:00 is before 2026-12-13T13:26:38Z" >&2; '
            'exit 1')
    result = doctor(tmp_path, 512, 524288, kubectl=fail)
    assert result.returncode == 1
    assert "bash k8s/cluster.sh clock" in result.stderr
    assert "cluster.sh up" not in result.stderr


def test_doctor_without_a_cluster_says_how_to_make_one(tmp_path):
    fail = 'echo "The connection to the server 127.0.0.1:33837 was refused" >&2; exit 1'
    result = doctor(tmp_path, 512, 524288, kubectl=fail)
    assert result.returncode == 1
    assert "No cluster answers" in result.stderr and "bash k8s/cluster.sh up" in result.stderr
    assert "cluster.sh clock" not in result.stderr


def test_doctor_passes_on_a_healthy_host(tmp_path):
    result = doctor(tmp_path, 512, 524288, "coredns-1   1/1   Running   3   17h\n")
    assert result.returncode == 0, result.stderr


def rerun_up(tmp_path, master, metrics_server_exists, image_changes=True):
    """`cluster.sh up` on a cluster that exists, with fake kind, docker and kubectl that log their calls."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    get_metrics = "exit 0" if metrics_server_exists else "exit 1"
    fakes = {
        "kind": f'echo "kind $*" >> {log}; case "$*" in "get clusters") echo aero;; "get nodes"*) echo aero-worker;; esac',
        # the image id a node reports: a new one after the load when the build changed the image
        "docker": f'echo "docker $*" >> {log}; case "$*" in *inspecti*) '
                  f'if [ -e {tmp_path}/loaded ] && {str(image_changes).lower()}; then echo sha256:new; else echo sha256:old; fi;; '
                  f'*import*) touch {tmp_path}/loaded;; esac',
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


def test_the_image_is_streamed_into_each_worker_without_a_temp_file(master, tmp_path):
    # kind load writes the whole image (2.3 GB) to a temp file first: too much on the demo host's disk
    result, calls = rerun_up(tmp_path, master, metrics_server_exists=True)
    assert result.returncode == 0, result.stderr
    assert "kind load" not in calls
    assert "docker save aero-spark:latest" in calls
    assert "docker exec -i aero-worker ctr --namespace=k8s.io images import" in calls


def test_a_rerun_with_an_unchanged_image_keeps_spark_client_running(master, tmp_path):
    # a replay or stream demo may be running in spark-client: restart it only for a new image
    result, calls = rerun_up(tmp_path, master, metrics_server_exists=True, image_changes=False)
    assert result.returncode == 0, result.stderr
    assert "rollout restart deployment spark-client" not in calls
    assert "unchanged" in result.stdout


def test_a_new_image_restarts_spark_client(master, tmp_path):
    result, calls = rerun_up(tmp_path, master, metrics_server_exists=True, image_changes=True)
    assert result.returncode == 0, result.stderr
    assert "rollout restart deployment spark-client history-server" in calls


def clock(tmp_path, cert_in_future):
    """`cluster.sh clock` with fake kind, docker and kubectl that log their calls."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    future = "exit 0" if cert_in_future else "exit 1"
    fakes = {
        "kind": f'echo "kind $*" >> {log}; echo aero-control-plane; echo aero-worker',
        # the certificate check is the only docker call that reads a notBefore date
        "docker": f'echo "docker $*" >> {log}; case "$*" in *notBefore*) {future};; esac',
        "kubectl": f'echo "kubectl $*" >> {log}',
    }
    for name, body in fakes.items():
        path = bin_dir / name
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)
    env = dict(os.environ, KIND="kind", PATH=f"{bin_dir}:{os.environ['PATH']}")
    result = subprocess.run(["bash", "k8s/cluster.sh", "clock"], cwd=REPO, env=env,
                            capture_output=True, text=True, timeout=60)
    return result, log.read_text()


def test_clock_renews_a_certificate_from_the_future(tmp_path):
    result, calls = clock(tmp_path, cert_in_future=True)
    assert result.returncode == 0, result.stderr
    assert "kubeadm init phase certs apiserver" in calls
    # every node drops containers stamped with the future time, then the kubelet starts over
    for node in ("aero-control-plane", "aero-worker"):
        assert f"docker exec {node} sh -c" in calls
    assert "systemctl restart kubelet" in calls and "kube-controller-manager" in calls
    # tokens issued in the future are refused: system pods and our pods get new ones
    assert "rollout restart deployment coredns" in calls
    assert "rollout restart daemonset kube-proxy" in calls
    assert "-n aero delete pod --all" in calls and "-n airflow delete pod --all" in calls


def test_clock_keeps_a_valid_certificate(tmp_path):
    result, calls = clock(tmp_path, cert_in_future=False)
    assert result.returncode == 0, result.stderr
    assert "kubeadm init phase certs apiserver" not in calls
    assert "systemctl restart kubelet" in calls
