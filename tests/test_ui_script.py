"""k8s/ui.sh: list, open and close the web UIs, with fake curl, kubectl and xdg-open on PATH."""
import os
import signal
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]


DEFAULT_PORTS = {30080: 8080, 30081: 8081, 31808: 18080, 30870: 9870}


def run(tmp_path, *args, up=(), drivers="", ports=None, other=()):
    """Run ui.sh; the ports in `up` answer HTTP, and so does 8081 once kafka-ui is scaled to 1.
    kubectl lists `drivers` as running driver pods; docker maps node ports to `ports` on the host."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    log = tmp_path / "calls.log"
    for port in up:
        (tmp_path / f"up-{port}").touch()
    for port in other:
        (tmp_path / f"up-{port}").touch()
        (tmp_path / f"other-{port}").touch()
    mapping = " ".join(f"{node}/tcp) echo 127.0.0.1:{host};;" for node, host in (DEFAULT_PORTS if ports is None else ports).items())
    fakes = {
        "docker": f'case "$3" in {mapping} *) exit 1;; esac',
        # the URL is the last argument
        # a port in `up` answers; the Spark REST API answers with an application, unless `other-<port>`
        # says another program holds the port
        "curl": f'for url; do :; done; port=${{url##*:}}; port=${{port%%/*}}; '
                f'[ -e {tmp_path}/up-$port ] || {{ printf 000; exit 7; }}; '
                f'case "$url" in */api/v1/applications) [ -e {tmp_path}/other-$port ] && printf "<html>" '
                f'|| printf \'[{{"id": "spark-1"}}]\';; *) printf 200;; esac',
        "kubectl": f'echo "kubectl $*" >> {log}; case "$*" in *"get pods"*) printf "%s" "{drivers}";; '
                   f'*"kafka-ui --replicas=1"*) touch {tmp_path}/up-8081;; '
                   f'*port-forward*) touch {tmp_path}/up-4040;; esac',
        "xdg-open": f'echo "open $1" >> {log}',
    }
    for name, body in fakes.items():
        path = bin_dir / name
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)
    env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}", AERO_UI_STATE=str(tmp_path / "state"),
               AERO_UI_WAIT="1")
    result = subprocess.run(["bash", "k8s/ui.sh", *args], cwd=REPO, env=env,
                            capture_output=True, text=True, timeout=60)
    calls = log.read_text() if log.exists() else ""
    return result, calls


def test_list_marks_each_ui_up_or_off_with_how_to_start_it(tmp_path):
    result, _ = run(tmp_path, up=(8080,))
    assert result.returncode == 0
    lines = {line.split()[0]: line for line in result.stdout.splitlines() if line.strip()}
    assert "up" in lines["airflow"] and "http://127.0.0.1:8080" in lines["airflow"]
    assert "off" in lines["hdfs"] and "bash k8s/hdfs.sh up" in lines["hdfs"]
    assert "off" in lines["kafka"] and "bash k8s/ui.sh open kafka" in lines["kafka"]


def test_open_starts_kafka_ui_then_opens_the_browser(tmp_path):
    result, calls = run(tmp_path, "open", "kafka")
    assert result.returncode == 0, result.stderr
    assert "scale deploy/kafka-ui --replicas=1" in calls
    assert "open http://127.0.0.1:8081" in calls


def test_open_of_a_stopped_stack_says_how_to_start_it_and_opens_nothing(tmp_path):
    result, calls = run(tmp_path, "open", "hdfs")
    assert result.returncode == 1
    assert "bash k8s/hdfs.sh up" in result.stderr
    assert "open " not in calls


def test_spark_live_needs_a_running_driver(tmp_path):
    result, calls = run(tmp_path, "open", "spark")
    assert result.returncode == 1
    assert "bash k8s/demo.sh start" in result.stderr
    assert "port-forward" not in calls


def test_close_scales_kafka_ui_to_zero(tmp_path):
    result, calls = run(tmp_path, "close", "kafka")
    assert result.returncode == 0
    assert "scale deploy/kafka-ui --replicas=0" in calls


def test_an_unknown_name_is_a_usage_error(tmp_path):
    result, _ = run(tmp_path, "open", "kibana")
    assert result.returncode == 2
    assert "airflow" in result.stderr


def test_a_moved_host_port_is_read_from_the_cluster(tmp_path):
    # 9870 belongs to something else on this machine; the cluster was made with AERO_PORT_9870=9871
    ports = {**DEFAULT_PORTS, 30870: 9871}
    result, _ = run(tmp_path, up=(9870, 9871), ports=ports)
    hdfs = next(line for line in result.stdout.splitlines() if line.startswith("hdfs"))
    assert "up" in hdfs and "http://127.0.0.1:9871" in hdfs


def test_without_a_cluster_node_port_uis_are_off(tmp_path):
    result, _ = run(tmp_path, up=(9870,), ports={})
    hdfs = next(line for line in result.stdout.splitlines() if line.startswith("hdfs"))
    assert "off" in hdfs


def test_open_spark_replaces_a_port_forward_left_from_a_deleted_driver(tmp_path):
    # kubectl port-forward outlives the pod it forwards to and keeps the port
    old = subprocess.Popen(["bash", "-c", "exec -a 'kubectl port-forward pod/live-driver' sleep 60"])
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "spark.pid").write_text(str(old.pid))
    try:
        result, calls = run(tmp_path, "open", "spark", drivers="pod/live-driver")
        assert result.returncode == 0, result.stderr
        assert old.wait(timeout=5) == -signal.SIGTERM
        assert "port-forward --address 127.0.0.1 pod/live-driver 4040:4040" in calls
    finally:
        old.kill()


def test_a_pid_file_naming_another_process_kills_nothing(tmp_path):
    # out/ survives a reboot, and the pid may belong to something of the user's by then
    other = subprocess.Popen(["sleep", "60"])
    (tmp_path / "state").mkdir()
    (tmp_path / "state" / "spark.pid").write_text(str(other.pid))
    try:
        result, _ = run(tmp_path, "close", "spark")
        assert result.returncode == 0
        assert other.poll() is None
    finally:
        other.kill()


def test_open_without_names_succeeds_when_the_last_ui_is_off(tmp_path):
    result, calls = run(tmp_path, "open", up=(8080,))
    assert result.returncode == 0, result.stderr
    assert "open http://127.0.0.1:8080" in calls


def test_another_program_on_4040_is_not_the_spark_ui(tmp_path):
    # seen on the demo host: other stacks run on the same machine; 4040 answering is not enough
    result, _ = run(tmp_path, other=(4040,))
    spark = next(line for line in result.stdout.splitlines() if line.startswith("spark"))
    assert "up" not in spark.split()[1] and "another program" in spark


def test_open_spark_refuses_a_port_another_program_holds(tmp_path):
    result, calls = run(tmp_path, "open", "spark", drivers="pod/live-driver", other=(4040,))
    assert result.returncode == 1
    assert "4040" in result.stderr and "another program" in result.stderr
    assert "port-forward" not in calls and "open http" not in calls


def test_a_running_spark_ui_is_up(tmp_path):
    result, _ = run(tmp_path, up=(4040,))
    spark = next(line for line in result.stdout.splitlines() if line.startswith("spark"))
    assert spark.split()[1] == "up"
