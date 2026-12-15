"""The commands and pod settings of the Airflow jobs (airflow/dags/aero_jobs.py), without Airflow."""
import shlex
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "airflow" / "dags"))
import aero_jobs  # noqa: E402


def test_python_job_runs_a_module_of_the_image():
    assert aero_jobs.python_command("streaming.replay", ["--start", "2024-07-15"]) == [
        "python3", "-m", "streaming.replay", "--start", "2024-07-15"]


def test_spark_job_is_client_mode_with_this_pod_as_driver():
    cmd = aero_jobs.spark_command("serving/local_serving.py", ["--master", "/data/history", "--out", "a b"], executors=2)
    assert cmd[:2] == ["bash", "-c"]
    script = cmd[2]
    for part in ("--deploy-mode client", "spark.driver.host=$POD_IP", "spark.kubernetes.driver.pod.name=$POD_NAME",
                 "spark.executor.instances=2", "spark.kubernetes.namespace=aero",
                 "spark.kubernetes.executor.volumes.hostPath.shared.mount.path=/shared",
                 "spark.kubernetes.executor.volumes.hostPath.data.mount.readOnly=true",
                 "spark.eventLog.dir=file:///shared/spark-events", "spark.sql.session.timeZone=UTC"):
        assert part in script, part
    # the application and its arguments, quoted for the shell
    assert script.rstrip().endswith("/opt/aero/serving/local_serving.py --master /data/history --out 'a b'")
    assert shlex.split(script)  # parses


def test_replay_arguments_come_from_the_run_parameters():
    args = aero_jobs.replay_args()
    assert args[args.index("--start") + 1] == "{{ params.start }}"
    assert args[args.index("--fast-until") + 1] == "{{ params.fast_until }}"
    assert args[args.index("--progress") + 1] == "/shared/stream/replay.json"
    assert args[args.index("--bootstrap") + 1] == aero_jobs.BOOTSTRAP


def test_every_kind_of_job_has_requests_and_a_memory_limit():
    for kind in ("python", "spark"):
        r = aero_jobs.RESOURCES[kind]
        assert r["requests"]["cpu"] and r["requests"]["memory"] and r["limits"]["memory"]


def test_producers_avoid_the_zone_stopped_in_the_experiments():
    term = aero_jobs.avoid_zone("zone-c")["nodeAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]
    expr = term["nodeSelectorTerms"][0]["matchExpressions"][0]
    assert expr == {"key": "topology.kubernetes.io/zone", "operator": "NotIn", "values": ["zone-c"]}


def test_batch_cycle_commands_follow_the_contract():
    # absorb and publish get the boundary from the first task, through XCom
    assert "--boundary" in " ".join(aero_jobs.BATCH_STEPS["absorb"])
    assert aero_jobs.BOUNDARY_XCOM in " ".join(aero_jobs.BATCH_STEPS["publish"])


def test_batch_cycle_has_the_steps_of_the_design_in_order():
    # spec v2 7.6: compute_boundary -> absorb -> batch_views -> publish -> cleanup_realtime -> verify_merge
    assert list(aero_jobs.BATCH_STEPS) == [
        "compute_boundary", "absorb", "batch_views", "publish", "cleanup_realtime", "verify_merge"]
    assert "--boundary" in aero_jobs.BATCH_STEPS["cleanup_realtime"]


def test_publish_is_compare_and_set_over_what_compute_boundary_read():
    publish = aero_jobs.BATCH_STEPS["publish"]
    assert publish[publish.index("--expected") + 1] == aero_jobs.PUBLISHED_XCOM
    assert publish[publish.index("--epoch") + 1] == aero_jobs.EPOCH_XCOM
    for step in ("compute_boundary", "publish"):
        args = aero_jobs.BATCH_STEPS[step]
        assert args[args.index("--floor") + 1] == "{{ params.master_end }}"


def test_bts_monthly_fetches_up_to_the_latest_published_month_into_a_writable_folder():
    args = aero_jobs.bts_monthly_args()
    assert args[args.index("--end") + 1] == "latest"  # computed by ingest_history: a manual run has no data interval
    assert args[args.index("--start") + 1] == "{{ params.start }}"
    assert args[args.index("--output") + 1] == "{{ params.output }}"
    assert aero_jobs.BTS_INCOMING.startswith("/shared/")  # /data is mounted read-only


def test_scheduled_cycles_use_the_real_masters_last_day_as_floor():
    # a scheduled run takes the Param defaults: an empty floor would let a replay of master days publish
    assert aero_jobs.MASTER_END == "2026-06-30"  # master <= 2026-06, holdout 2026-07..09 (spec 5.2)


def test_a_replay_with_the_defaults_starts_the_day_after_the_master():
    # spec 5.2 rule 3: every demo replays the holdout from its first day, so the boundary can move
    import datetime as dt

    assert aero_jobs.REPLAY_MASTER == "/data/holdout"
    first = dt.date.fromisoformat(aero_jobs.REPLAY_START)
    assert first - dt.timedelta(days=1) == dt.date.fromisoformat(aero_jobs.MASTER_END)


def test_only_spark_tasks_get_the_account_with_api_rights():
    # the replay, audit, polls and boundary tasks must not be able to read Secrets or delete brokers
    assert aero_jobs.service_account("python") == "aero-task"
    assert aero_jobs.service_account("spark") == aero_jobs.SPARK_CONF[
        "spark.kubernetes.authenticate.driver.serviceAccountName"]


def test_the_hdfs_batch_layer_keeps_the_steps_of_the_flow():
    steps = aero_jobs.hdfs_steps()
    for task_id, (command, resources) in steps.items():
        assert command and resources in aero_jobs.RESOURCES, task_id
    archive = steps["archive"][0][2]
    assert "batch/archiver.py" in archive and "--available-now" in archive
    sync = steps["sync_to_hdfs"][0][2]
    assert "--master local[1]" in sync and "--in-cluster --master /data/history --master /shared/bts" in sync
    assert steps["promote_model"][0][:3] == ["python3", "-m", "ml.registry"]


def test_mapreduce_in_airflow_is_the_job_of_the_manifest():
    manifest = (Path(__file__).resolve().parents[1] / "k8s" / "mapreduce.yaml").read_text(encoding="utf-8")
    for line in aero_jobs.MAPREDUCE.splitlines():
        option = line.strip().rstrip(" \\")
        if option.startswith(("-D ", "-files", "-mapper", "-combiner", "-reducer")):
            assert option in manifest, option
