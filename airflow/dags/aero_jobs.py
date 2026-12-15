"""What each Airflow task runs, as plain data: commands, resources, placement.

Kept free of Airflow imports so it is tested with the rest of the repository; aero_common.py turns
it into KubernetesPodOperator tasks. Every task is one pod of the aero-spark image in namespace
aero, with /data (read-only) and /shared mounted like the pods of k8s/submit.sh.
"""
import shlex

IMAGE = "aero-spark:latest"
NAMESPACE = "aero"
SERVICE_ACCOUNT = "spark"  # role edit in aero: a Spark driver creates its executor pods
TASK_SERVICE_ACCOUNT = "aero-task"  # no role, no token mounted (k8s/base.yaml)
BOOTSTRAP = "kafka.aero.svc.cluster.local:9092"
APP_ROOT = "/opt/aero"
HDFS = "hdfs://namenode-0.namenode.aero.svc.cluster.local:8020"

RESOURCES = {
    "python": {"requests": {"cpu": "250m", "memory": "384Mi"}, "limits": {"memory": "1536Mi"}},
    # the pod is the Spark driver; executors are pods of their own
    "spark": {"requests": {"cpu": "500m", "memory": "1Gi"}, "limits": {"memory": "2Gi"}},
}

# The settings measured with k8s/submit.sh, in client mode: this pod is the driver (spike F16)
SPARK_CONF = {
    "spark.kubernetes.namespace": NAMESPACE,
    "spark.kubernetes.container.image": IMAGE,
    "spark.kubernetes.container.image.pullPolicy": "Never",
    "spark.kubernetes.authenticate.driver.serviceAccountName": SERVICE_ACCOUNT,
    "spark.driver.host": "$POD_IP",
    "spark.kubernetes.driver.pod.name": "$POD_NAME",
    "spark.driver.port": "7078",
    "spark.driver.blockManager.port": "7079",
    "spark.executor.cores": "2",
    "spark.kubernetes.executor.request.cores": "1",
    "spark.kubernetes.executor.limit.cores": "2",
    "spark.executor.memory": "1g",
    "spark.driver.memory": "1g",
    "spark.scheduler.minRegisteredResourcesRatio": "1.0",
    "spark.scheduler.maxRegisteredResourcesWaitingTime": "90s",
    "spark.sql.session.timeZone": "UTC",
    "spark.eventLog.enabled": "true",
    "spark.eventLog.dir": "file:///shared/spark-events",
    "spark.hadoop.dfs.replication": "2",
}
for _name, _path, _ro in (("data", "/data", "true"), ("shared", "/shared", "false")):
    for _key, _value in (("mount.path", _path), ("options.path", _path), ("mount.readOnly", _ro)):
        SPARK_CONF[f"spark.kubernetes.executor.volumes.hostPath.{_name}.{_key}"] = _value


def service_account(resources):
    """Only a task that runs a Spark driver needs the Kubernetes API."""
    return SERVICE_ACCOUNT if resources == "spark" else TASK_SERVICE_ACCOUNT


def python_command(module, args):
    return ["python3", "-m", module, *args]


def spark_command(app, args, executors=2):
    """spark-submit in client mode, run by bash so $POD_IP and $POD_NAME expand."""
    conf = {**SPARK_CONF, "spark.executor.instances": str(executors)}
    parts = ["exec /opt/spark/bin/spark-submit --master k8s://https://kubernetes.default.svc:443 --deploy-mode client"]
    parts += [f"--conf {key}={value}" for key, value in conf.items()]
    parts.append(" ".join(shlex.quote(x) for x in [f"{APP_ROOT}/{app}", *args]))
    return ["bash", "-c", " \\\n  ".join(parts)]


def replay_args():
    """The replay's arguments, from the parameters of the aero_replay run (Jinja, rendered by Airflow)."""
    return [
        "--master", "{{ params.master }}",
        "--bootstrap", BOOTSTRAP,
        "--start", "{{ params.start }}", "--end", "{{ params.end }}",
        "--speed", "{{ params.speed }}", "--fast-until", "{{ params.fast_until }}",
        "--late-fraction", "{{ params.late_fraction }}", "--duplicate-fraction", "{{ params.duplicate_fraction }}",
        "--seed", "{{ params.seed }}",
        "--progress", "/shared/stream/replay.json",
    ]


# New BTS months land here, in the master's layout (flights/, manifest/). /data is mounted read-only,
# so moving a month into the holdout is the operator's step.
BTS_INCOMING = "/shared/bts"


def bts_monthly_args():
    """ingest_history from params.start to the newest month BTS may have published. Months already in
    the folder are skipped, and months BTS has not published yet are only reported, so a rerun is safe."""
    return ["--output", "{{ params.output }}", "--start", "{{ params.start }}", "--end", "latest", "--workers", "2"]


def avoid_zone(zone):
    """Keep a pod off the machine the Kafka experiments stop (spec 7.5)."""
    return {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
        {"matchExpressions": [{"key": "topology.kubernetes.io/zone", "operator": "NotIn", "values": [zone]}]}]}}}


# aero_batch_cycle. compute_boundary and publish are stand-ins (streaming/boundary.py) until TV2's
# archiver-based job exists; absorb and batch_views echo the command of the contract (spec 8.3).
BOUNDARY_XCOM = "{{ ti.xcom_pull(task_ids='compute_boundary')['boundary'] }}"
PUBLISHED_XCOM = "{{ ti.xcom_pull(task_ids='compute_boundary')['published'] }}"
EPOCH_XCOM = "{{ ti.xcom_pull(task_ids='compute_boundary')['epoch'] }}"
PUBLISHED = "/shared/views/boundary.json"
# The last day of the master dataset (spec 5.2: master <= 2026-06, holdout 2026-07..09). The default
# of aero_batch_cycle's Param, so scheduled runs never publish a day the master already has.
MASTER_END = "2026-06-30"
FLOOR = ["--floor", "{{ params.master_end }}"]  # "" for none (the synthetic data)
# What aero_replay sends unless told otherwise: the holdout from its first day (spec 5.2 rule 3)
REPLAY_MASTER = "/data/holdout"
REPLAY_START = "2026-07-01"
BATCH_STEPS = {
    "compute_boundary": python_command("streaming.boundary", [
        "compute", "--bootstrap", BOOTSTRAP, "--published", PUBLISHED, *FLOOR, "--xcom", "/airflow/xcom/return.json"]),
    "absorb": spark_command("batch/absorb.py", [
        "--raw", f"{HDFS}/raw/aviation/aviation.replay", "--history", f"{HDFS}/history",
        # Nháy kép: shlex.quote bọc chuỗi trong nháy đơn, nên BOUNDARY_XCOM (nháy đơn) sẽ hỏng Jinja
        "--boundary", '{{ ti.xcom_pull(task_ids="compute_boundary")["boundary"] }}',
        "--master-end", "{{ params.master_end }}"], executors=1),
    "batch_views": spark_command("serving/local_serving.py", [
        "--master", f"{HDFS}/history", "--speed", "/shared/no-speed-data", "--output", f"{HDFS}/views"]),
    # under a file lock, only over what compute_boundary read: fails if a reset (epoch) or another cycle
    # (boundary) changed the file since; publishing the same D again is a no-op, so a retry is safe
    "publish": python_command("streaming.boundary", [
        "publish", "--published", PUBLISHED, "--boundary", BOUNDARY_XCOM, "--expected", PUBLISHED_XCOM,
        "--epoch", EPOCH_XCOM, *FLOOR]),
    "cleanup_realtime": ["echo", "[stand-in TV3] cleanup_realtime", "--boundary", BOUNDARY_XCOM],
    "verify_merge": ["echo", "[stand-in TV3] verify_merge: no day served by both layers"],
}
# No "nothing to do" exit code: spec v2 8.3 proposed exit 2 -> skipped, but argparse and most CLIs
# exit 2 on a usage error, so a typo in absorb's arguments would skip the rest of the cycle and the run
# would still be green. Whether there is work is decided once, by compute_boundary + has_new_days.


# aero_batch_hdfs: the batch layer on HDFS (was flow/batch_hdfs_flow.py, run by Prefect)
HADOOP_IMAGE = "aero-hadoop:3.3.6"  # apache/hadoop + Python 3 (k8s/hadoop-python.Dockerfile)
MR_INPUT = f"{HDFS}/mr/input/flights_csv"
MR_OUTPUT = f"{HDFS}/mr/output/batch_daily"
CANDIDATE = "/shared/delay_model_new"
RESOURCES["train"] = {"requests": {"cpu": "1", "memory": "2Gi"}, "limits": {"memory": "7Gi"}}

# The folders the jobs write to, open to the Spark user as k8s/archiver.sh and k8s/mapreduce.sh leave them
PREPARE_HDFS = """set -e
hdfs dfs -mkdir -p /history/flights /history/manifest /raw/aviation /master/aviation /checkpoints/archiver /views /mr/input /mr/output
hdfs dfs -chmod 777 /history /history/flights /history/manifest /checkpoints
hdfs dfs -chmod -R 777 /raw /master /checkpoints/archiver /views /mr
"""

# The job of k8s/mapreduce.yaml; mapper.py and reducer.py come from the ConfigMap mr-scripts (k8s/airflow.sh up)
MAPREDUCE = f"""set -e
hdfs dfs -rm -r -f -skipTrash {MR_OUTPUT}
hadoop jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-3.3.6.jar \\
  -D mapreduce.framework.name=local \\
  -D mapreduce.job.name=aero-mr-batch-daily \\
  -D mapreduce.job.reduces=1 \\
  -D mapreduce.task.io.sort.mb=64 \\
  -files /scripts/mapper.py,/scripts/reducer.py \\
  -mapper "python3 mapper.py" \\
  -combiner "python3 reducer.py combine" \\
  -reducer "python3 reducer.py" \\
  -input {MR_INPUT} -output {MR_OUTPUT}
"""


def local_spark_command(app, args, cores=1, memory="1g"):
    """spark-submit with no executors: the pod does all the work."""
    words = [f"{APP_ROOT}/{app}", *args]
    return ["bash", "-c", f"exec /opt/spark/bin/spark-submit --master local[{cores}] --driver-memory {memory} "
            + " ".join(shlex.quote(x) for x in words)]


def hdfs_steps():
    """task_id -> (command, pod resources), in the order they run. The hadoop pods are not here."""
    topic = "{{ params.topic }}"
    return {
        "archive": (spark_command("batch/archiver.py", [
            "--bootstrap", BOOTSTRAP, "--topic", topic, "--output", f"{HDFS}/raw/aviation",
            "--checkpoint", f"{HDFS}/checkpoints/archiver", "--available-now"], executors=1), "spark"),
        "compact": (spark_command("batch/compact_raw.py", [
            "--raw", f"{HDFS}/raw/aviation/{topic}", "--master", f"{HDFS}/master/aviation"], executors=1), "spark"),
        "add_new_months": (python_command("batch.ingest_history", bts_monthly_args()), "python"),
        "sync_to_hdfs": (local_spark_command("batch/hdfs_sync.py", [
            "--in-cluster", "--master", "/data/history", "--master", BTS_INCOMING]), "python"),
        "batch_views": (spark_command("serving/local_serving.py", [
            "--master", f"{HDFS}/history", "--speed", "/shared/no-speed-data", "--output", f"{HDFS}/views"]), "spark"),
        "export_csv": (spark_command("mapreduce/export_csv.py", [
            "--master", f"{HDFS}/history", "--output", MR_INPUT]), "spark"),
        "compare": (spark_command("mapreduce/compare.py", [
            "--input", MR_INPUT, "--mr-output", MR_OUTPUT, "--views", f"{HDFS}/views",
            "--report", "/shared/mr/compare.json"]), "spark"),
        "train_model": (local_spark_command("ml/delay_prediction.py", [
            "--master", f"{HDFS}/history", "--output", CANDIDATE], cores=4, memory="5g"), "train"),
        "promote_model": (python_command("ml.registry", [
            "promote", "--candidate", CANDIDATE, "--registry", "/shared/model_registry"]), "python"),
    }
