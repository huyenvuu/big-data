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
    "absorb": ["echo", "[stand-in TV2] absorb --raw", f"{HDFS}/raw/aviation.replay", "--master",
               f"{HDFS}/history", "--boundary", BOUNDARY_XCOM],
    "batch_views": ["echo", "[stand-in TV2] serving/local_serving.py --master", f"{HDFS}/history",
                    "--speed /shared/stream --output", f"{HDFS}/views"],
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
