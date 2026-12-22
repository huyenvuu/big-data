"""KubernetesPodOperator tasks for AERO: one pod of the aero-spark image per task, in namespace aero.

What each task runs is in aero_jobs.py; this file only turns it into operators.
"""
import datetime as dt

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from kubernetes.client import models as k8s

import aero_jobs as jobs

VOLUMES = [
    k8s.V1Volume(name="data", host_path=k8s.V1HostPathVolumeSource(path="/data")),
    k8s.V1Volume(name="shared", host_path=k8s.V1HostPathVolumeSource(path="/shared")),
]
MOUNTS = [
    k8s.V1VolumeMount(name="data", mount_path="/data", read_only=True),
    k8s.V1VolumeMount(name="shared", mount_path="/shared"),
]
# A Spark driver in client mode tells executors its pod IP and owns them by pod name
POD_ENV = [
    k8s.V1EnvVar(name="POD_IP", value_from=k8s.V1EnvVarSource(field_ref=k8s.V1ObjectFieldSelector(field_path="status.podIP"))),
    k8s.V1EnvVar(name="POD_NAME", value_from=k8s.V1EnvVarSource(field_ref=k8s.V1ObjectFieldSelector(field_path="metadata.name"))),
]
# Optional: without the Secret the poller starts, says the key is missing and exits 1 in seconds,
# instead of a pod stuck in CreateContainerConfigError until the startup timeout (trial E7)
API_KEY = k8s.V1EnvVar(name="AVIATIONSTACK_API_KEY", value_from=k8s.V1EnvVarSource(
    secret_key_ref=k8s.V1SecretKeySelector(name="aviationstack-api", key="api_key", optional=True)))

DEFAULT_ARGS = {"owner": "tv1", "retries": 0, "retry_delay": dt.timedelta(seconds=30)}


class AeroPod(KubernetesPodOperator):
    # The operator would read any argument ending in .json/.yaml as a template file
    # (e.g. --progress /shared/stream/replay.json); AERO's arguments are plain strings.
    template_ext = ()


def job(task_id, command, *, resources="python", avoid_zone=None, env=(), **kwargs):
    """A task that runs `command` (from aero_jobs) in its own pod."""
    res = jobs.RESOURCES[resources]
    return AeroPod(
        task_id=task_id,
        name=f"aero-{task_id.replace('_', '-')}",
        labels={"aero-job": task_id},
        namespace=jobs.NAMESPACE,
        image=jobs.IMAGE,
        image_pull_policy="Never",
        service_account_name=jobs.service_account(resources),
        cmds=command[:1],
        arguments=command[1:],
        env_vars=POD_ENV + list(env),
        volumes=VOLUMES,
        volume_mounts=MOUNTS,
        container_resources=k8s.V1ResourceRequirements(requests=res["requests"], limits=res["limits"]),
        affinity=jobs.avoid_zone(avoid_zone) if avoid_zone else None,
        get_logs=True,
        # Every pod goes, failed ones too: its output is already in the task log, and a pod that never
        # started (e.g. CreateContainerConfigError) would keep its resource requests reserved (trial E7)
        on_finish_action="delete_pod",
        startup_timeout_seconds=180,
        **kwargs,
    )


def hadoop_job(task_id, script, **kwargs):
    """A task that runs a shell script in the Hadoop image, with the cluster's HDFS settings."""
    volumes = [k8s.V1Volume(name=name, config_map=k8s.V1ConfigMapVolumeSource(name=source))
               for name, source in (("conf", "hadoop-conf"), ("scripts", "mr-scripts"))]
    mounts = [k8s.V1VolumeMount(name="scripts", mount_path="/scripts")] + [
        k8s.V1VolumeMount(name="conf", mount_path=f"/opt/hadoop/etc/hadoop/{name}", sub_path=name)
        for name in ("core-site.xml", "hdfs-site.xml")]
    return AeroPod(
        task_id=task_id,
        name=f"aero-{task_id.replace('_', '-')}",
        labels={"aero-job": task_id},
        namespace=jobs.NAMESPACE,
        image=jobs.HADOOP_IMAGE,
        image_pull_policy="Never",
        service_account_name=jobs.TASK_SERVICE_ACCOUNT,
        cmds=["bash", "-c"],
        arguments=[script],
        # the NameNode runs as hadoop, the HDFS superuser: only it may chmod folders Spark (user spark) made
        env_vars=[k8s.V1EnvVar(name="HADOOP_USER_NAME", value="hadoop"),
                  k8s.V1EnvVar(name="HADOOP_CLIENT_OPTS", value="-Xmx512m")],
        volumes=volumes,
        volume_mounts=mounts,
        container_resources=k8s.V1ResourceRequirements(requests={"cpu": "250m", "memory": "512Mi"},
                                                       limits={"memory": "1Gi"}),
        get_logs=True,
        on_finish_action="delete_pod",
        startup_timeout_seconds=180,
        **kwargs,
    )
