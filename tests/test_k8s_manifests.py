"""Every long-running container of the kind cluster has a memory limit, and a pinned image.

Without one a pod is BestEffort: the kubelet evicts it first when a node runs short, and the replay
producer runs in spark-client. A memory request left out defaults to the limit.
"""
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
MANIFESTS = ["base.yaml", "kafka.yaml", "kafka-ui.yaml", "faa-poller.yaml", "airflow-pg.yaml", "hdfs.yaml",
             "cassandra.yaml"]
LOCAL_IMAGES = {"aero-spark:latest"}  # built by cluster.sh and loaded into the nodes, never pulled


def containers():
    for name in MANIFESTS:
        for doc in yaml.safe_load_all((ROOT / "k8s" / name).read_text(encoding="utf-8")):
            if not doc or doc.get("kind") not in {"Deployment", "StatefulSet", "DaemonSet"}:
                continue
            for container in doc["spec"]["template"]["spec"]["containers"]:
                yield f"{name}:{doc['metadata']['name']}/{container['name']}", container


def test_every_container_limits_memory():
    missing = [where for where, c in containers() if not c.get("resources", {}).get("limits", {}).get("memory")]
    assert missing == []


def test_every_pulled_image_has_a_fixed_version():
    floating = [f"{where} {c['image']}" for where, c in containers()
                if c["image"] not in LOCAL_IMAGES
                and not ("@sha256:" in c["image"] or c["image"].rsplit(":", 1)[-1].count(".") >= 1)]
    assert floating == []


def test_airflow_dag_processor_has_resources():
    values = yaml.safe_load((ROOT / "k8s/airflow-values.yaml").read_text(encoding="utf-8"))
    resources = values["dagProcessor"].get("resources", {})
    assert resources.get("requests", {}).get("memory") and resources.get("limits", {}).get("memory")


def kafka_statefulset():
    docs = yaml.safe_load_all((ROOT / "k8s/kafka.yaml").read_text(encoding="utf-8"))
    return next(d for d in docs if d and d["kind"] == "StatefulSet")


def test_a_rolling_restart_waits_for_the_broker_to_catch_up():
    # Ready means only that 9092 accepts connections. Without a pause the next broker stopped before the
    # last one was back in the ISR: ISR 1 for 2 s and an acks=all write waiting 23.7 s (2026-12-12).
    assert kafka_statefulset()["spec"].get("minReadySeconds", 0) >= 30


def test_the_cluster_id_is_set_not_left_to_the_image_default():
    # the brokers format their storage with it; it is the id the running cluster has (meta.properties)
    env = {e["name"]: e.get("value") for e in kafka_statefulset()["spec"]["template"]["spec"]["containers"][0]["env"]}
    assert env.get("CLUSTER_ID") == "5L6g3nShT-eMCtK--X86sw"


def test_airflow_log_volume_is_sized_for_one_host():
    # the chart's default is 100Gi; in kind it is a folder on the host disk (7.6 GB free on 2026-12-12)
    values = yaml.safe_load((ROOT / "k8s/airflow-values.yaml").read_text(encoding="utf-8"))
    assert values["workers"]["celery"]["persistence"]["size"] == "2Gi"


def test_the_task_account_has_no_token_and_no_role():
    docs = [d for name in MANIFESTS for d in yaml.safe_load_all((ROOT / "k8s" / name).read_text(encoding="utf-8")) if d]
    account = next(d for d in docs if d["kind"] == "ServiceAccount" and d["metadata"]["name"] == "aero-task")
    assert account["automountServiceAccountToken"] is False
    bound = {s["name"] for d in docs if d["kind"] in {"RoleBinding", "ClusterRoleBinding"} for s in d["subjects"]}
    assert "aero-task" not in bound


def test_the_spark_account_cannot_read_secrets_or_exec():
    docs = [d for d in yaml.safe_load_all((ROOT / "k8s" / "base.yaml").read_text(encoding="utf-8")) if d]
    binding = next(d for d in docs if d["kind"] == "RoleBinding" and d["subjects"][0]["name"] == "spark")
    assert binding["roleRef"] == {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "spark-driver"}
    role = next(d for d in docs if d["kind"] == "Role" and d["metadata"]["name"] == "spark-driver")
    resources = {r for rule in role["rules"] for r in rule["resources"]}
    assert not resources & {"secrets", "pods/exec", "deployments", "statefulsets"}
