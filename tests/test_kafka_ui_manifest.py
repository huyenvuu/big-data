"""k8s/kafka-ui.yaml: off by default, pinned, read-only, and on the port kind maps to the host."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
MANIFEST = (ROOT / "k8s/kafka-ui.yaml").read_text(encoding="utf-8")


def test_off_until_scaled_up():
    assert re.search(r"^\s*replicas:\s*0\s*$", MANIFEST, re.M)


def test_image_pinned_by_tag_and_digest():
    image = re.search(r"image:\s*(\S+)", MANIFEST).group(1)
    assert re.fullmatch(r"kafbat/kafka-ui:v[\d.]+@sha256:[0-9a-f]{64}", image)


def test_cluster_is_read_only():
    assert re.search(r"KAFKA_CLUSTERS_0_READONLY\s*,?\s*value:\s*\"true\"", MANIFEST)


def test_node_port_is_mapped_by_kind():
    node_port = re.search(r"nodePort:\s*(\d+)", MANIFEST).group(1)
    kind = (ROOT / "k8s/kind-cluster.yaml").read_text(encoding="utf-8")
    assert re.search(rf"containerPort:\s*{node_port},\s*hostPort:\s*\d+,\s*listenAddress:\s*127\.0\.0\.1", kind)


def test_bootstrap_lists_every_broker():
    assert all(f"kafka-{i}.kafka.aero.svc.cluster.local:9092" in MANIFEST for i in range(3))
