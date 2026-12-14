"""The size limits in k8s/topics.sh must fit the broker volumes of k8s/kafka.yaml.

Covers only topics bounded by size (retention.bytes). Topics bounded by time only are not: the bench.*
topics of the Kafka experiments hold up to an hour of data and the scripts delete them after each run,
and aviation.api/aviation.faa grow by a few requests a day.
"""
import os
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GIB = 1024**3
DEFAULT_SEGMENT = GIB  # Kafka's segment.bytes default
BROKERS = 3
# kind keeps every broker volume on the one host disk, and local-path does not enforce the 2 Gi claim.
# The demo host had 7.6 GB free on 2026-12-12 with the cluster up; Kafka may take at most 3 GiB of it.
HOST_KAFKA_BUDGET = 3 * GIB
# The whole holdout (2026-07..09) is 3,588,543 replay messages (k1_replay_data.json), measured at 124
# bytes each on disk with gzip (aviation.replay on 2026-12-12: 7,412 KiB for 61,151 messages).
HOLDOUT_MESSAGES = 3_588_543
BYTES_PER_MESSAGE = 124


def topics():
    text = (ROOT / "k8s/topics.sh").read_text(encoding="utf-8")
    block = re.search(r"^TOPICS=\((.*?)^\)", text, re.S | re.M).group(1)
    for line in re.findall(r'"([^"]+)"', block):
        name, partitions, replicas, _min_isr, *extra = line.split()
        settings = dict(kv.split("=") for kv in extra[0].split(",")) if extra else {}
        yield name, int(partitions), int(replicas), settings


def broker_volume_bytes():
    text = (ROOT / "k8s/kafka.yaml").read_text(encoding="utf-8")
    size = re.search(r"storage:\s*(\d+)Gi", text).group(1)
    return int(size) * GIB


def test_every_topic_is_on_every_broker():
    # with RF 3 and 3 brokers each broker holds a copy of every partition, which the sum below assumes
    assert all(replicas == 3 for _, _, replicas, _ in topics())


def worst_per_broker():
    # Kafka deletes whole closed segments, so a partition can hold retention.bytes plus its active segment
    return sum(
        partitions * (int(s["retention.bytes"]) + int(s.get("segment.bytes", DEFAULT_SEGMENT)))
        for _, partitions, _, s in topics() if "retention.bytes" in s
    )


def test_size_bounded_topics_fit_one_broker_volume():
    worst = worst_per_broker()
    assert worst <= 0.85 * broker_volume_bytes(), f"{worst / GIB:.2f} GiB of {broker_volume_bytes() / GIB:.0f} GiB"


def test_all_brokers_together_fit_the_host_disk_budget():
    worst = BROKERS * worst_per_broker()
    assert worst <= HOST_KAFKA_BUDGET, f"{worst / GIB:.2f} GiB for {BROKERS} brokers on one disk"


def test_replay_retention_holds_the_whole_holdout():
    name, partitions, _, settings = next(t for t in topics() if t[0] == "aviation.replay")
    per_partition = HOLDOUT_MESSAGES * BYTES_PER_MESSAGE / partitions
    assert per_partition <= int(settings["retention.bytes"])


def test_create_also_sets_the_config_of_a_topic_that_exists(tmp_path):
    # --if-not-exists leaves an existing topic alone, so a changed retention needs kafka-configs --alter
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "calls.log"
    (bin_dir / "kubectl").write_text(
        "#!/bin/sh\n"
        f'echo "$*" >> {log}\n'
        'case "$*" in *"get nodes"*) echo "w1 Ready";; *"get pods"*) echo "kafka-0 w1";; esac\n')
    (bin_dir / "kubectl").chmod(0o755)
    env = dict(os.environ, PATH=f"{bin_dir}:{os.environ['PATH']}")
    result = subprocess.run(["bash", "k8s/topics.sh", "create"], cwd=ROOT, env=env,
                            capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, result.stderr
    alters = [line for line in log.read_text().splitlines() if "kafka-configs.sh" in line]
    replay = next(line for line in alters if "--entity-name aviation.replay" in line)
    assert "--alter" in replay
    assert "min.insync.replicas=2,retention.ms=604800000,retention.bytes=" in replay
    assert len(alters) == len(list(topics()))
