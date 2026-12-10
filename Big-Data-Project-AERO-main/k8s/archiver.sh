#!/usr/bin/env bash
# Archive a Kafka topic into HDFS, then merge each day's small files into one.
# Needs the cluster (k8s/cluster.sh up), HDFS (k8s/hdfs.sh up) and messages in the topic.
#
#   bash k8s/archiver.sh                          archive aviation.replay (fill it with k8s/stream-demo.sh
#                                                 or streaming/replay.py first)
#   TOPIC=aviation.flights bash k8s/archiver.sh   the live topic
#   COMPACT_ALL=1 bash k8s/archiver.sh            also compact today (normally left for the next run)
#
# NOTE [THONG NHAT TEN - voi Trung]: ten topic va dia chi Kafka. 3 broker kafka-0..2 nhu k8s/kafka.yaml.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
HDFS_URL=hdfs://namenode-0.namenode.aero.svc.cluster.local:8020
TOPIC="${TOPIC:-aviation.replay}"
BOOTSTRAP="$(printf 'kafka-%s.kafka.aero.svc.cluster.local:9092,' 0 1 2)"
BOOTSTRAP="${BOOTSTRAP%,}"
hdfs() { "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs "$@"; }

hdfs dfs -mkdir -p /raw/aviation /master/aviation /checkpoints/archiver
hdfs dfs -chmod -R 777 /raw /master /checkpoints/archiver

# 1. Kafka -> /raw/aviation/<topic>/dt=..., from where the last run stopped
bash k8s/submit.sh archiver 1 batch/archiver.py --bootstrap "$BOOTSTRAP" --topic "$TOPIC" \
  --output "$HDFS_URL/raw/aviation" --checkpoint "$HDFS_URL/checkpoints/archiver" --available-now

# 2. Small files -> one file per day in /master/aviation/dt=...
compact=()
[ -n "${COMPACT_ALL:-}" ] && compact=(--all)
bash k8s/submit.sh compact-raw 1 batch/compact_raw.py --raw "$HDFS_URL/raw/aviation/$TOPIC" \
  --master "$HDFS_URL/master/aviation" "${compact[@]}"

echo "== Files and size: raw (as archived) against master (one file per day)"
hdfs dfs -count -h "/raw/aviation/$TOPIC" /master/aviation
hdfs dfs -ls -R /master/aviation | grep -E 'parquet$' | tail -5 || true
