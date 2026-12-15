#!/usr/bin/env bash
# Absorb the stream's closed days into the master dataset in HDFS (batch/absorb.py): the flights of
# /raw/aviation/<topic> become months of /history, read by k8s/batch-layer.sh like any BTS month.
# Needs HDFS (k8s/hdfs.sh up) and the topic archived first (k8s/archiver.sh).
#
#   bash k8s/absorb.sh                         every day the archive has closed on all partitions
#   BOUNDARY=2026-07-15 bash k8s/absorb.sh     through this day only (refused if the archive has not closed it)
#   DRY_RUN=1 bash k8s/absorb.sh               show the months and their flights, write nothing
#   TOPIC=aviation.replay MASTER_END=2026-06-30 bash k8s/absorb.sh
#
# k8s/hdfs-load.yaml leaves /history closed to the Spark user; this opens the folders absorb writes,
# as the prepare_hdfs step of the Airflow DAGs does.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
HDFS_URL=hdfs://namenode-0.namenode.aero.svc.cluster.local:8020
TOPIC="${TOPIC:-aviation.replay}"
hdfs() { "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs "$@"; }

# flights/ and manifest/ take the new month files; _absorb/ is where Spark writes a month before it
# is moved into flights/ (made by absorb itself, inside /history, hence /history is opened too)
hdfs dfs -mkdir -p /history/flights /history/manifest
hdfs dfs -chmod 777 /history /history/flights /history/manifest

args=(--raw "$HDFS_URL/raw/aviation/$TOPIC" --history "$HDFS_URL/history"
      --master-end "${MASTER_END:-2026-06-30}")
[ -n "${BOUNDARY:-}" ] && args+=(--boundary "$BOUNDARY")
[ -n "${DRY_RUN:-}" ] && args+=(--dry-run)
bash k8s/submit.sh absorb 1 batch/absorb.py "${args[@]}"

echo "== Months made from the stream (manifest source \"stream\")"
hdfs dfs -ls /history/manifest | awk '{print $NF}' | grep -E '/20(2[6-9]|[3-9][0-9])_[0-9]{2}\.json$' |
  while read -r manifest; do hdfs dfs -cat "$manifest"; echo; done | grep '"stream"' || echo "(none)"
