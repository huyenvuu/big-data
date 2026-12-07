#!/usr/bin/env bash
# Lose a DataNode: read the whole history while it is gone, watch HDFS make the lost copies
# again on the other two nodes, then bring it back. Needs `bash k8s/hdfs.sh up`.
set -euo pipefail
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
hdfs() { "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs "$@"; }
health() {
  hdfs dfsadmin -report | grep -E '^(Live|Dead) datanodes' || true
  hdfs fsck /history 2>/dev/null | grep -E 'Total blocks|Under-replicated blocks|Missing replicas|Average block replication|is HEALTHY|is CORRUPT'
}
read_all() { # every byte of every monthly file, as one checksum
  "${KUBECTL[@]}" exec deploy/hdfs-client -- bash -c 'set -o pipefail; hdfs dfs -cat "/history/flights/*.parquet" | md5sum' |
    cut -d' ' -f1
}
check_read() {
  local started found
  started=$(date +%s)
  found="$(read_all)"
  echo "Read all of /history/flights in $(($(date +%s) - started)) s, md5 $found"
  [ "$found" = "$original" ] || { echo "It differs from the original files: $original" >&2; return 1; }
  echo "Same as the original files"
}
# grep without -q reads to the end, so kubectl is not cut off while it writes
dead() { hdfs dfsadmin -report | grep -E '^Dead datanodes \(1\)' >/dev/null; }
repaired() { hdfs fsck /history 2>/dev/null | grep -E 'Under-replicated blocks:[[:space:]]+0 ' >/dev/null; }
wait_for() { # seconds, command
  local started=$SECONDS
  until "${@:2}"; do
    [ $((SECONDS - started)) -lt "$1" ] || { echo "Timed out waiting for: $2" >&2; return 1; }
    sleep 3
  done
  echo "after $((SECONDS - started)) s"
}

echo "== Checksum of the original files on a worker's disk"
original="$("${KUBECTL[@]}" exec deploy/spark-client -- sh -c 'cat /data/history/flights/*.parquet | md5sum' | cut -d' ' -f1)"
echo "$original"
echo "== One monthly file: its block, and the nodes that hold the two copies"
hdfs fsck /history/flights/2024_07.parquet -files -blocks -locations 2>/dev/null | grep -E '^/history|blk_'

echo "== Before"
health
check_read

echo "== Removing datanode-2"
trap '"${KUBECTL[@]}" scale statefulset datanode --replicas=3 >/dev/null' EXIT
"${KUBECTL[@]}" scale statefulset datanode --replicas=2 >/dev/null
"${KUBECTL[@]}" wait --for=delete pod/datanode-2 --timeout=120s >/dev/null

echo "== Reading right away, before the NameNode has noticed (the first attempt to reach it times out)"
check_read

echo "== Waiting for the NameNode to declare it dead"
wait_for 180 dead
health

echo "== Waiting for the lost copies to be made again"
wait_for 600 repaired
health
check_read

echo "== Bringing datanode-2 back"
"${KUBECTL[@]}" scale statefulset datanode --replicas=3 >/dev/null
"${KUBECTL[@]}" rollout status statefulset datanode --timeout=180s
sleep 20
health
