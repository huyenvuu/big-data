#!/usr/bin/env bash
# Choose what shares the cluster with Kafka and Spark. HDFS and Cassandra together, with three Kafka
# brokers and a Spark job, did not fit in 7.7 GB (see docs/cluster/README.md#memory), so one runs at a time.
#
#   bash k8s/mode.sh hdfs      HDFS holds the history and the checkpoint; Cassandra and Elasticsearch are stopped
#   bash k8s/mode.sh serving   Cassandra serves the results; HDFS and Elasticsearch are stopped
#   bash k8s/mode.sh elk       Elasticsearch and Kibana serve the results; HDFS and Cassandra are stopped
#
# The blocks, tables and indices stay on the nodes' disks while a service is stopped.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)

stop() { # kind name...: scale to zero what has been deployed, skip what never was
  local kind="$1"
  shift
  for name in "$@"; do
    if "${KUBECTL[@]}" get "$kind" "$name" >/dev/null 2>&1; then
      "${KUBECTL[@]}" scale "$kind" "$name" --replicas=0 >/dev/null
    fi
  done
}

hdfs_on() {
  "${KUBECTL[@]}" scale statefulset namenode --replicas=1 >/dev/null
  "${KUBECTL[@]}" scale statefulset datanode --replicas=3 >/dev/null
  "${KUBECTL[@]}" scale deployment hdfs-client --replicas=1 >/dev/null
  "${KUBECTL[@]}" rollout status statefulset namenode --timeout=300s
  "${KUBECTL[@]}" rollout status statefulset datanode --timeout=300s
  "${KUBECTL[@]}" rollout status deployment hdfs-client --timeout=180s
  "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs dfsadmin -safemode wait
}
hdfs_off() {
  stop deployment hdfs-client
  stop statefulset datanode namenode
}
cassandra_on() {
  "${KUBECTL[@]}" scale statefulset cassandra --replicas=1 >/dev/null
  "${KUBECTL[@]}" rollout status statefulset cassandra --timeout=420s
  for _ in $(seq 30); do # the port opens a little before queries are answered
    "${KUBECTL[@]}" exec cassandra-0 -- cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1 && return
    sleep 5
  done
  echo "Cassandra does not answer" >&2
  return 1
}
cassandra_off() { stop statefulset cassandra; }
elk_on() {
  "${KUBECTL[@]}" apply -f k8s/elk.yaml >/dev/null
  "${KUBECTL[@]}" scale statefulset elasticsearch --replicas=1 >/dev/null
  "${KUBECTL[@]}" scale deployment kibana --replicas=1 >/dev/null
  "${KUBECTL[@]}" rollout status statefulset elasticsearch --timeout=420s
  "${KUBECTL[@]}" rollout status deployment kibana --timeout=420s
  bash elasticsearch/setup.sh cluster
}
elk_off() {
  stop deployment kibana
  stop statefulset elasticsearch
}

case "${1:-}" in
  hdfs) cassandra_off; elk_off; hdfs_on; echo "HDFS mode: run HDFS=1 bash k8s/stream-demo.sh" ;;
  serving) hdfs_off; elk_off; cassandra_on; echo "Serving mode: run CASSANDRA=1 bash k8s/stream-demo.sh" ;;
  elk) hdfs_off; cassandra_off; elk_on; echo "ELK mode: run ELASTIC=1 bash k8s/stream-demo.sh" ;;
  *) sed -n 2,9p "$0"; exit 1 ;;
esac
