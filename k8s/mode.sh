#!/usr/bin/env bash
# Choose what shares the cluster with Kafka and Spark. HDFS and Cassandra together, with three Kafka
# brokers and a Spark job, did not fit in 7.7 GB (see docs/cluster/README.md#memory), so one runs at a time.
#
#   bash k8s/mode.sh hdfs      HDFS holds the history and the checkpoint; Cassandra is stopped
#   bash k8s/mode.sh serving   Cassandra serves the results; HDFS is stopped (the history is read from disk)
#
# The blocks and the tables stay on the nodes' disks while a service is stopped.
set -euo pipefail
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)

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
  "${KUBECTL[@]}" scale deployment hdfs-client --replicas=0 >/dev/null
  "${KUBECTL[@]}" scale statefulset datanode namenode --replicas=0 >/dev/null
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
cassandra_off() { "${KUBECTL[@]}" scale statefulset cassandra --replicas=0 >/dev/null; }

case "${1:-}" in
  hdfs) cassandra_off; hdfs_on; echo "HDFS mode: run HDFS=1 bash k8s/stream-demo.sh" ;;
  serving) hdfs_off; cassandra_on; echo "Serving mode: run CASSANDRA=1 bash k8s/stream-demo.sh" ;;
  *) sed -n 2,9p "$0"; exit 1 ;;
esac
