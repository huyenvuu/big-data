#!/usr/bin/env bash
# HDFS on the local cluster. Needs `bash k8s/cluster.sh up` first.
#
#   bash k8s/hdfs.sh up       start HDFS and copy the master dataset into it
#   bash k8s/hdfs.sh status   DataNodes, and the health of the dataset's blocks
#   bash k8s/hdfs.sh down     remove HDFS (the blocks stay on the nodes until the cluster is deleted)
#
# Web UI of the NameNode: http://localhost:9870 (AERO_PORT_9870 if cluster.sh up moved it)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KIND="${KIND:-kind}"
KUBECTL=(kubectl --context kind-aero -n aero)
IMAGE=apache/hadoop:3.3.6
# shellcheck source=k8s/images.sh
source k8s/images.sh

status() {
  "${KUBECTL[@]}" get pods -l 'app in (namenode,datanode,hdfs-client)' -o wide
  "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs dfsadmin -report | grep -E '^(Live|Dead) datanodes|^Name:|^DFS Used%|Under replicated|Missing blocks:'
  "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs fsck /history 2>/dev/null |
    grep -E 'Total size|Total files|Total blocks|Under-replicated|Missing replicas|Corrupt blocks|Average block replication|is HEALTHY|is CORRUPT'
}

up() {
  # Only the workers run pods. The tag is a pinned release, so a worker that has it has this image:
  # a rerun copies nothing (load_image: k8s/images.sh)
  local node missing=()
  for node in $("$KIND" get nodes --name aero | grep worker); do
    [ -n "$(node_image "$node" "$IMAGE")" ] || missing+=("$node")
  done
  if [ "${#missing[@]}" -gt 0 ]; then
    docker image inspect "$IMAGE" >/dev/null 2>&1 || docker pull "$IMAGE"
    load_image "$IMAGE" "${missing[@]}"
  else
    echo "$IMAGE is on every worker already"
  fi
  "${KUBECTL[@]}" apply -f k8s/hdfs.yaml
  "${KUBECTL[@]}" rollout status statefulset namenode --timeout=300s
  "${KUBECTL[@]}" rollout status statefulset datanode --timeout=300s
  "${KUBECTL[@]}" rollout status deployment hdfs-client --timeout=180s
  "${KUBECTL[@]}" delete job hdfs-load --ignore-not-found --wait >/dev/null
  "${KUBECTL[@]}" apply -f k8s/hdfs-load.yaml
  if ! "${KUBECTL[@]}" wait --for=condition=complete job/hdfs-load --timeout=900s; then
    "${KUBECTL[@]}" logs job/hdfs-load --tail=40 >&2
    exit 1
  fi
  "${KUBECTL[@]}" logs job/hdfs-load --tail=3
  status
}

case "${1:-}" in
  up) up ;;
  status) status ;;
  down) "${KUBECTL[@]}" delete -f k8s/hdfs.yaml --ignore-not-found ;;
  *) sed -n 2,8p "$0"; exit 1 ;;
esac
