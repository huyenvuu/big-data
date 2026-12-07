#!/usr/bin/env bash
# A local Kubernetes cluster for the pipeline, made of containers with kind.
#
#   bash k8s/cluster.sh up <master dataset folder> <shared folder>
#   bash k8s/cluster.sh image      rebuild the Spark image after a code change
#   bash k8s/cluster.sh down       delete the cluster (the shared folder is kept)
#
# Needs Docker with about 8 GB of memory, kubectl, and kind (on PATH, or set KIND).
set -euo pipefail
cd "$(dirname "$0")/.."
# Git Bash on Windows: do not rewrite /data and similar into Windows paths
export MSYS_NO_PATHCONV=1

KIND="${KIND:-kind}"
KUBECTL=(kubectl --context kind-aero)

host_path() { # the form Docker expects, also from Git Bash
  if command -v cygpath >/dev/null; then cygpath -ma "$1"; else realpath "$1"; fi
}

image() {
  docker build -f k8s/spark.Dockerfile -t aero-spark:latest .
  "$KIND" load docker-image aero-spark:latest --name aero
}

up() {
  local master="${1:?master dataset folder}" shared="${2:?shared folder}"
  [ -d "$master/flights" ] || { echo "$master has no flights/ folder (run batch.ingest_history first)" >&2; exit 1; }
  mkdir -p "$shared/spark-events"

  clusters="$("$KIND" get clusters 2>/dev/null || true)"
  if ! grep -qx aero <<<"$clusters"; then
    local config
    config="$(mktemp)"
    sed "s|SHARED_DIR|$(host_path "$shared")|" k8s/kind-cluster.yaml >"$config"
    "$KIND" create cluster --config "$(host_path "$config")"
    rm -f "$config"
  fi
  image

  # The dataset is copied to each worker's own disk, as a distributed file system would keep a local replica
  for node in $("$KIND" get nodes --name aero | grep worker); do
    if ! docker exec "$node" test -d /data/history/flights; then
      echo "Copying the dataset to $node"
      docker exec "$node" mkdir -p /data/history
      docker cp "$(host_path "$master")/flights" "$node:/data/history/flights"
      docker cp "$(host_path "$master")/manifest" "$node:/data/history/manifest"
      docker exec "$node" chmod -R a+rX /data
    fi
  done

  "${KUBECTL[@]}" apply -f k8s/base.yaml -f k8s/kafka.yaml
  "${KUBECTL[@]}" -n aero rollout restart deployment spark-client history-server
  "${KUBECTL[@]}" -n aero rollout status deployment spark-client --timeout=180s
  "${KUBECTL[@]}" -n aero rollout status deployment history-server --timeout=180s
  "${KUBECTL[@]}" -n aero rollout status statefulset kafka --timeout=300s
  "${KUBECTL[@]}" get nodes -o wide
  "${KUBECTL[@]}" -n aero get pods -o wide
}

case "${1:-}" in
  up) shift; up "$@" ;;
  image) image; "${KUBECTL[@]}" -n aero rollout restart deployment spark-client history-server ;;
  down) "$KIND" delete cluster --name aero ;;
  *) sed -n 2,9p "$0"; exit 1 ;;
esac
