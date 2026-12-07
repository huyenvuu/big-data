#!/usr/bin/env bash
# Cassandra on the local cluster. Needs `bash k8s/cluster.sh up` first.
#
#   bash k8s/cassandra.sh up              start Cassandra and create the tables
#   bash k8s/cassandra.sh query "SELECT ..."
#   bash k8s/cassandra.sh down            remove Cassandra (its volume is kept)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)

up() {
  "${KUBECTL[@]}" apply -f k8s/cassandra.yaml
  "${KUBECTL[@]}" rollout status statefulset cassandra --timeout=420s
  # The port opens a little before queries are answered
  for _ in $(seq 30); do
    "${KUBECTL[@]}" exec -i cassandra-0 -- cqlsh <streaming/cassandra_schema.cql && break
    sleep 5
  done
  "${KUBECTL[@]}" exec cassandra-0 -- cqlsh -e "DESCRIBE KEYSPACE aero" | grep -E '^CREATE|PRIMARY KEY'
}

case "${1:-}" in
  up) up ;;
  query) "${KUBECTL[@]}" exec cassandra-0 -- cqlsh -e "${2:?query}" ;;
  down) "${KUBECTL[@]}" delete -f k8s/cassandra.yaml --ignore-not-found ;;
  *) sed -n 2,6p "$0"; exit 1 ;;
esac
