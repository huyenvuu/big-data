#!/usr/bin/env bash
# The CAP trade-off measured on three Cassandra nodes, each row stored on all three (RF=3).
#
#   bash cap/cap_test.sh up      start the three nodes (about 4 minutes)
#   bash cap/cap_test.sh run     the experiment; prints a table and writes docs/cap/results.md
#   bash cap/cap_test.sh down    remove the nodes and their data
#
# A network partition is made by disconnecting a node from the network: unlike stopping it, the
# node keeps running and keeps answering its own clients, which is the situation CAP is about.
# Every read and write is sent with cqlsh to one chosen node, which coordinates it.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
NET=aero-cap
declare -A IP=([1]=172.30.0.11 [2]=172.30.0.12 [3]=172.30.0.13)
OUT=docs/cap/results.md
KEY="'ATL'"

compose() { docker compose -f cap/docker-compose.yml -p aero-cap "$@"; }

cql() { # node level statement -> the value read, OK, or the error
  local out
  out="$(docker exec "cap-node$1" cqlsh --request-timeout=10 -e "CONSISTENCY $2; $3" 2>&1)" || true
  if grep -q "Unavailable" <<<"$out"; then
    local need alive
    need="$(grep -o "required_replicas[^0-9]*[0-9]*" <<<"$out" | grep -o '[0-9]*$')"
    alive="$(grep -o "alive_replicas[^0-9]*[0-9]*" <<<"$out" | grep -o '[0-9]*$')"
    echo "**refused** (Unavailable: needs $need copies, $alive reachable)"
  elif grep -qiE "timeout|timed out" <<<"$out"; then
    echo "timed out"
  elif grep -qiE "error|exception" <<<"$out"; then
    echo "error: $(grep -iE "error|exception" <<<"$out" | head -1 | cut -c1-80)"
  elif grep -q "delay15_rate" <<<"$out"; then
    echo "read **$(grep -A1 -e '^---' <<<"$out" | tail -1 | tr -d ' ')**"
  else
    echo "OK"
  fi
}
write() { cql "$1" "$2" "UPDATE cap.alerts SET delay15_rate = $3 WHERE origin = $KEY"; }
read_() { cql "$1" "$2" "SELECT delay15_rate FROM cap.alerts WHERE origin = $KEY"; }

down_seen() { # node others...: wait until the node sees each of the others as down (DN)
  local node=$1; shift
  for _ in $(seq 60); do
    local status all=1
    status="$(docker exec "cap-node$node" nodetool status 2>/dev/null)" || status=""
    for other in "$@"; do grep -q "^DN *${IP[$other]} " <<<"$status" || all=0; done
    [ "$all" = 1 ] && return
    sleep 2
  done
  echo "node$node never saw nodes $* as down" >&2
  return 1
}
all_up() {
  for _ in $(seq 90); do
    local ok=1
    for n in 1 2 3; do
      [ "$(docker exec "cap-node$n" nodetool status 2>/dev/null | grep -c '^UN')" = 3 ] || ok=0
    done
    [ "$ok" = 1 ] && return
    sleep 2
  done
  echo "the nodes did not all come back" >&2
  return 1
}
cut_off() { for n in "$@"; do docker network disconnect "$NET" "cap-node$n"; done; }
reconnect() { for n in "$@"; do docker network connect --ip "${IP[$n]}" "$NET" "cap-node$n"; done; }

rows=()
row() { # step, node, operation, level, result
  rows+=("| $1 | node$2 | $3 | $4 | $5 |")
  printf '%-4s node%s  %-18s %-7s %s\n' "$1" "$2" "$3" "$4" "$5"
}
try() { # step node level operation value
  local result
  if [ "$4" = write ]; then result="$(write "$2" "$3" "$5")"; row "$1" "$2" "write $5" "$3" "$result"
  else result="$(read_ "$2" "$3")"; row "$1" "$2" "read" "$3" "$result"; fi
}

run() {
  all_up
  docker exec cap-node1 cqlsh -e "
    DROP KEYSPACE IF EXISTS cap;
    CREATE KEYSPACE cap WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};
    CREATE TABLE cap.alerts (origin text PRIMARY KEY, delay15_rate double);"
  local started
  started="$(date '+%Y-%m-%d %H:%M')"

  echo "1. All three nodes connected"
  try 1 1 ALL write 0.20
  for n in 1 2 3; do try 1 "$n" ONE read; done

  echo "2. node3 cut off: the majority side (node1, node2) and the minority side (node3)"
  cut_off 3
  down_seen 1 3; down_seen 3 1 2
  try 2 1 ONE write 0.50
  try 2 1 QUORUM write 0.90
  try 2 1 ALL write 0.99
  try 2 1 QUORUM read
  try 2 3 ONE read
  try 2 3 QUORUM read
  try 2 3 QUORUM write 0.10

  echo "3. node3 connected again"
  reconnect 3
  all_up
  try 3 3 QUORUM read
  try 3 3 ONE read

  echo "4. node2 and node3 cut off: node1 alone"
  cut_off 2 3
  down_seen 1 2 3
  try 4 1 ONE write 0.70
  try 4 1 QUORUM write 0.75
  try 4 1 ONE read
  try 4 1 QUORUM read
  reconnect 2 3
  all_up
  try 5 2 QUORUM read
  try 5 2 ALL read

  {
    echo "# CAP experiment: results"
    echo
    echo "Run $started with \`bash cap/cap_test.sh run\`. Three Cassandra 4.1 nodes, replication factor 3,"
    echo "one row \`cap.alerts\` with key ATL. Each operation is coordinated by the node in the second column."
    echo "Steps: 1 all connected; 2 node3 cut off; 3 node3 back; 4 node1 alone; 5 everyone back."
    echo
    echo "| Step | Sent to | Operation | Consistency | Result |"
    echo "|---|---|---|---|---|"
    printf '%s\n' "${rows[@]}"
  } >"$OUT"
  echo "Written to $OUT"
}

case "${1:-}" in
  up) compose up -d --wait; docker exec cap-node1 nodetool status | grep -E '^(UN|DN)' ;;
  run) run ;;
  down) compose down -v ;;
  *) sed -n 2,6p "$0"; exit 1 ;;
esac
