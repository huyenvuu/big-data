#!/usr/bin/env bash
# The web UIs of the cluster, all on 127.0.0.1 of this machine.
#
#   bash k8s/ui.sh                  which UIs answer now, their address, how to start the others
#   bash k8s/ui.sh open [NAME...]   start NAME if ui.sh can, then open it in the browser (no NAME: all that answer)
#   bash k8s/ui.sh close NAME...    stop what ui.sh started (kafka, spark)
#
# ui.sh starts only the light pieces: Kafka UI (0 replicas until opened) and a port-forward to the
# Spark UI of the running streaming app. Airflow, HDFS and the dashboard have their own scripts.
# Kafka brokers and Cassandra have no web UI of their own: Kafka UI shows the brokers.
set -euo pipefail
cd "$(dirname "$0")/.."
KUBECTL=(kubectl --context kind-aero -n aero)
STATE="${AERO_UI_STATE:-out/.ui}"   # pid and log of the port-forward
WAIT="${AERO_UI_WAIT:-90}"          # seconds to wait for a UI ui.sh started

# name|port|what it shows|how to start it. node:N is a node port: kind maps it to a host port chosen
# when the cluster was made (8080, 8081, 18080, 9870 unless AERO_PORT_<port> moved it), read from Docker.
UIS=(
  "airflow|node:30080|DAG runs, task logs (user admin, password: bash k8s/airflow.sh password)|bash k8s/airflow.sh up"
  "kafka|node:30081|topics, partitions, in-sync replicas, messages (read-only)|bash k8s/ui.sh open kafka"
  "spark|4040|the running streaming app: jobs, Structured Streaming tab|bash k8s/demo.sh start; bash k8s/ui.sh open spark"
  "history|node:31808|every Spark application, finished or running|bash k8s/cluster.sh up"
  "hdfs|node:30870|NameNode: DataNodes, blocks, files|bash k8s/hdfs.sh up"
  "dashboard|8501|Streamlit dashboard|docker run ... aero-dashboard (README, Run on a Kubernetes cluster)"
)

field() { # field NAME INDEX
  local ui name rest
  for ui in "${UIS[@]}"; do
    IFS='|' read -r name rest <<<"$ui"
    [ "$name" = "$1" ] && { cut -d'|' -f"$2" <<<"$ui"; return; }
  done
  echo "unknown UI: $1 (one of: $(names))" >&2
  exit 2
}
names() { local ui; for ui in "${UIS[@]}"; do printf '%s ' "${ui%%|*}"; done; }
host_port() {
  local port
  port="$(field "$1" 2)"
  case "$port" in
    node:*) docker port aero-control-plane "${port#node:}/tcp" 2>/dev/null | sed -n 's/^127\.0\.0\.1:\([0-9]*\)$/\1/p' | head -n 1 ;;
    *) echo "$port" ;;
  esac
}
url() { local port; port="$(host_port "$1")"; echo "http://127.0.0.1:${port:-?}"; }
listening() { # something answers HTTP on the UI's port; nothing answers a node port no cluster maps
  [ -n "$(host_port "$1")" ] && curl -s -o /dev/null -m 2 -w '%{http_code}' "$(url "$1")" >/dev/null 2>&1
}
answers() { # 4040 is Spark's default, so other programs on this machine may hold it: ask Spark's REST API
  listening "$1" || return 1
  [ "$1" != spark ] || curl -s -m 2 "$(url spark)/api/v1/applications" 2>/dev/null | grep -q '"id"'
}
taken() { # the port answers, but not as the UI: a port-forward to it would fail
  ! answers "$1" && listening "$1"
}

wait_for() {
  local _
  for _ in $(seq "$WAIT"); do answers "$1" && return; sleep 1; done
  echo "$1 does not answer on $(url "$1") after ${WAIT} s" >&2
  exit 1
}

list() {
  local name
  for name in $(names); do
    if answers "$name"; then
      printf '%-10s up    %-24s %s\n' "$name" "$(url "$name")" "$(field "$name" 3)"
    elif taken "$name"; then
      printf '%-10s taken %-24s another program answers there, not %s\n' "$name" "$(url "$name")" "$name"
    else
      printf '%-10s off   %-24s start: %s\n' "$name" "$(url "$name")" "$(field "$name" 4)"
    fi
  done
}

start_kafka() {
  "${KUBECTL[@]}" get deploy kafka-ui >/dev/null 2>&1 || "${KUBECTL[@]}" apply -f k8s/kafka-ui.yaml >/dev/null
  "${KUBECTL[@]}" scale deploy/kafka-ui --replicas=1 >/dev/null
  wait_for kafka
}

stop_forward() { # kubectl port-forward outlives the driver it forwards to and keeps port 4040
  local pid
  [ -f "$STATE/spark.pid" ] || return 0
  pid="$(cat "$STATE/spark.pid")"
  # after a reboot the pid may be another process's: kill it only if it is still our port-forward
  if tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null | grep -q 'port-forward'; then kill "$pid" 2>/dev/null || true; fi
  rm -f "$STATE/spark.pid"
}

start_spark() { # a port-forward to the newest running driver, preferring the demo's `live`
  local drivers driver
  drivers="$("${KUBECTL[@]}" get pods -l spark-role=driver --field-selector=status.phase=Running \
    --sort-by=.metadata.creationTimestamp -o name)"
  driver="$(grep -x 'pod/live-driver' <<<"$drivers" || tail -n 1 <<<"$drivers")"
  if [ -z "$driver" ]; then
    echo "no Spark app is running; start one: bash k8s/demo.sh start" >&2
    exit 1
  fi
  mkdir -p "$STATE"
  stop_forward
  if taken spark; then
    echo "port 4040 is held by another program (not a Spark UI): stop it, then: bash k8s/ui.sh open spark" >&2
    exit 1
  fi
  "${KUBECTL[@]}" port-forward --address 127.0.0.1 "$driver" 4040:4040 >"$STATE/spark.log" 2>&1 &
  echo $! >"$STATE/spark.pid"
  echo "spark: port-forward to $driver (log $STATE/spark.log)"
  wait_for spark
}

open_ui() {
  local name="$1"
  field "$name" 1 >/dev/null
  if ! answers "$name"; then
    case "$name" in
      kafka) start_kafka ;;
      spark) start_spark ;;
      *) echo "$name is off; start it: $(field "$name" 4)" >&2; exit 1 ;;
    esac
  fi
  echo "$name: $(url "$name")"
  if command -v xdg-open >/dev/null; then xdg-open "$(url "$name")" >/dev/null 2>&1 || true; fi
}

close_ui() {
  case "$1" in
    kafka) "${KUBECTL[@]}" scale deploy/kafka-ui --replicas=0 >/dev/null; echo "kafka: scaled to 0" ;;
    spark) stop_forward; echo "spark: port-forward stopped" ;;
    *) field "$1" 1 >/dev/null; echo "$1 was not started by ui.sh; stop it with its own script" >&2; exit 1 ;;
  esac
}

case "${1:-list}" in
  list) list ;;
  open)
    shift
    if [ $# -eq 0 ]; then
      for name in $(names); do if answers "$name"; then open_ui "$name"; fi; done
    else
      for name in "$@"; do open_ui "$name"; done
    fi ;;
  close) shift; [ $# -gt 0 ] || { sed -n 2,10p "$0" >&2; exit 2; }; for name in "$@"; do close_ui "$name"; done ;;
  *) sed -n 2,10p "$0" >&2; exit 2 ;;
esac
