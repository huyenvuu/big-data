#!/usr/bin/env bash
# The long-running streaming apps of the demo: start them, stop them, or reset everything the
# speed layer remembers, in the one order that works.
#
#   bash k8s/demo.sh start     submit every app in APPS and return once its driver runs
#   bash k8s/demo.sh stop      delete the drivers and wait until their executors are gone
#   bash k8s/demo.sh reset     stop, stop a running replay, recreate the topic, delete the stream
#                              output, checkpoints and published boundary, start again
#   HDFS=1 bash k8s/demo.sh …  checkpoints in HDFS (k8s/hdfs.sh up), as in stream-demo.sh
#
# Why reset has an order: a query restarted on its old checkpoint keeps its old watermark and
# offsets, so after the topic is recreated it either fails or drops every new message as too late.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
BOOTSTRAP="$(printf 'kafka-%s.kafka.aero.svc.cluster.local:9092,' 0 1 2)"
BOOTSTRAP="${BOOTSTRAP%,}"
TOPIC=aviation.replay
MEMORY="--conf spark.executor.memory=${EXECUTOR_MEMORY:-768m}"
checkpoint=()
if [ -n "${HDFS:-}" ]; then
  checkpoint=(--checkpoint hdfs://namenode-0.namenode.aero.svc.cluster.local:8020/checkpoints/stream)
fi

# name|executors|file|arguments (split on spaces). Names differ from stream-demo.sh's, whose
# submit would otherwise delete a driver of the same name. window_stats runs with its default trigger,
# a micro-batch every 5 seconds, until it is stopped.
APPS=(
  "live|2|streaming/window_stats.py|--bootstrap $BOOTSTRAP --topic $TOPIC --output /shared/stream"
)

start() {
  local app name executors file args
  for app in "${APPS[@]}"; do
    IFS='|' read -r name executors file args <<<"$app"
    # shellcheck disable=SC2086 # the arguments are meant to split
    set -- $args
    DETACH=1 SPARK_CONF="$MEMORY" bash k8s/submit.sh "$name" "$executors" "$file" "$@" "${checkpoint[@]}"
  done
}

stop() {
  "${KUBECTL[@]}" delete pod -l aero-stream=true --ignore-not-found --wait >/dev/null
  for _ in $(seq 90); do # executors belong to their driver and go once it is gone; other jobs' stay
    [ -z "$("${KUBECTL[@]}" get pods -l aero-stream=true -o name 2>/dev/null)" ] && return
    sleep 2
  done
  echo "Executors still running after 180 s" >&2
  exit 1
}

# Airflow runs that would act on the old topic after the reset: a replay retried into the new topic,
# or a batch cycle publishing a boundary computed from the old one. Between two attempts a run has no
# pod, so ask Airflow, not only Kubernetes.
airflow_busy() {
  local pods dag runs
  pods="$("${KUBECTL[@]}" get pods -l 'aero-job in (replay,compute_boundary,publish)' -o name)" || return 0
  [ -z "$pods" ] || { echo "job pods: $pods"; return 0; }
  kubectl --context kind-aero get namespace airflow >/dev/null 2>&1 || return 1
  for dag in aero_replay aero_batch_cycle; do
    for state in queued running; do
      runs="$(kubectl --context kind-aero -n airflow exec statefulset/airflow-scheduler -c scheduler -- \
        airflow dags list-runs "$dag" --state "$state" -o plain 2>/dev/null)" || { echo "cannot ask Airflow"; return 0; }
      grep -q "^${dag}[[:space:]]" <<<"$runs" && { echo "$dag has a $state run"; return 0; }
    done
  done
  return 1
}

reset() {
  local busy
  if busy="$(airflow_busy)"; then
    echo "Not resetting, $busy: mark the run failed in Airflow (or wait for it) first" >&2
    exit 1
  fi
  stop
  # SIGTERM makes the replay flush its buffer: wait until it has exited, or its last messages
  # could land in the recreated topic. "[s]treaming" keeps the pattern from matching this shell itself
  "${KUBECTL[@]}" exec deploy/spark-client -- sh -c \
    'pkill -f "[s]treaming.replay"; for _ in $(seq 60); do pgrep -f "[s]treaming.replay" >/dev/null || exit 0; sleep 1; done; exit 1' ||
    { echo "The replay is still running after 60 s" >&2; exit 1; }
  bash k8s/topics.sh recreate "$TOPIC"
  # the published boundary belongs to the old topic's day_closed markers: clear it at a new epoch, so a
  # batch cycle that computed from the old topic cannot publish over the new one (streaming/boundary.py)
  "${KUBECTL[@]}" exec deploy/spark-client -- sh -c \
    'rm -rf /shared/stream && python3 -m streaming.boundary reset --published /shared/views/boundary.json'
  # an HDFS checkpoint left from an HDFS=1 run would bring back its old watermark, whatever HDFS says now
  if "${KUBECTL[@]}" get deployment hdfs-client >/dev/null 2>&1; then
    "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs dfs -rm -r -f -skipTrash /checkpoints/stream >/dev/null
  fi
  start
}

case "${1:-}" in
  start) start ;;
  stop) stop ;;
  reset) reset ;;
  # for scripts that recreate the topic too (benchmarks/kafka/worker_loss.sh): exit 1 with the reason
  idle) if busy="$(airflow_busy)"; then echo "$busy"; exit 1; fi ;;
  *) echo "usage: $0 start | stop | reset | idle" >&2; exit 2 ;;
esac
