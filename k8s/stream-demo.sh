#!/usr/bin/env bash
# The speed layer on the cluster: replay historical flights into Kafka, compute the windowed
# statistics with Spark, and check them against a batch computation of the same flights.
#
#   bash k8s/stream-demo.sh                      one week around the July 2024 IT outage
#   KILL_EXECUTOR=1 bash k8s/stream-demo.sh      also delete an executor while it works
#   START=2024-01-12 END=2024-01-16 bash k8s/stream-demo.sh
#
# Alerts need the batch views: run k8s/benchmark.sh, or serving/local_serving.py on the cluster, first.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
START="${START:-2024-07-15}" END="${END:-2024-07-21}"
BOOTSTRAP=kafka-0.kafka.aero.svc.cluster.local:9092
TOPIC=aviation.replay
topics() { "${KUBECTL[@]}" exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }

stage() { # where the run stands, shown by the dashboard
  "${KUBECTL[@]}" exec deploy/spark-client -- \
    sh -c "echo '{\"stage\": \"$1\", \"time\": $(date +%s)}' >>/shared/stream/status.jsonl"
}

"${KUBECTL[@]}" rollout status statefulset kafka --timeout=180s >/dev/null
"${KUBECTL[@]}" exec deploy/spark-client -- sh -c 'rm -rf /shared/stream && mkdir -p /shared/stream'
stage topic
trap 'code=$?; [ "$code" -eq 0 ] || stage failed || true' EXIT
topics --delete --if-exists --topic "$TOPIC" >/dev/null
sleep 5
topics --create --topic "$TOPIC" --partitions 3 --replication-factor 1 >/dev/null

stage replay
"${KUBECTL[@]}" exec deploy/spark-client -- python3 -m streaming.replay --master /data/history \
  --bootstrap "$BOOTSTRAP" --start "$START" --end "$END" --duplicate-fraction 0.02 \
  --progress /shared/stream/replay.json

baseline=()
if "${KUBECTL[@]}" exec deploy/spark-client -- test -d /shared/serving/batch_route; then
  baseline=(--baseline /shared/serving/batch_route)
fi
job() {
  bash k8s/submit.sh stream 2 streaming/window_stats.py --bootstrap "$BOOTSTRAP" --topic "$TOPIC" \
    --output /shared/stream --available-now --max-offsets 10000 "${baseline[@]}"
}

stage stream
if [ -n "${KILL_EXECUTOR:-}" ]; then
  job &
  running=$!
  written() { "${KUBECTL[@]}" exec deploy/spark-client -- sh -c 'ls /shared/stream/airport_windows 2>/dev/null | wc -l'; }
  until [ "$(written)" -ge 4 ]; do
    kill -0 "$running" 2>/dev/null || { echo "The job ended before an executor could be deleted" >&2; exit 1; }
    sleep 2
  done
  before="$("${KUBECTL[@]}" get pods -l spark-role=executor -o wide)"
  victim="$("${KUBECTL[@]}" get pods -l spark-role=executor -o name | head -1)"
  "${KUBECTL[@]}" delete "$victim" --wait=false
  stage executor_deleted
  sleep 20
  after="$("${KUBECTL[@]}" get pods -l spark-role=executor -o wide)"
  wait "$running"
  printf 'Executors before deleting %s:\n%s\n\nExecutors 20 s later:\n%s\n' "$victim" "$before" "$after" |
    "${KUBECTL[@]}" exec -i deploy/spark-client -- tee /shared/stream/executor_failure.txt
else
  job
fi

stage verify
SPARK_CONF="--conf spark.driver.memoryOverhead=1g" bash k8s/submit.sh stream-verify 2 streaming/verify.py \
  --master /data/history --start "$START" --end "$END" --output /shared/stream
stage done
"${KUBECTL[@]}" exec deploy/spark-client -- cat /shared/stream/verification.json
