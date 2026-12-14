#!/usr/bin/env bash
# The speed layer on the cluster: replay historical flights into Kafka, compute the windowed
# statistics with Spark, and check them against a batch computation of the same flights.
#
#   bash k8s/stream-demo.sh                      one week around the July 2024 IT outage
#   KILL_EXECUTOR=1 bash k8s/stream-demo.sh      also delete an executor while it works
#   START=2024-01-12 END=2024-01-16 bash k8s/stream-demo.sh
#   HDFS=1 bash k8s/stream-demo.sh               history and checkpoint in HDFS (k8s/hdfs.sh up)
#   KILL_BROKER=1 bash k8s/stream-demo.sh        kill a Kafka broker while the replay is sending
#   CASSANDRA=1 bash k8s/stream-demo.sh          serve the results from Cassandra too (k8s/cassandra.sh up)
#   ELASTIC=1 bash k8s/stream-demo.sh            index the results in Elasticsearch for Kibana (k8s/mode.sh elk)
#   SCORE=1 bash k8s/stream-demo.sh              also score each flight with the delay model in /shared/delay_model
#
# Alerts need the batch views: run k8s/benchmark.sh, or serving/local_serving.py on the cluster, first.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
START="${START:-2024-07-15}" END="${END:-2024-07-21}"
BOOTSTRAP="$(printf 'kafka-%s.kafka.aero.svc.cluster.local:9092,' 0 1 2)"
BOOTSTRAP="${BOOTSTRAP%,}"
TOPIC=aviation.replay
MASTER=/data/history
checkpoint=()
score_checkpoint=(--checkpoint /shared/stream/checkpoint/score)
if [ -n "${HDFS:-}" ]; then
  hdfs=hdfs://namenode-0.namenode.aero.svc.cluster.local:8020
  MASTER="$hdfs/history"
  checkpoint=(--checkpoint "$hdfs/checkpoints/stream")
  score_checkpoint=(--checkpoint "$hdfs/checkpoints/score")
fi
store=()
if [ -n "${CASSANDRA:-}" ]; then
  store=(--cassandra cassandra.aero.svc.cluster.local)
fi
search=()
if [ -n "${ELASTIC:-}" ]; then
  search=(--elasticsearch elasticsearch.aero.svc.cluster.local:9200)
fi
INDICES=aero-airport-windows,aero-airline-windows,aero-alerts,aero-delay-predictions
# Small executors leave room for Kafka, HDFS and Cassandra on one machine
MEMORY="--conf spark.executor.memory=${EXECUTOR_MEMORY:-768m}"
# Through a broker that is up: the one this script kills, or one on a stopped machine, may be kafka-0
topics() { "${KUBECTL[@]}" exec "$(bash k8s/topics.sh broker)" -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@"; }

stage() { # where the run stands, shown by the dashboard
  "${KUBECTL[@]}" exec deploy/spark-client -- \
    sh -c "echo '{\"stage\": \"$1\", \"time\": $(date +%s)}' >>/shared/stream/status.jsonl"
}

"${KUBECTL[@]}" rollout status statefulset kafka --timeout=180s >/dev/null
if [ -n "$("${KUBECTL[@]}" get pods -l aero-stream=true -o name 2>/dev/null)" ]; then
  echo "The long-running demo apps are up and use the same topic and folder: bash k8s/demo.sh stop first" >&2
  exit 1
fi
if ! busy="$(bash k8s/demo.sh idle)"; then # an Airflow replay or batch cycle on the topic recreated below
  echo "Not recreating $TOPIC, $busy: mark the run failed in Airflow (or wait for it) first" >&2
  exit 1
fi
"${KUBECTL[@]}" exec deploy/spark-client -- sh -c 'rm -rf /shared/stream && mkdir -p /shared/stream'
stage topic
# shellcheck disable=SC2154 # code is set inside the trap
trap 'code=$?; [ "$code" -eq 0 ] || stage failed || true' EXIT
if [ -n "${HDFS:-}" ]; then # the topic starts empty, so the checkpoint must too
  "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs dfs -rm -r -f -skipTrash /checkpoints/stream /checkpoints/score >/dev/null
fi
if [ -n "${ELASTIC:-}" ]; then # as for Cassandra: an earlier run's documents must not pass for this one's
  "${KUBECTL[@]}" exec elasticsearch-0 -- curl -sS -f -X POST -H 'Content-Type: application/json' \
    "http://localhost:9200/$INDICES/_delete_by_query?refresh=true&ignore_unavailable=true&conflicts=proceed" \
    -d '{"query": {"match_all": {}}}' >/dev/null
fi
if [ -n "${CASSANDRA:-}" ]; then # what an earlier run stored must not pass for this one
  for table in airport_windows airline_windows alerts; do
    "${KUBECTL[@]}" exec cassandra-0 -- cqlsh --request-timeout=60 -e "TRUNCATE aero.$table"
  done
fi
bash k8s/topics.sh recreate "$TOPIC" >/dev/null
# the published boundary came from the old topic's closes (streaming/boundary.py)
"${KUBECTL[@]}" exec deploy/spark-client -- python3 -m streaming.boundary reset --published /shared/views/boundary.json >/dev/null

replay() {
  "${KUBECTL[@]}" exec deploy/spark-client -- python3 -m streaming.replay --master "$MASTER" \
    --bootstrap "$BOOTSTRAP" --start "$START" --end "$END" --duplicate-fraction 0.02 \
    --progress /shared/stream/replay.json "$@"
}
messages_sent() {
  "${KUBECTL[@]}" exec deploy/spark-client -- \
    sh -c 'sed -n "s/.*\"sent\": \([0-9]*\).*/\1/p" /shared/stream/replay.json 2>/dev/null' 2>/dev/null || true
}

stage replay
if [ -n "${KILL_BROKER:-}" ]; then
  replay --rate "${RATE:-3000}" & # slow enough for the failure to happen in the middle
  running=$!
  until sent="$(messages_sent)" && [ "${sent:-0}" -ge 40000 ]; do
    kill -0 "$running" 2>/dev/null || { echo "The replay ended before a broker could be killed" >&2; exit 1; }
    sleep 1
  done
  healthy="$(topics --describe --topic "$TOPIC")"
  "${KUBECTL[@]}" delete pod kafka-2 --force --grace-period=0 >/dev/null 2>&1
  stage broker_killed
  degraded=""
  for _ in $(seq 30); do # until the controller has noticed and moved the leaders
    state="$(topics --describe --topic "$TOPIC" 2>/dev/null)" || state=""
    if [ -n "$state" ] && ! grep -qE 'Isr: [0-9],[0-9],[0-9]' <<<"$state"; then
      degraded="$state"
      break
    fi
    sleep 1
  done
  wait "$running"
  "${KUBECTL[@]}" rollout status statefulset kafka --timeout=180s >/dev/null
  for _ in $(seq 60); do # until every copy is in sync again
    [ -z "$(topics --describe --topic "$TOPIC" --under-replicated-partitions)" ] && break
    sleep 2
  done
  recovered="$(topics --describe --topic "$TOPIC")"
  held="$("${KUBECTL[@]}" exec "$(bash k8s/topics.sh broker)" -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC" | awk -F: '{n += $3} END {print n}')"
  sent="$(messages_sent)"
  days=$((($(date -ud "$END" +%s) - $(date -ud "$START" +%s)) / 86400 + 1))
  closes=$((days * $(grep -c 'Partition: ' <<<"$recovered")))
  printf 'Before:\n%s\n\nBroker kafka-2 killed:\n%s\n\nAfter it came back:\n%s\n\nSent: %s flight messages, %s day_closed markers (one per day and partition) and 1 end marker = %s. In the topic: %s\n' \
    "$healthy" "${degraded:-(the replicas never dropped out)}" "$recovered" "$sent" "$closes" "$((sent + closes + 1))" "$held" |
    "${KUBECTL[@]}" exec -i deploy/spark-client -- tee /shared/stream/broker_failure.txt
else
  replay
fi

baseline=()
if "${KUBECTL[@]}" exec deploy/spark-client -- test -d /shared/serving/batch_route; then
  baseline=(--baseline /shared/serving/batch_route)
fi
job() {
  SPARK_CONF="$MEMORY" bash k8s/submit.sh stream 2 streaming/window_stats.py --bootstrap "$BOOTSTRAP" --topic "$TOPIC" \
    --output /shared/stream --available-now --max-offsets 10000 "${baseline[@]}" "${checkpoint[@]}" "${store[@]}" \
    "${search[@]}"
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

if [ -n "${SCORE:-}" ]; then # a second job over the same messages: the delay probability of each flight
  stage score
  "${KUBECTL[@]}" exec deploy/spark-client -- test -d /shared/delay_model || {
    echo "No model in /shared/delay_model: train ml/delay_prediction.py with --output <shared folder>/delay_model" >&2
    exit 1
  }
  today=()
  if "${KUBECTL[@]}" exec deploy/spark-client -- test -f /shared/delay_model/same_day/meta.json; then
    today=(--same-day) # LightGBM scores in the driver, outside the Java heap
  fi
  SPARK_CONF="$MEMORY --conf spark.driver.memoryOverhead=1g" bash k8s/submit.sh score 2 ml/score_stream.py \
    --bootstrap "$BOOTSTRAP" --topic "$TOPIC" --model /shared/delay_model --output /shared/stream --available-now \
    --max-offsets 5000 "${score_checkpoint[@]}" "${search[@]}" "${today[@]}"
fi

stage verify
SPARK_CONF="$MEMORY --conf spark.driver.memoryOverhead=1g" bash k8s/submit.sh stream-verify 2 streaming/verify.py \
  --master "$MASTER" --start "$START" --end "$END" --output /shared/stream "${store[@]}" "${search[@]}"
stage "done"
"${KUBECTL[@]}" exec deploy/spark-client -- cat /shared/stream/verification.json
