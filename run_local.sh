#!/usr/bin/env bash
# The whole pipeline on one machine, without Kubernetes. Needs Docker, Java 17, uv and the master
# dataset in out/history; Linux, macOS or WSL (Spark does not write files on plain Windows).
#
#   bash run_local.sh infra     start Kafka, Elasticsearch and Kibana
#   bash run_local.sh batch     batch views, analysis, abnormal days, and the delay models if there are none
#   bash run_local.sh stream    replay flights into Kafka, compute windows, check them, score delays
#   bash run_local.sh live      one AviationStack request into the Live flights tab (key in aviation_stack/.env)
#   bash run_local.sh faa       the delays and closures the FAA reports now, into the Live flights tab (no key)
#   bash run_local.sh ui        build and start the dashboard
#   bash run_local.sh down      stop the containers (out/ and the Elasticsearch data are kept)
#
# The replayed days: START=2024-07-10 END=2024-07-10 bash run_local.sh stream
# The model that knows the day so far needs about 14 GB to train; SAME_DAY=0 leaves it out
set -euo pipefail
cd "$(dirname "$0")"

# Spark's scratch files go to disk: on some Linux systems /tmp is in memory and too small
export SPARK_LOCAL_DIRS="${SPARK_LOCAL_DIRS:-$HOME/spark-tmp}" TMPDIR="${AERO_TMPDIR:-$HOME/tmp}"
mkdir -p "$SPARK_LOCAL_DIRS" "$TMPDIR"

PY=(uv run --frozen python)
KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4
ES_VERSION=8.19.25
ES_JAR="$HOME/.cache/aero/elasticsearch-spark-30_2.12-$ES_VERSION.jar"
ES=localhost:9200
KIBANA="http://localhost:5601/app/dashboards#/view/aero-speed-layer"
START="${START:-2024-07-19}" END="${END:-2024-07-20}"

step() { printf '\n=== %s\n' "$*"; }
spark() { # spark <submit options> <module> args...
  local options="$1"
  shift
  PYSPARK_SUBMIT_ARGS="--driver-memory 5g $options pyspark-shell" "${PY[@]}" -m "$@"
}
need_history() {
  [ -d out/history/flights ] && return
  echo "out/history is missing: python -m batch.ingest_history --output out/history (see README.md)" >&2
  exit 1
}
# Not --packages: the connector's pom names artifacts that Maven Central does not have
es_jar() {
  [ -f "$ES_JAR" ] && return
  mkdir -p "$(dirname "$ES_JAR")"
  curl -fsSLo "$ES_JAR.tmp" \
    "https://repo1.maven.org/maven2/org/elasticsearch/elasticsearch-spark-30_2.12/$ES_VERSION/$(basename "$ES_JAR")"
  mv "$ES_JAR.tmp" "$ES_JAR"
}

# After Docker restarts, Zookeeper may still hold the old broker and Kafka exits once; start it again
wait_for_kafka() {
  for _ in $(seq 30); do
    docker exec kafka kafka-topics --bootstrap-server localhost:29092 --list >/dev/null 2>&1 && return
    [ "$(docker inspect -f '{{.State.Running}}' kafka)" = true ] || docker start kafka >/dev/null
    sleep 4
  done
  echo "Kafka does not answer: docker logs kafka" >&2
  exit 1
}

infra() {
  step "Kafka"
  docker compose -f aviation_stack/docker-compose.yml up -d
  wait_for_kafka
  step "Elasticsearch and Kibana"
  docker compose -f elasticsearch/docker-compose.yml up -d
  step "Index templates and Kibana dashboard"
  bash elasticsearch/setup.sh
}

batch() {
  need_history
  step "Batch and serving views"
  spark "" serving.local_serving --master out/history --speed out/aviation_flights_us --output out/serving
  step "Analysis"
  spark "" analytics.run_local --master out/history --end-year 2024 --output out/analytics
  step "Abnormal days"
  spark "" ml.anomaly_days --master out/history --end-year 2024 --output out/anomaly
  if [ ! -d out/delay_model/portable ]; then
    step "Delay model (about 15 minutes)"
    spark "" ml.delay_prediction --master out/history --output out/delay_model
  fi
  if [ "${SAME_DAY:-1}" = 1 ] && [ ! -f out/delay_model/same_day/meta.json ]; then
    step "Delay model with the day so far (about 15 minutes)"
    PYSPARK_SUBMIT_ARGS="--driver-memory 11g pyspark-shell" "${PY[@]}" -m ml.same_day --master out/history \
      --output out/delay_model/same_day --work "$HOME/.cache/aero/same_day"
  fi
}

stream() {
  need_history
  if [ ! -d out/serving/batch_route ] || [ ! -d out/delay_model/portable ]; then
    echo "Run 'bash run_local.sh batch' first: the alerts need the batch views, the scores need the model" >&2
    exit 1
  fi
  es_jar
  step "Empty the topic, the indices and out/stream, so an earlier run does not count"
  docker exec kafka kafka-topics --bootstrap-server localhost:29092 --delete --if-exists --topic aviation.replay
  sleep 3
  curl -fsS -X DELETE "$ES/aero-airport-windows,aero-airline-windows,aero-alerts,aero-delay-predictions?ignore_unavailable=true" \
    >/dev/null
  rm -rf out/stream
  step "Replay $START to $END into Kafka"
  "${PY[@]}" -m streaming.replay --master out/history --start "$START" --end "$END" --duplicate-fraction 0.02 \
    --progress out/stream/replay.json
  step "Windows and alerts"
  spark "--packages $KAFKA_PACKAGE --jars $ES_JAR" streaming.window_stats --output out/stream \
    --baseline out/serving/batch_route --available-now --elasticsearch "$ES"
  step "Check against batch"
  spark "--jars $ES_JAR" streaming.verify --master out/history --start "$START" --end "$END" --output out/stream \
    --elasticsearch "$ES"
  step "Delay probability of each flight"
  today=()
  if [ "${SAME_DAY:-1}" = 1 ] && [ -f out/delay_model/same_day/meta.json ]; then today=(--same-day); fi
  spark "--packages $KAFKA_PACKAGE --jars $ES_JAR" ml.score_stream --model out/delay_model --output out/stream \
    --available-now --max-offsets 5000 --elasticsearch "$ES" "${today[@]}"
}

live() {
  if [ ! -d out/serving/batch_route ]; then
    echo "Run 'bash run_local.sh batch' first: live flights are compared with the batch views" >&2
    exit 1
  fi
  if [ "${FETCH:-1}" = 1 ]; then # FETCH=0 shows what is already in Kafka, without spending a request
    if [ ! -f aviation_stack/.env ]; then
      echo "Put AVIATIONSTACK_API_KEY=<your key> in aviation_stack/.env first" >&2
      exit 1
    fi
    step "One AviationStack request"
    local log
    log="$(mktemp)"
    # One request; the topic spark_consumer.py reads, over http as the free plan has always been used
    "${PY[@]}" aviation_stack/kafka_producer.py --once --topic aviation.flights --scheme http >"$log" 2>&1 || true
    sed -E 's/access_key=[^& )]+/access_key=<hidden>/g' "$log"
    grep -q " Sent [0-9]* flights" "$log" || { echo "No flights received" >&2; rm -f "$log"; exit 1; }
    rm -f "$log"
  fi
  step "Kafka to out/aviation_flights_us"
  PYSPARK_SUBMIT_ARGS="--packages $KAFKA_PACKAGE pyspark-shell" "${PY[@]}" aviation_stack/spark_consumer.py \
    --output out/aviation_flights_us
  step "Real-time views"
  spark "" serving.local_serving --speed-only --speed out/aviation_flights_us --output out/serving
}

faa() {
  step "One FAA status request"
  "${PY[@]}" -m aviation_stack.faa_poller --once
  step "Kafka to out/faa/status.json"
  "${PY[@]}" -m streaming.faa_status --output out/faa/status.json
}

ui() {
  step "Dashboard image"
  docker build -q -f dashboard/dockerfile -t aero-dashboard .
  docker rm -f aero-dashboard >/dev/null 2>&1 || true
  docker run -d --name aero-dashboard -p 8501:8501 -v "$PWD/out:/out" \
    -e AERO_SERVING=/out/serving -e AERO_STREAM=/out/stream -e AERO_ANALYTICS=/out/analytics \
    -e AERO_ANOMALY=/out/anomaly -e AERO_MODEL=/out/delay_model -e AERO_SHARED=/out \
    -e AERO_KIBANA_URL="$KIBANA" aero-dashboard
  printf '\nStreamlit: http://localhost:8501\nKibana:    %s\nKafdrop:   http://localhost:9000\n' "$KIBANA"
}

down() {
  docker rm -f aero-dashboard >/dev/null 2>&1 || true
  docker compose -f elasticsearch/docker-compose.yml down
  docker compose -f aviation_stack/docker-compose.yml down
}

case "${1:-}" in
  infra | batch | stream | live | faa | ui | down) "$1" ;;
  *) sed -n 2,14p "$0"; exit 1 ;;
esac
