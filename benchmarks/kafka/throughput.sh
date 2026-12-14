#!/usr/bin/env bash
# E1: producer throughput on the kind cluster, by partitions x acks x compression, each repeated.
# The payload is real replay messages (random bytes would make compression meaningless). The
# producer runs in its own pod, on the same machine as the brokers: the figures are the ceiling
# of this machine, not of Kafka. Each run starts from an empty topic and checks that the topic
# holds exactly the records sent.
#
#   bash benchmarks/kafka/throughput.sh [records per run] [repeats]
#   -> docs/results/kafka/e1_throughput.jsonl, one JSON object per run
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
# shellcheck source=benchmarks/kafka/client.sh
source benchmarks/kafka/client.sh
RECORDS="${1:-200000}"
REPEATS="${2:-3}"
OUT="${OUT:-docs/results/kafka/e1_throughput.jsonl}"
MASTER="${MASTER:-/data/history}"
DAY="${DAY:-2024-07-15}"
mkdir -p "$(dirname "$OUT")"

client_up
trap client_down EXIT
PAYLOAD=/shared/bench/payload.txt
"${KUBECTL[@]}" exec deploy/spark-client -- sh -c "mkdir -p /shared/bench && python3 -m benchmarks.kafka.payload \
  --master $MASTER --day $DAY --limit 20000 > $PAYLOAD"
lines="$(in_client wc -l </dev/null "$PAYLOAD" | awk '{print $1}')"
bytes="$(in_client wc -c </dev/null "$PAYLOAD" | awk '{print $1}')"
echo "Payload: $lines messages, $((bytes / lines)) bytes on average"

for partitions in ${PARTITIONS:-1 3 6}; do
  topic="bench.p$partitions"
  for acks in ${ACKS:-1 all}; do
    idempotence=false
    [ "$acks" = all ] && idempotence=true
    for compression in ${COMPRESSIONS:-none gzip}; do
      for run in $(seq "$REPEATS"); do
        bash k8s/topics.sh recreate "$topic" >/dev/null
        line="$(in_client /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$topic" --num-records "$RECORDS" \
          --throughput -1 --payload-file "$PAYLOAD" --producer-props bootstrap.servers="$BOOTSTRAP" \
          acks="$acks" compression.type="$compression" linger.ms=50 batch.size=65536 \
          enable.idempotence="$idempotence" </dev/null 2>&1 | tail -5)" || true # a failed run is recorded, not fatal
        held="$(topic_size "$topic")"
        # "200000 records sent, 51234.5 records/sec (55.12 MB/sec), 120.3 ms avg latency, 600.0 ms max latency,
        #  110 ms 50th, 300 ms 95th, 450 ms 99th, 590 ms 99.9th."
        python3 - "$line" "$partitions" "$acks" "$compression" "$run" "$RECORDS" "$held" "$((bytes / lines))" >>"$OUT" <<'PY'
import json, re, sys
output, partitions, acks, compression, run, records, held, size = sys.argv[1:]
# the last line is the summary of the run; the lines before it are progress reports
summary = [x for x in output.splitlines() if "99.9th" in x]
line = summary[-1] if summary else output
n = [float(x) for x in re.findall(r"([\d.]+) (?:records sent|records/sec|MB/sec|ms avg|ms max|ms 50th|ms 95th|ms 99th|ms 99.9th)", line)]
keys = ["sent", "msg_per_s", "mb_per_s", "avg_ms", "max_ms", "p50_ms", "p95_ms", "p99_ms", "p999_ms"]
row = dict(zip(keys, n)) if len(n) == len(keys) else {"error": line[-500:]}
row.update(partitions=int(partitions), acks=acks, compression=compression, run=int(run),
           records=int(records), held=int(held) if held.isdigit() else held, avg_message_bytes=int(size),
           held_ok=held == records)  # the topic holds exactly the records sent
print(json.dumps(row))
PY
        tail -1 "$OUT"
      done
    done
  done
  bash k8s/topics.sh recreate "$topic" >/dev/null # leave no bench data on the disk
done
