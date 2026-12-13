#!/usr/bin/env bash
# E2 and E2b: a whole kind worker (one broker of three) crashes while the replay runs at x1440.
# `docker kill` (SIGKILL) is a crash; `docker stop` would let Kafka shut down cleanly and move its
# leaders first (MODE=stop for that case).
#
# Claims checked:
#   E2   the replay goes on; the in-sync copies drop from 3 to 2 and come back once the machine
#        is back; the topic then grew by exactly what the run sent (its messages, one day_closed
#        per day and partition, one end marker): none lost, none twice (acks=all + idempotent
#        producer), no day_closed repeated, no message after its close.
#   E2b  while the machine is down, a topic with min.insync.replicas=3 refuses acks=all writes
#        (NOT_ENOUGH_REPLICAS) but still takes acks=1 writes: the durability setting is what
#        decides, not the number of brokers alive. Counted as what the topic stored.
#
#   START=2024-07-15 END=2024-07-16 DOWN=120 bash benchmarks/kafka/worker_loss.sh
#   -> docs/results/kafka/e2_worker_loss.jsonl (one JSON object per run), timeline on stdout
# It recreates aviation.replay and clears the published boundary: stop the demo apps first (bash
# k8s/demo.sh stop), and run bash k8s/demo.sh reset before starting them again.
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
# shellcheck source=benchmarks/kafka/client.sh
source benchmarks/kafka/client.sh
START="${START:-2024-07-15}"
END="${END:-2024-07-16}"
DOWN="${DOWN:-120}"
SPEED="${SPEED:-1440}"
MODE="${MODE:-kill}"
TOPIC=aviation.replay
OUT="${OUT:-docs/results/kafka/e2_worker_loss.jsonl}"
PROGRESS=/shared/bench/e2_replay.json
REPLAY_LOG=/shared/bench/e2_replay.log
mkdir -p "$(dirname "$OUT")"

if [ -n "$("${KUBECTL[@]}" get pods -l aero-stream=true -o name 2>/dev/null)" ]; then
  echo "The demo apps read $TOPIC, which this recreates: bash k8s/demo.sh stop first" >&2
  exit 1
fi
if ! busy="$(bash k8s/demo.sh idle)"; then
  echo "Not recreating $TOPIC, $busy: mark the run failed in Airflow (or wait for it) first" >&2
  exit 1
fi
node_of() { "${KUBECTL[@]}" get pod "$1" -o jsonpath='{.spec.nodeName}'; }
client_node="$(node_of "$("${KUBECTL[@]}" get pods -l app=spark-client -o jsonpath='{.items[0].metadata.name}')")"
singletons="$(kubectl --context kind-aero get nodes -l aero/singletons=true -o jsonpath='{.items[0].metadata.name}')"
# the victim runs a broker but neither the replay nor the NameNode; zone-c when it can, the zone the
# Airflow job pods, the FAA poller and Kafka UI avoid (aero_jobs.avoid_zone), so they keep running
eligible="$(kubectl --context kind-aero get nodes -l '!node-role.kubernetes.io/control-plane' \
  -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.labels.topology\.kubernetes\.io/zone}{"\n"}{end}' |
  awk -v a="$client_node" -v b="$singletons" '$1 != a && $1 != b')"
victim="$(awk '$2 == "zone-c" {print $1; exit}' <<<"$eligible")"
if [ -z "$victim" ]; then
  victim="$(awk 'NR == 1 {print $1}' <<<"$eligible")"
  [ -n "$victim" ] && echo "Warning: zone-c holds the replay or the NameNode; stopping $victim, which may run the FAA poller" >&2
fi
[ -n "$victim" ] || { echo "No worker without the replay and the NameNode to stop" >&2; exit 1; }
survivor_broker="$("${KUBECTL[@]}" get pods -l app=kafka -o jsonpath='{range .items[*]}{.metadata.name} {.spec.nodeName}{"\n"}{end}' |
  awk -v v="$victim" '$2 != v {print $1; exit}')"
[ -n "$survivor_broker" ] || { echo "No broker outside $victim" >&2; exit 1; }
echo "Replay on $client_node, machine to stop: $victim, describing through $survivor_broker"

describe() { # through a broker that stays up: exec to a pod on a stopped machine hangs
  "${KUBECTL[@]}" exec "$survivor_broker" -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --describe --topic "$1" "${@:2}" 2>/dev/null | grep -v 'could collide' || true
}
isr_sizes() { describe "$TOPIC" | sed -n 's/.*Isr: \([0-9,]*\).*/\1/p' | awk -F, '{print NF}' | sort -u | paste -sd/ -; }
sent() {
  "${KUBECTL[@]}" exec deploy/spark-client -- sh -c "sed -n 's/.*\"sent\": \([0-9]*\).*/\1/p' $PROGRESS 2>/dev/null" || true
}
now() { date +%s; }
failed() { # a run that went wrong is recorded too, so the results file is not only the runs that worked
  python3 -c 'import json, sys; print(json.dumps({"mode": sys.argv[1], "victim": sys.argv[2], "start": sys.argv[3],
    "end": sys.argv[4], "error": sys.argv[5], "sent": sys.argv[6]}))' "$MODE" "$victim" "$START" "$END" "$1" "$(sent)" >>"$OUT"
  echo "$1; see $REPLAY_LOG" >&2
  exit 1
}

client_up "$client_node"
trap 'docker start "$victim" >/dev/null 2>&1 || true; client_down' EXIT
bash k8s/topics.sh recreate "$TOPIC" >/dev/null
bash k8s/topics.sh recreate bench.minisr3 >/dev/null
# the published boundary came from the old topic's closes (streaming/boundary.py)
"${KUBECTL[@]}" exec deploy/spark-client -- python3 -m streaming.boundary reset --published /shared/views/boundary.json >/dev/null
"${KUBECTL[@]}" exec deploy/spark-client -- sh -c "mkdir -p /shared/bench && rm -f $PROGRESS"

t0="$(now)"
"${KUBECTL[@]}" exec deploy/spark-client -- sh -c "python3 -m streaming.replay --master /data/history \
  --bootstrap $BOOTSTRAP --start $START --end $END --speed $SPEED --progress $PROGRESS >$REPLAY_LOG 2>&1" &
replay=$!
until [ "$(sent)" -ge 20000 ] 2>/dev/null; do
  kill -0 "$replay" 2>/dev/null || failed "the replay ended before the machine could be stopped"
  sleep 2
done
isr_before="$(isr_sizes)"
sent_at_stop="$(sent)"
docker "$MODE" "$victim" >/dev/null
t_stop="$(now)"
echo "+$((t_stop - t0)) s: stopped $victim after $sent_at_stop messages; ISR sizes before: $isr_before"

# Wait until the controller drops the lost broker from the ISRs (it fences it once its session times out), then E2b
isr_down=""
for _ in $(seq 60); do
  isr_down="$(isr_sizes)"
  [ "$isr_down" = 2 ] && break
  sleep 2
done
t_shrunk="$(now)"
echo "+$((t_shrunk - t0)) s: ISR sizes $isr_down"
e2b() { # acks -> records acknowledged of 2000
  perf bench.minisr3 2000 acks="$1" delivery.timeout.ms=20000 request.timeout.ms=10000
}
e2b_all_acked="$(e2b all)"
e2b_one_acked="$(e2b 1)"
echo "E2b min ISR 3, one machine down, acknowledged of 2000: acks=all $e2b_all_acked, acks=1 $e2b_one_acked"

sleep $((DOWN - ($(now) - t_stop) > 0 ? DOWN - ($(now) - t_stop) : 0))
sent_at_start="$(sent)"
docker start "$victim" >/dev/null
t_start="$(now)"
echo "+$((t_start - t0)) s: started $victim again after $((t_start - t_stop)) s; replay had sent $sent_at_start"
for _ in $(seq 120); do
  [ -z "$(describe "$TOPIC" --under-replicated-partitions)" ] && [ "$(isr_sizes)" = 3 ] && break
  sleep 2
done
t_back="$(now)"
isr_after="$(isr_sizes)"
# counted once every broker is back (offsets cannot be read reliably with one down): the topic
# must hold exactly the records acknowledged, none of the refused ones
e2b_stored="$(topic_size bench.minisr3)"
echo "+$((t_back - t0)) s: ISR sizes $isr_after, $((t_back - t_start)) s after the machine came back"

wait "$replay" || failed "the replay failed"
t_end="$(now)"
audit="$("${KUBECTL[@]}" exec deploy/spark-client -- python3 -m benchmarks.kafka.audit --bootstrap "$BOOTSTRAP" \
  --topic "$TOPIC" --progress "$PROGRESS")"
progress="$("${KUBECTL[@]}" exec deploy/spark-client -- cat "$PROGRESS")"
echo "Audit: $audit"
python3 - "$audit" "$progress" >>"$OUT" <<PY
import datetime as dt, json, sys
audit, progress = json.loads(sys.argv[1]), json.loads(sys.argv[2])
run = progress["run"]
days = (dt.date.fromisoformat(run["end"]) - dt.date.fromisoformat(run["start"])).days + 1
partitions = len(progress["offsets_after"])
# what the run must have added: its messages, one close per day and partition, the end marker
expected = progress["sent"] + days * partitions + (1 if run["marker"] else 0)
print(json.dumps({
    "mode": "$MODE", "victim": "$victim", "start": "$START", "end": "$END", "speed": $SPEED,
    "down_s": $((t_start - t_stop)), "sent_at_stop": int("$sent_at_stop"), "sent_at_start": int("$sent_at_start"),
    "isr_before": "$isr_before", "isr_down": "$isr_down", "isr_after": "$isr_after",
    "isr_shrunk_after_s": $((t_shrunk - t_stop)), "isr_back_after_s": $((t_back - t_start)), "replay_s": $((t_end - t0)),
    "e2b_acked_acks_all": "$e2b_all_acked", "e2b_acked_acks_1": "$e2b_one_acked",
    "e2b_stored_after_recovery": "$e2b_stored",
    "sent": progress["sent"], "topic_grew_by": audit.get("topic_grew_by"), "expected_growth": expected,
    "lost_or_extra": (audit.get("topic_grew_by") or 0) - expected,
    "closes_expected": days * partitions, "ids_equal_sent": audit["distinct_ids"] == progress["sent"],
    **{k: audit[k] for k in ("distinct_ids", "repeated_ids", "closes", "closes_repeated", "after_close")},
}))
PY
tail -1 "$OUT"
