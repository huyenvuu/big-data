#!/usr/bin/env bash
# E3: two of the three kind workers freeze (docker pause), so two of the three KRaft controllers
# and two brokers are gone: the controller quorum (2 of 3) is lost.
#
# Claims checked:
#   - while the quorum is lost, an acks=all producer gets errors within its delivery timeout
#     instead of hanging or reporting success;
#   - once the machines are back, the cluster accepts writes again on its own, and the copies
#     come back in sync;
#   - messages acknowledged before the outage are all still there afterwards.
# Kafka promises nothing more for a lost majority (KRaft docs): this checks availability after
# recovery and the acknowledged data, not writes during the outage. It also counts how many of the
# writes that got no acknowledgement were stored anyway once the machines came back: a timed-out
# write has an unknown outcome. With one broker left, min.insync.replicas=2 alone would stop
# acks=all writes, so this does not separate the loss of the controller quorum from the ISR's.
#
#   PAUSE=180 bash benchmarks/kafka/quorum_loss.sh   -> docs/results/kafka/e3_quorum_loss.jsonl
# Pods on paused machines are not evicted before 300 s (default toleration), so keep PAUSE below.
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
# shellcheck source=benchmarks/kafka/client.sh
source benchmarks/kafka/client.sh
PAUSE="${PAUSE:-180}"
TOPIC=bench.p3 # written during and after the outage
KEPT=bench.p1  # written only before it: must hold exactly what was acknowledged
PROBE=bench.p6 # the writability probes after the outage, so they do not mix with TOPIC's count
OUT="${OUT:-docs/results/kafka/e3_quorum_loss.jsonl}"
mkdir -p "$(dirname "$OUT")"

survivor="$(kubectl --context kind-aero get nodes -l aero/singletons=true -o jsonpath='{.items[0].metadata.name}')"
[ -n "$survivor" ] || { echo "No worker labelled aero/singletons=true" >&2; exit 1; }
mapfile -t frozen < <(kubectl --context kind-aero get nodes -l '!node-role.kubernetes.io/control-plane' -o name |
  sed 's|node/||' | grep -vx "$survivor")
[ "${#frozen[@]}" -eq 2 ] || { echo "Expected two other workers, found: ${frozen[*]}" >&2; exit 1; }
echo "Keeping $survivor, pausing ${frozen[*]} for $PAUSE s"

produce() { # records timeout_ms [topic] -> records acknowledged with acks=all, or "error"
  perf "${3:-$TOPIC}" "$1" acks=all delivery.timeout.ms="$2" request.timeout.ms="$(($2 / 2))"
}
now() { date +%s; }

client_up "$survivor"
trap 'docker unpause "${frozen[@]}" >/dev/null 2>&1 || true; client_down' EXIT
bash k8s/topics.sh recreate "$TOPIC" >/dev/null
bash k8s/topics.sh recreate "$KEPT" >/dev/null
bash k8s/topics.sh recreate "$PROBE" >/dev/null
acked_before="$(produce 5000 30000 "$KEPT")"
held_before="$(topic_size "$KEPT")"
echo "Before: $acked_before of 5000 acknowledged, $held_before in $KEPT"

docker pause "${frozen[@]}" >/dev/null
t_pause="$(now)"
sleep 15
t_try="$(now)"
acked_during="$(produce 2000 30000)"
t_tried="$(now)"
echo "During the outage: $acked_during of 2000 acknowledged, the producer gave up after $((t_tried - t_try)) s"
sleep $((PAUSE - ($(now) - t_pause) > 0 ? PAUSE - ($(now) - t_pause) : 0))

docker unpause "${frozen[@]}" >/dev/null
t_back="$(now)"
writable=""
for _ in $(seq 90); do
  if [ "$(produce 100 10000 "$PROBE")" = 100 ]; then
    writable="$(now)"
    break
  fi
  sleep 2
done
echo "Writes accepted again $((${writable:-$(now)} - t_back)) s after the machines came back"
in_sync=""
for _ in $(seq 90); do
  state="$(bash k8s/topics.sh describe 2>/dev/null | grep "Topic: $TOPIC" | grep 'Isr:' || true)"
  if [ -n "$state" ] && ! grep -qvE 'Isr: [0-9]+,[0-9]+,[0-9]+' <<<"$state"; then
    in_sync="$(now)"
    break
  fi
  sleep 2
done
# TOPIC got only the outage's writes so far: what it holds of them, none acknowledged
stored_during="$(topic_size "$TOPIC")"
echo "$TOPIC holds $stored_during of the $((2000 - ${acked_during//[^0-9]/0})) writes not acknowledged during the outage"
acked_after="$(produce 5000 30000)"
kept_after="$(topic_size "$KEPT")"
echo "After: $KEPT holds $kept_after of the $held_before acknowledged before; $acked_after of 5000 new acknowledged"

python3 - >>"$OUT" <<PY
import json
writable, in_sync = "$writable", "$in_sync"
n = lambda x: int(x) if x.isdigit() else x  # "error" stays visible
print(json.dumps({
    "paused": "${frozen[*]}", "pause_s": $((t_back - t_pause)),
    "acked_before_of_5000": "$acked_before", "held_before": n("$held_before"),
    "acked_during_of_2000": "$acked_during", "during_gave_up_after_s": $((t_tried - t_try)),
    "stored_during_after_recovery": n("$stored_during"),
    "writable_after_s": int(writable) - $t_back if writable else None,
    "in_sync_after_s": int(in_sync) - $t_back if in_sync else None,
    "acked_after_of_5000": "$acked_after", "kept_after": n("$kept_after"),
    "acked_before_kept": n("$kept_after") == n("$held_before"),
}))
PY
tail -1 "$OUT"
