#!/usr/bin/env bash
# E10: a rolling restart of the three brokers (kubectl rollout restart), as for a new image or setting,
# while a producer with the replay's settings writes 20 messages a second (benchmarks/kafka/roll_probe.py).
#
# Claim checked: with minReadySeconds in k8s/kafka.yaml (a fixed 30 s after Ready, not a check of the
# ISR) the last broker is back in the ISR before the next one stops on this cluster, so the sampled ISR
# stays at min.insync.replicas or above and acks=all writes are not held up. Sampled at 1 Hz: a shorter
# dip can be missed. Without it (readiness = port 9092 open) the ISR fell to 1 and a write waited 23.7 s
# (2026-12-12).
#
#   bash benchmarks/kafka/rolling_restart.sh       -> one line appended to docs/results/kafka/e10_rolling_restart.jsonl
set -euo pipefail
cd "$(dirname "$0")/../.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
OUT="${OUT:-docs/results/kafka/e10_rolling_restart.jsonl}"
mkdir -p "$(dirname "$OUT")"
result="$(mktemp)"

pod="$("${KUBECTL[@]}" get pod -l app=spark-client -o jsonpath='{.items[0].metadata.name}')"
min_ready="$("${KUBECTL[@]}" get sts kafka -o jsonpath='{.spec.minReadySeconds}')"
"${KUBECTL[@]}" exec "$pod" -- rm -f /tmp/stop-probe
"${KUBECTL[@]}" exec -i "$pod" -- python3 - 900 <benchmarks/kafka/roll_probe.py >"$result" &
probe=$!
trap '"${KUBECTL[@]}" exec "$pod" -- touch /tmp/stop-probe >/dev/null 2>&1 || true' EXIT
sleep 10 # writes before the restart

started=$(date +%s)
"${KUBECTL[@]}" rollout restart statefulset kafka
"${KUBECTL[@]}" rollout status statefulset kafka --timeout=600s
roll=$(($(date +%s) - started))
sleep 20 # and after it
"${KUBECTL[@]}" exec "$pod" -- touch /tmp/stop-probe
wait "$probe"

printf '{"experiment": "E10 rolling restart", "date": "%s", "min_ready_seconds": %s, "roll_s": %s, "probe": %s}\n' \
  "$(date -u +%F)" "${min_ready:-0}" "$roll" "$(cat "$result")" | tee -a "$OUT"
rm -f "$result"
