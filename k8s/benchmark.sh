#!/usr/bin/env bash
# All batch measurements on the cluster, then the batch layer itself.
# Results go to <shared folder>/bench/results.jsonl; draw them with benchmarks/report.py.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
ARGS=(--master /data/history --work /shared/bench)

# Kafka is not needed here; its memory goes to the executors
"${KUBECTL[@]}" scale statefulset kafka --replicas=0 >/dev/null
trap '"${KUBECTL[@]}" scale statefulset kafka --replicas=1 >/dev/null' EXIT
"${KUBECTL[@]}" exec deploy/spark-client -- rm -rf /shared/bench

bash k8s/submit.sh bench-prepare 2 benchmarks/run.py prepare "${ARGS[@]}"
bash k8s/submit.sh bench-optimizations 2 benchmarks/run.py optimizations "${ARGS[@]}"
for executors in 1 2 3; do
  bash k8s/submit.sh "bench-scaling-$executors" "$executors" benchmarks/run.py scaling "${ARGS[@]}"
done
bash k8s/submit.sh batch-layer 3 serving/local_serving.py \
  --master /data/history --speed /shared/no-speed-data --output /shared/serving
