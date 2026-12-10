#!/usr/bin/env bash
# All batch measurements on the cluster, then the batch layer itself.
# Results go to <shared folder>/bench/results.jsonl; draw them with benchmarks/report.py.
#
#   bash k8s/benchmark.sh           the dataset and the benchmark copies on disk
#   HDFS=1 bash k8s/benchmark.sh    both in HDFS (k8s/hdfs.sh up); results in <shared folder>/bench-hdfs
#   SCALING="1 2" bash ...          executor counts of the scaling measurement (default: 1 2 3)
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
MASTER=/data/history report=/shared/bench
ARGS=(--master "$MASTER" --work "$report")
if [ -n "${HDFS:-}" ]; then
  hdfs=hdfs://namenode-0.namenode.aero.svc.cluster.local:8020
  MASTER="$hdfs/history" report=/shared/bench-hdfs
  ARGS=(--master "$MASTER" --work "$hdfs/work/bench" --report "$report")
fi

# Kafka is not needed here; its memory goes to the executors
brokers="$("${KUBECTL[@]}" get statefulset kafka -o jsonpath='{.spec.replicas}')"
"${KUBECTL[@]}" scale statefulset kafka --replicas=0 >/dev/null
trap '"${KUBECTL[@]}" scale statefulset kafka --replicas="$brokers" >/dev/null' EXIT
"${KUBECTL[@]}" exec deploy/spark-client -- rm -rf "$report"

bash k8s/submit.sh bench-prepare 2 benchmarks/run.py prepare "${ARGS[@]}"
bash k8s/submit.sh bench-optimizations 2 benchmarks/run.py optimizations "${ARGS[@]}"
for executors in ${SCALING:-1 2 3}; do
  bash k8s/submit.sh "bench-scaling-$executors" "$executors" benchmarks/run.py scaling "${ARGS[@]}"
done
bash k8s/submit.sh bench-small-files 2 benchmarks/run.py small-files "${ARGS[@]}"
bash k8s/submit.sh batch-layer 3 serving/local_serving.py \
  --master "$MASTER" --speed /shared/no-speed-data --output /shared/serving
