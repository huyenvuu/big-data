#!/usr/bin/env bash
# MapReduce on the cluster, compared with Spark. Needs `bash k8s/hdfs.sh up`.
#
#   1. Spark exports the chosen years of the master dataset as CSV  -> hdfs:///mr/input/flights_csv
#   2. Hadoop Streaming MapReduce (mapper.py, reducer.py)           -> hdfs:///mr/output/batch_daily
#   3. Spark computes the same view from the same CSV and compares  -> <shared folder>/mr/compare.json
#
#   bash k8s/mapreduce.sh                              the last year in the dataset
#   START_YEAR=2023 END_YEAR=2024 bash k8s/mapreduce.sh
#   SKIP_EXPORT=1 bash k8s/mapreduce.sh                reuse the CSV already in HDFS
#   STOP_KAFKA=1 bash k8s/mapreduce.sh                 give Kafka's memory to the job while it runs
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
HDFS_URL=hdfs://namenode-0.namenode.aero.svc.cluster.local:8020
hdfs() { "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs "$@"; }

if [ -n "${STOP_KAFKA:-}" ]; then
  brokers="$("${KUBECTL[@]}" get statefulset kafka -o jsonpath='{.spec.replicas}')"
  "${KUBECTL[@]}" scale statefulset kafka --replicas=0 >/dev/null
  trap '"${KUBECTL[@]}" scale statefulset kafka --replicas="$brokers" >/dev/null' EXIT
fi
hdfs dfs -mkdir -p /mr/input /mr/output
hdfs dfs -chmod -R 777 /mr

if [ -z "${SKIP_EXPORT:-}" ]; then
  years=()
  [ -n "${START_YEAR:-}" ] && years+=(--start-year "$START_YEAR")
  [ -n "${END_YEAR:-}" ] && years+=(--end-year "$END_YEAR")
  bash k8s/submit.sh mr-export-csv 2 mapreduce/export_csv.py \
    --master "$HDFS_URL/history" --output "$HDFS_URL/mr/input/flights_csv" "${years[@]}"
fi
echo "== Input of the MapReduce job"
hdfs dfs -count -h /mr/input/flights_csv

echo "== MapReduce"
# The official Hadoop image has no Python 3: build one that has it, once, and give it to the cluster
docker image inspect aero-hadoop:3.3.6 >/dev/null 2>&1 ||
  docker build -t aero-hadoop:3.3.6 - <k8s/hadoop-python.Dockerfile
"${KIND:-kind}" load docker-image aero-hadoop:3.3.6 --name aero
"${KUBECTL[@]}" create configmap mr-scripts --from-file=mapreduce/mapper.py --from-file=mapreduce/reducer.py \
  --dry-run=client -o yaml | "${KUBECTL[@]}" apply -f - >/dev/null
"${KUBECTL[@]}" delete job mapreduce --ignore-not-found --wait >/dev/null
"${KUBECTL[@]}" apply -f k8s/mapreduce.yaml >/dev/null
if ! "${KUBECTL[@]}" wait --for=condition=complete job/mapreduce --timeout=3600s; then
  "${KUBECTL[@]}" logs job/mapreduce --tail=60 >&2
  exit 1
fi
log="$("${KUBECTL[@]}" logs job/mapreduce)"
grep -E 'Map input records|Map output records|Combine (input|output) records|Reduce input groups|Reduce output records|bad_lines|MR_SECONDS' <<<"$log" || true
seconds="$(sed -n 's/^MR_SECONDS=//p' <<<"$log")"
"${KUBECTL[@]}" exec deploy/spark-client -- mkdir -p /shared/mr
printf '%s\n' "$log" | "${KUBECTL[@]}" exec -i deploy/spark-client -- tee /shared/mr/mapreduce.log >/dev/null

echo "== Spark on the same input, and the comparison"
bash k8s/submit.sh mr-compare 2 mapreduce/compare.py --input "$HDFS_URL/mr/input/flights_csv" \
  --mr-output "$HDFS_URL/mr/output/batch_daily" --views "$HDFS_URL/views" \
  --mr-seconds "${seconds:-0}" --report /shared/mr/compare.json
"${KUBECTL[@]}" exec deploy/spark-client -- cat /shared/mr/compare.json
