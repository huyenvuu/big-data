#!/usr/bin/env bash
# The batch layer on the cluster: Spark recomputes the batch views from the whole master dataset
# in HDFS and writes them back to HDFS. Needs `bash k8s/hdfs.sh up`.
#
#   bash k8s/batch-layer.sh                          views in hdfs:///views
#   OUTPUT=/shared/serving bash k8s/batch-layer.sh   views in the shared folder instead (what the
#                                                    dashboard and k8s/stream-demo.sh read today)
#   EXECUTORS=3 bash k8s/batch-layer.sh
#
# NOTE [THONG NHAT TEN - voi Ha]: Ha (serving layer / Elasticsearch) doc batch views o
#   hdfs://namenode-0.namenode.aero.svc.cluster.local:8020/views/{batch_daily,batch_route,batch_airport}
# Doi OUTPUT neu nhom chon cho khac. Ten cot cua view: xem us_bearu_monthly/app/sql/batch_*.sql.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)
HDFS_URL=hdfs://namenode-0.namenode.aero.svc.cluster.local:8020
MASTER="${MASTER:-$HDFS_URL/history}"
OUTPUT="${OUTPUT:-$HDFS_URL/views}"

"${KUBECTL[@]}" exec deploy/hdfs-client -- sh -c 'hdfs dfs -mkdir -p /views && hdfs dfs -chmod 777 /views'
# --speed points nowhere: only the batch views are built here; the merge with the speed layer is the serving layer's job
bash k8s/submit.sh batch-layer "${EXECUTORS:-2}" serving/local_serving.py \
  --master "$MASTER" --speed /shared/no-speed-data --output "$OUTPUT"

if [[ "$OUTPUT" == hdfs://* ]]; then
  "${KUBECTL[@]}" exec deploy/hdfs-client -- hdfs dfs -du -h /views
fi
