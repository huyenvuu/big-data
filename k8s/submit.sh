#!/usr/bin/env bash
# Run a Python application of this repository on the cluster, in cluster deploy mode.
#
#   bash k8s/submit.sh <name> <executors> <file in the repository> [arguments...]
#
# Extra spark-submit settings go in SPARK_CONF, for example SPARK_CONF="--conf spark.x=y".
set -euo pipefail
export MSYS_NO_PATHCONV=1

name="${1:?name}" executors="${2:?number of executors}" app="${3:?application file}"
shift 3
KUBECTL=(kubectl --context kind-aero -n aero)
driver="$name-driver"
token=/var/run/secrets/kubernetes.io/serviceaccount

volume() { # name path readOnly
  for role in driver executor; do
    printf -- '--conf spark.kubernetes.%s.volumes.hostPath.%s.mount.path=%s ' "$role" "$1" "$2"
    printf -- '--conf spark.kubernetes.%s.volumes.hostPath.%s.options.path=%s ' "$role" "$1" "$2"
    printf -- '--conf spark.kubernetes.%s.volumes.hostPath.%s.mount.readOnly=%s ' "$role" "$1" "$3"
  done
}

"${KUBECTL[@]}" delete pod "$driver" --ignore-not-found --wait >/dev/null
started=$(date +%s)
# shellcheck disable=SC2046,SC2086
"${KUBECTL[@]}" exec deploy/spark-client -- /opt/spark/bin/spark-submit \
  --master k8s://https://kubernetes.default.svc:443 \
  --deploy-mode cluster \
  --name "$name" \
  --conf spark.kubernetes.namespace=aero \
  --conf spark.kubernetes.container.image=aero-spark:latest \
  --conf spark.kubernetes.container.image.pullPolicy=Never \
  --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark \
  --conf spark.kubernetes.authenticate.submission.caCertFile=$token/ca.crt \
  --conf spark.kubernetes.authenticate.submission.oauthTokenFile=$token/token \
  --conf spark.kubernetes.driver.pod.name="$driver" \
  --conf spark.executor.instances="$executors" \
  --conf spark.executor.cores=2 \
  --conf spark.kubernetes.executor.request.cores=1 \
  --conf spark.kubernetes.executor.limit.cores=2 \
  --conf spark.executor.memory=1g \
  --conf spark.driver.memory=1g \
  --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
  --conf spark.scheduler.maxRegisteredResourcesWaitingTime=90s \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.eventLog.enabled=true \
  --conf spark.eventLog.dir=file:///shared/spark-events \
  --conf spark.hadoop.dfs.replication=2 \
  $(volume data /data true) $(volume shared /shared false) \
  ${SPARK_CONF:-} \
  "local:///opt/aero/$app" "$@" >/dev/null 2>&1 || true

phase="$("${KUBECTL[@]}" get pod "$driver" -o jsonpath='{.status.phase}')"
echo "$name: $phase after $(($(date +%s) - started)) s with $executors executors"
if [ "$phase" != Succeeded ]; then
  "${KUBECTL[@]}" logs "$driver" --tail=60 >&2
  exit 1
fi
