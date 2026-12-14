#!/usr/bin/env bash
# Apache Airflow on the local cluster (chart 1.22.0, Airflow 3.2.2, LocalExecutor + PostgreSQL),
# reading its DAGs from airflow/dags/ of this repository. Needs `bash k8s/cluster.sh up` first.
#
#   bash k8s/airflow.sh up         install or upgrade; UI at http://127.0.0.1:8080 (user admin)
#   bash k8s/airflow.sh password   print the admin password
#   bash k8s/airflow.sh status     pods, DAGs and import errors
#   bash k8s/airflow.sh down       remove Airflow (the metadata database goes with it)
#
# Passwords and keys are random, made once and kept in Secrets of namespace airflow; none of them
# is written to disk or passed on a command line. If aviation_stack/.env has AVIATIONSTACK_API_KEY,
# `up` copies it into the Secret aviationstack-api of namespace aero for the aero_api_poll DAG.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
CHART_VERSION=1.22.0
K=(kubectl --context kind-aero)
A=("${K[@]}" -n airflow)
HELM=(helm --kube-context kind-aero -n airflow)
SCHEDULER=statefulset/airflow-scheduler  # a StatefulSet with LocalExecutor (task logs on its volume)
KIND="${KIND:-kind}"
# The image of the sidecar that hands a task's XCom back (KubernetesPodOperator do_xcom_push): the
# provider's pinned default, loaded into the nodes so a demo without Internet does not wait 180 s
# for a pull, and given requests/limits like every other pod (spec v2 7.5)
SIDECAR=alpine:3.23.4

random() { openssl rand -hex 24; }

# secret_once NAME KEY: create Secret NAME whose KEY is the line read from stdin, unless it exists
secret_once() {
  if "${A[@]}" get secret "$1" >/dev/null 2>&1; then cat >/dev/null; return; fi
  "${A[@]}" create secret generic "$1" --from-file="$2"=/dev/stdin >/dev/null
  echo "created secret $1"
}

secret_value() { "${A[@]}" get secret "$1" -o "jsonpath={.data.$2}" | base64 -d; }

secrets() {
  if ! "${A[@]}" get secret airflow-pg >/dev/null 2>&1; then
    "${A[@]}" create secret generic airflow-pg --from-env-file=<(
      printf 'POSTGRES_USER=airflow\nPOSTGRES_DB=airflow\nPOSTGRES_PASSWORD=%s\n' "$(random)") >/dev/null
    echo "created secret airflow-pg"
  fi
  local pw
  pw=$(secret_value airflow-pg POSTGRES_PASSWORD)
  printf 'postgresql://airflow:%s@airflow-pg.airflow:5432/airflow?sslmode=disable' "$pw" | secret_once airflow-metadata connection
  # Fernet keys are 32 bytes, url-safe base64
  openssl rand -base64 32 | tr '+/' '-_' | tr -d '\n' | secret_once airflow-fernet fernet-key
  random | tr -d '\n' | secret_once airflow-api api-secret-key
  random | tr -d '\n' | secret_once airflow-jwt jwt-secret
  random | tr -d '\n' | secret_once airflow-admin password
}

api_key() {
  local env=aviation_stack/.env key
  [ -f "$env" ] || { echo "no $env: aero_api_poll will fail until the Secret aviationstack-api exists"; return; }
  key=$(sed -n 's/^AVIATIONSTACK_API_KEY=//p' "$env" | tail -1 | tr -d '"'"'"'\r')
  [ -n "$key" ] || { echo "AVIATIONSTACK_API_KEY is empty in $env"; return; }
  "${K[@]}" -n aero create secret generic aviationstack-api --from-file=api_key=<(printf '%s' "$key") \
    --dry-run=client -o yaml | "${K[@]}" apply -f - >/dev/null
  echo "secret aero/aviationstack-api updated from $env"
}

pools() {
  local i
  for i in $(seq 30); do
    "${A[@]}" exec "$SCHEDULER" -c scheduler -- airflow pools list >/dev/null 2>&1 && break
    [ "$i" = 30 ] && { echo "scheduler not answering"; return 1; }
    sleep 5
  done
  # One Spark job at a time: the kind nodes share one machine. One API poll at a time: 100 requests a month.
  "${A[@]}" exec "$SCHEDULER" -c scheduler -- airflow pools set spark_heavy 1 "Spark jobs (driver pod + executors)" >/dev/null
  "${A[@]}" exec "$SCHEDULER" -c scheduler -- airflow pools set aviationstack_quota 1 "AviationStack free plan" >/dev/null
  "${A[@]}" exec "$SCHEDULER" -c scheduler -- airflow pools list
}

admin() { # the CLI asks for the password when -p is not given: it comes on stdin, never in argv
  if "${A[@]}" exec "$SCHEDULER" -c scheduler -- airflow users list 2>/dev/null | grep -qw admin; then return; fi
  local pw
  pw=$(secret_value airflow-admin password)
  printf '%s\n%s\n' "$pw" "$pw" | "${A[@]}" exec -i "$SCHEDULER" -c scheduler -- airflow users create \
    -u admin -r Admin -f AERO -l Admin -e admin@aero.invalid 2>&1 | grep -E 'created|exists|rror' || true
}

# shellcheck source=k8s/images.sh
source k8s/images.sh

hadoop() { # what the MapReduce step of aero_batch_hdfs runs on
  local workers
  docker image inspect aero-hadoop:3.3.6 >/dev/null 2>&1 ||
    docker build -t aero-hadoop:3.3.6 - <k8s/hadoop-python.Dockerfile
  workers="$("$KIND" get nodes --name aero | grep worker)"
  # shellcheck disable=SC2086 # one argument per worker
  load_image aero-hadoop:3.3.6 $workers
  "${K[@]}" -n aero create configmap mr-scripts --from-file=mapreduce/mapper.py --from-file=mapreduce/reducer.py \
    --dry-run=client -o yaml | "${K[@]}" apply -f - >/dev/null
}

sidecar() { # each worker pulls it once (`kind load` fails on this multi-platform image)
  local node
  for node in $("$KIND" get nodes --name aero | grep worker); do
    docker exec "$node" crictl inspecti "docker.io/library/$SIDECAR" >/dev/null 2>&1 ||
      docker exec "$node" crictl pull "docker.io/library/$SIDECAR" >/dev/null
  done
}

# kubernetes_default, the connection every KubernetesPodOperator uses, as an environment variable
connection_values() {
  python3 - "$SIDECAR" <<'PY'
import json, sys
extra = {"in_cluster": True, "xcom_sidecar_container_image": sys.argv[1],
         "xcom_sidecar_container_resources": json.dumps(
             {"requests": {"cpu": "10m", "memory": "16Mi"}, "limits": {"memory": "64Mi"}})}
conn = json.dumps({"conn_type": "kubernetes", "extra": extra})
print(json.dumps({"env": [{"name": "AIRFLOW_CONN_KUBERNETES_DEFAULT", "value": conn}]}))
PY
}

up() {
  "${K[@]}" get ns aero >/dev/null || { echo "run bash k8s/cluster.sh up first"; exit 1; }
  "${K[@]}" create namespace airflow --dry-run=client -o yaml | "${K[@]}" apply -f - >/dev/null
  secrets
  "${K[@]}" apply -f k8s/airflow-pg.yaml -f k8s/airflow-rbac.yaml
  "${A[@]}" rollout status deploy/airflow-pg --timeout=300s
  helm repo list 2>/dev/null | grep -q '^apache-airflow' || helm repo add apache-airflow https://airflow.apache.org
  helm repo update apache-airflow >/dev/null
  sidecar
  hadoop
  "${HELM[@]}" upgrade --install airflow apache-airflow/airflow --version "$CHART_VERSION" \
    -f k8s/airflow-values.yaml -f <(connection_values) --wait --timeout 15m --hide-notes
  pools
  admin
  api_key
  echo "Airflow: http://127.0.0.1:8080  user admin, password: bash k8s/airflow.sh password"
}

status() {
  "${A[@]}" get pods -o wide
  "${A[@]}" exec "$SCHEDULER" -c scheduler -- airflow dags list
  "${A[@]}" exec "$SCHEDULER" -c scheduler -- airflow dags list-import-errors
}

down() {
  # job pods outlive Airflow otherwise: a replay would keep sending with nothing left to stop it
  "${K[@]}" -n aero delete pods -l aero-job --ignore-not-found --wait=true
  "${HELM[@]}" uninstall airflow --ignore-not-found --wait || true
  "${K[@]}" delete -f k8s/airflow-rbac.yaml --ignore-not-found
  "${K[@]}" delete namespace airflow --ignore-not-found
}

case "${1:-}" in
  up) up ;;
  password) secret_value airflow-admin password; echo ;;
  status) status ;;
  down) down ;;
  *) sed -n 2,13p "$0"; exit 1 ;;
esac
