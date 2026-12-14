#!/usr/bin/env bash
# A local Kubernetes cluster for the pipeline, made of containers with kind.
#
#   bash k8s/cluster.sh up <master dataset folder> <shared folder> [holdout folder]
#   bash k8s/cluster.sh image      rebuild the Spark image after a code change
#   bash k8s/cluster.sh down       delete the cluster (the shared folder is kept)
#   bash k8s/cluster.sh doctor     after a reboot: host inotify limits, system pods that crash
#   bash k8s/cluster.sh clock      after the host clock was ahead and went back: new API server
#                                  certificate, fresh pods and tokens (doctor says when)
#
# A web UI port already taken on this machine stops `up`; move it with AERO_PORT_<port>, for
# example AERO_PORT_9870=9871 when another HDFS already serves 9870.
#
# The master dataset, the holdout months and this repository are bind-mounted read-only into
# every node (/data/history, /data/holdout, /aero/repo); the shared folder read-write (/shared).
# Without a holdout folder, an empty one is made in the shared folder.
# Needs Docker with about 12 GB of memory, kubectl, and kind (on PATH, or set KIND).
set -euo pipefail
cd "$(dirname "$0")/.."
# Git Bash on Windows: do not rewrite /data and similar into Windows paths
export MSYS_NO_PATHCONV=1

KIND="${KIND:-kind}"
KUBECTL=(kubectl --context kind-aero)
# shellcheck source=k8s/images.sh
source k8s/images.sh
METRICS_SERVER_VERSION=v0.9.1

host_path() { # the form Docker expects, also from Git Bash
  if command -v cygpath >/dev/null; then cygpath -ma "$1"; else realpath "$1"; fi
}

workers() { # the worker nodes, comma-separated
  "$KIND" get nodes --name aero | grep worker | paste -sd, -
}

# Only the workers run pods, so the control plane does not need a copy (load_image: k8s/images.sh)
image() {
  docker build -f k8s/spark.Dockerfile -t aero-spark:latest .
  local first before
  first="$(workers | cut -d, -f1)"
  before="$(node_image "$first" aero-spark:latest)"
  # shellcheck disable=SC2046 # one argument per worker
  load_image aero-spark:latest $(workers | tr , ' ')
  IMAGE_CHANGED=1
  [ -n "$before" ] && [ "$before" = "$(node_image "$first" aero-spark:latest)" ] && IMAGE_CHANGED=0
  return 0
}

# The pods that run the image all the time. A replay or the stream demo may be running in spark-client
# (stream-demo.sh): a restart would kill it, so only a new image restarts them.
restart_clients() {
  if [ "${IMAGE_CHANGED:-1}" = 0 ]; then
    echo "aero-spark unchanged: spark-client and history-server keep running"
    return
  fi
  "${KUBECTL[@]}" -n aero rollout restart deployment spark-client history-server
}

inotify_check() { # many pods on one kernel run out of inotify instances: pods then crash on start
  local instances watches
  instances="$(sysctl -n fs.inotify.max_user_instances 2>/dev/null || echo 512)"
  watches="$(sysctl -n fs.inotify.max_user_watches 2>/dev/null || echo 524288)"
  if [ "$instances" -lt 512 ] || [ "$watches" -lt 524288 ]; then
    echo "Warning: inotify limits are low ($instances instances, $watches watches). Raise them with:" >&2
    echo "  sudo sysctl fs.inotify.max_user_instances=512 fs.inotify.max_user_watches=524288" >&2
    echo "and keep them after a reboot (a reboot restores 128 and kube-proxy then crashes with" >&2
    echo "\"too many open files\"):" >&2
    echo "  printf 'fs.inotify.max_user_instances=512\nfs.inotify.max_user_watches=524288\n' | sudo tee /etc/sysctl.d/99-kind.conf" >&2
    return 1
  fi
}

# After a reboot Docker starts the nodes again without `up`, so nothing checks the host: this does
doctor() {
  local status=0 pods crashing errors
  errors="$(mktemp)"
  inotify_check || status=1
  if pods="$("${KUBECTL[@]}" -n kube-system get pods --no-headers 2>"$errors")"; then
    # not running, or running but not ready (READY a/b with a < b)
    crashing="$(awk '{ split($2, r, "/") } $3 != "Completed" && ($3 != "Running" || r[1] != r[2])' <<<"$pods")"
    if [ -n "$crashing" ]; then
      printf 'System pods not running:\n%s\n' "$crashing" >&2
      echo "Once the cause is fixed: kubectl --context kind-aero -n kube-system delete pod -l k8s-app=kube-proxy" >&2
      status=1
    fi
  elif grep -q "not yet valid" "$errors"; then
    echo "The API server certificate starts later than the host clock: kind made it while the clock was" >&2
    echo "ahead. Once the clock is right (timedatectl): bash k8s/cluster.sh clock" >&2
    status=1
  else
    echo "No cluster answers (kind-aero): bash k8s/cluster.sh up ..." >&2
    status=1
  fi
  rm -f "$errors"
  [ "$status" = 0 ] && echo "Host limits and system pods look fine"
  return "$status"
}

cert_from_future() { # kind renews this certificate when a node restarts, with the clock of that moment
  docker exec aero-control-plane sh -c 'notBefore="$(openssl x509 -noout -startdate -in /etc/kubernetes/pki/apiserver.crt | cut -d= -f2)"
    [ "$(date -d "$notBefore" +%s)" -gt "$(date +%s)" ]'
}

# Seen 2026-12-13: the nodes restarted while the host clock was ~3 h ahead, then the clock went back.
# kubectl refused the API server certificate; containers stamped with the future time looked newest to
# the kubelets, which kept creating them again; ServiceAccount tokens issued then were refused, so
# CoreDNS lost the API and the brokers could not resolve each other. Volumes and data are kept.
clock() {
  if cert_from_future; then
    echo "The API server certificate starts in the future: making a new one"
    docker exec aero-control-plane sh -c 'cd /etc/kubernetes/pki && mv apiserver.crt apiserver.crt.future &&
      mv apiserver.key apiserver.key.future && kubeadm init phase certs apiserver --config /kind/kubeadm.conf >/dev/null &&
      crictl ps --name kube-apiserver -q | xargs -r crictl stop >/dev/null'
  fi
  local node
  # A container started in the future never gets its readiness probe run. The control plane's own
  # (static pods) are stopped here; every other pod is deleted below. Exited containers go, else the
  # kubelet takes the future-stamped one for the newest and backs off.
  for node in $("$KIND" get nodes --name aero); do
    docker exec "$node" sh -c 'crictl ps -q --name "^(etcd|kube-apiserver|kube-scheduler|kube-controller-manager)$" |
      xargs -r crictl stop >/dev/null
      ids="$(crictl ps -a --state exited -q)"; [ -z "$ids" ] || crictl rm $ids >/dev/null
      systemctl restart kubelet'
  done
  for _ in $(seq 60); do "${KUBECTL[@]}" get --raw /readyz >/dev/null 2>&1 && break; sleep 2; done
  "${KUBECTL[@]}" -n kube-system rollout restart deployment coredns
  "${KUBECTL[@]}" -n kube-system rollout restart deployment metrics-server 2>/dev/null || true
  "${KUBECTL[@]}" -n local-path-storage rollout restart deployment local-path-provisioner
  "${KUBECTL[@]}" -n kube-system rollout restart daemonset kube-proxy kindnet
  "${KUBECTL[@]}" -n kube-system rollout status deployment coredns --timeout=180s
  # every pod of ours: new tokens, and status the kubelets report again (a running stream stops too)
  "${KUBECTL[@]}" -n aero delete pod --all --wait=false
  "${KUBECTL[@]}" -n airflow delete pod --all --wait=false
  echo "Pods are starting again; check with: bash k8s/cluster.sh doctor and kubectl -n aero get pods"
}

host_ports() { # rewrite the hostPort of each UI from AERO_PORT_<port>; fail on a taken port
  local port wanted moved=() taken=()
  for port in $(sed -n 's/.*hostPort: \([0-9]*\).*/\1/p' k8s/kind-cluster.yaml); do
    wanted="AERO_PORT_$port"
    wanted="${!wanted:-$port}"
    if ss -ltnH "sport = :$wanted" 2>/dev/null | grep -q .; then
      taken+=("$wanted")
    fi
    moved+=(-e "s|hostPort: $port,|hostPort: $wanted,|")
  done
  if [ "${#taken[@]}" -gt 0 ]; then
    echo "Ports already in use on this machine: ${taken[*]}. Set AERO_PORT_<port> to another port." >&2
    exit 1
  fi
  sed "${moved[@]}"
}

metrics_server() { # kubectl top; kind's kubelets have self-signed certificates
  # once per cluster: a rerun works offline and does not add the flag a second time
  "${KUBECTL[@]}" -n kube-system get deployment metrics-server >/dev/null 2>&1 && return
  "${KUBECTL[@]}" apply -f "https://github.com/kubernetes-sigs/metrics-server/releases/download/$METRICS_SERVER_VERSION/components.yaml"
  "${KUBECTL[@]}" -n kube-system patch deployment metrics-server --type=json \
    -p '[{"op": "add", "path": "/spec/template/spec/containers/0/args/-", "value": "--kubelet-insecure-tls"}]'
}

shared_check() { # the shared folder is opened to every pod: only one made for the cluster
  local real
  real="$(realpath -m "$1")"
  case "$real" in
    / | "$HOME" | /home | /tmp | /root | /etc | /var | /usr | /opt | /srv | /mnt | /media)
      echo "Refusing to open $1 to the pods: give a folder of its own" >&2
      exit 1
      ;;
  esac
  # A folder passed by mistake (the repository, a home subfolder, "..") already has files: accept
  # only an empty folder or one an earlier `up` made (marker or spark-events/ of older versions)
  if [ -d "$real" ] && [ -n "$(ls -A "$real")" ] && [ ! -e "$real/.aero-shared" ] && [ ! -d "$real/spark-events" ]; then
    echo "Refusing to open $1 to the pods: it is not empty and was not made by this script" >&2
    exit 1
  fi
}

up() {
  local master="${1:?master dataset folder}" shared="${2:?shared folder}" holdout="${3:-}"
  [ -d "$master/flights" ] || { echo "$master has no flights/ folder (run batch.ingest_history first)" >&2; exit 1; }
  if [ -n "$holdout" ] && [ ! -d "$holdout/flights" ]; then
    echo "$holdout has no flights/ folder: the replay reads <holdout>/flights/YYYY_MM.parquet" >&2
    exit 1
  fi
  shared_check "$shared"
  # pods run as other users than this one: on Linux they could not write to a 755 folder. Sticky,
  # so no user deletes another's files.
  mkdir -p "$shared/spark-events"
  touch "$shared/.aero-shared"
  chmod 1777 "$shared" "$shared/spark-events"
  if [ -z "$holdout" ]; then
    holdout="$shared/empty-holdout"
    mkdir -p "$holdout"
  fi
  inotify_check || true

  clusters="$("$KIND" get clusters 2>/dev/null || true)"
  if ! grep -qx aero <<<"$clusters"; then
    local config
    config="$(mktemp)"
    sed -e "s|SHARED_DIR|$(host_path "$shared")|" -e "s|MASTER_DIR|$(host_path "$master")|" \
      -e "s|HOLDOUT_DIR|$(host_path "$holdout")|" -e "s|REPO_DIR|$(host_path .)|" k8s/kind-cluster.yaml | host_ports >"$config"
    "$KIND" create cluster --config "$(host_path "$config")"
    rm -f "$config"
  fi
  image
  metrics_server

  "${KUBECTL[@]}" apply -f k8s/base.yaml -f k8s/kafka.yaml
  # replaced by the narrower spark-driver Role (2026-12-13): a binding's role cannot be changed in place
  "${KUBECTL[@]}" delete rolebinding spark-edit --ignore-not-found >/dev/null
  restart_clients
  "${KUBECTL[@]}" -n aero rollout status deployment spark-client --timeout=180s
  "${KUBECTL[@]}" -n aero rollout status deployment history-server --timeout=180s
  "${KUBECTL[@]}" -n aero rollout status statefulset kafka --timeout=300s
  bash k8s/topics.sh create
  "${KUBECTL[@]}" get nodes -o wide
  "${KUBECTL[@]}" -n aero get pods -o wide
}

case "${1:-}" in
  up) shift; up "$@" ;;
  image) image; restart_clients ;;
  doctor) doctor ;;
  clock) clock ;;
  down) "$KIND" delete cluster --name aero ;;
  *) sed -n 2,12p "$0"; exit 1 ;;
esac
