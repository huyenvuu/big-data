# Sourced by the Kafka experiments: a pod with the Kafka command-line tools, apart from the brokers.
# It mounts /shared like the Spark pods, so files pass through there (kubectl exec -i drops large
# inputs: "Copying stdin failed ... websocket: close sent").
#   client_up [node]    start pod kafka-bench (on that node if given) and wait until it runs
#   in_client <cmd...>  run a command in it
#   client_down
# shellcheck shell=bash
KUBECTL=(kubectl --context kind-aero -n aero)
BOOTSTRAP="${BOOTSTRAP:-kafka.aero.svc.cluster.local:9092}"

client_up() {
  local node="${1:-}"
  "${KUBECTL[@]}" delete pod kafka-bench --ignore-not-found --wait=true >/dev/null
  "${KUBECTL[@]}" apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: kafka-bench, namespace: aero, labels: {app: kafka-bench}}
spec:
  ${node:+nodeName: $node}
  restartPolicy: Never
  enableServiceLinks: false
  containers:
    - name: tools
      image: apache/kafka:3.7.1
      imagePullPolicy: IfNotPresent
      command: [sleep, infinity]
      env: [{name: KAFKA_HEAP_OPTS, value: "-Xms256m -Xmx512m"}]
      resources: {limits: {memory: 768Mi}}
      volumeMounts: [{name: shared, mountPath: /shared}]
  volumes: [{name: shared, hostPath: {path: /shared}}]
YAML
  "${KUBECTL[@]}" wait --for=condition=Ready pod/kafka-bench --timeout=120s >/dev/null
}

in_client() { "${KUBECTL[@]}" exec -i kafka-bench -- "$@"; }

client_down() { "${KUBECTL[@]}" delete pod kafka-bench --ignore-not-found --wait=false >/dev/null; }

topic_size() { # messages in a topic: the sum of the end offsets (the topics start empty), or
  # "error": with a broker down the tool can fail, and that must not read as an empty topic
  local offsets
  if offsets="$(in_client /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server "$BOOTSTRAP" --topic "$1" </dev/null 2>/dev/null)" &&
    [ -n "$offsets" ]; then
    awk -F: '{n += $3} END {print n + 0}' <<<"$offsets"
  else
    echo error
  fi
}

perf() { # topic records [producer props...] -> records the brokers acknowledged, or "error"
  # The summary line of kafka-producer-perf-test counts only acknowledged records (a failed one
  # prints its exception instead); no summary line means the run itself failed.
  local topic="$1" records="$2" summary
  shift 2
  summary="$(in_client /opt/kafka/bin/kafka-producer-perf-test.sh --topic "$topic" --num-records "$records" \
    --record-size 500 --throughput -1 --producer-props bootstrap.servers="$BOOTSTRAP" "$@" </dev/null 2>&1 |
    grep '99.9th' | tail -1)" || true
  if [ -n "$summary" ]; then awk '{print $1}' <<<"$summary"; else echo error; fi
}
