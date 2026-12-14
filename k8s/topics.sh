#!/usr/bin/env bash
# The Kafka topics of the pipeline, defined in one place. The brokers do not create topics on
# their own (KAFKA_AUTO_CREATE_TOPICS_ENABLE=false), so this is the only way a topic appears.
#
#   bash k8s/topics.sh create              create every topic that is missing and set the settings
#                                          below on every topic (safe to repeat; partition counts are
#                                          never changed)
#   bash k8s/topics.sh recreate <topic>    delete a topic, wait until it is gone, create it again
#   bash k8s/topics.sh delete <topic>
#   bash k8s/topics.sh describe            partitions, replicas, in-sync copies and settings
#   bash k8s/topics.sh broker              the name of a broker pod that is up, for other scripts
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
KUBECTL=(kubectl --context kind-aero -n aero)

# name partitions replication-factor min-insync-replicas extra-settings(comma-separated)
# retention.bytes is per partition, and every broker holds a copy of every partition: 3 x (256 MiB +
# a 32 MiB active segment) = 0.84 GiB per broker. In kind the three broker volumes share the host disk
# and local-path does not enforce their 2 Gi claim, so the three together may use 2.5 GiB
# (tests/test_topics_config.py). At the measured 124 bytes per replay message on disk (gzip), a
# partition holds about 2.2 million messages: the whole holdout (3.6 million over 3 partitions) fits.
TOPICS=(
  "aviation.replay 3 3 2 retention.ms=604800000,retention.bytes=268435456,segment.bytes=33554432"
  "aviation.api 3 3 2 retention.ms=2592000000"
  "aviation.faa 1 3 2 retention.ms=2592000000"
  "bench.p1 1 3 2 retention.ms=3600000"
  "bench.p3 3 3 2 retention.ms=3600000"
  "bench.p6 6 3 2 retention.ms=3600000"
  "bench.minisr3 3 3 3 retention.ms=3600000"
)

broker() { # a broker that is up. With a machine down, kafka-0 may be the one missing, and its pod
  # still shows ready for a while: skip pods on nodes that are not Ready.
  local down pod node
  down="$(kubectl --context kind-aero get nodes --no-headers | awk '$2 != "Ready" {print $1}')"
  while read -r pod node; do
    grep -qx "$node" <<<"$down" || { echo "$pod"; return; }
  done < <("${KUBECTL[@]}" get pods -l app=kafka \
    -o jsonpath='{range .items[?(@.status.containerStatuses[0].ready==true)]}{.metadata.name} {.spec.nodeName}{"\n"}{end}')
  echo "No Kafka broker is ready" >&2
  exit 1
}

kafka_topics() { # without the warning about '.' in topic names, printed on every call
  "${KUBECTL[@]}" exec "$(broker)" -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 "$@" 2>&1 |
    { grep -v 'could collide' || true; }
}

definition() { # the line of TOPICS for a topic name
  local line
  for line in "${TOPICS[@]}"; do
    if [ "${line%% *}" = "$1" ]; then
      echo "$line"
      return
    fi
  done
  echo "Unknown topic $1; known: $(printf '%s ' "${TOPICS[@]%% *}")" >&2
  exit 1
}

create_one() {
  local name partitions replicas isr extra args=() setting
  read -r name partitions replicas isr extra <<<"$(definition "$1")"
  args=(--create --if-not-exists --topic "$name" --partitions "$partitions" --replication-factor "$replicas"
    --config "min.insync.replicas=$isr")
  IFS=, read -ra settings <<<"$extra"
  for setting in "${settings[@]}"; do
    args+=(--config "$setting")
  done
  kafka_topics "${args[@]}"
  # --if-not-exists leaves the settings of an existing topic as they were
  "${KUBECTL[@]}" exec "$(broker)" -- /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:9092 \
    --alter --entity-type topics --entity-name "$name" --add-config "min.insync.replicas=$isr${extra:+,$extra}"
}

gone() { ! kafka_topics --list | grep -qx "$1"; }

case "${1:-}" in
  create)
    for line in "${TOPICS[@]}"; do
      for attempt in 1 2 3 4 5; do # right after the brokers start, the controller may not be elected yet
        create_one "${line%% *}" && break
        [ "$attempt" -lt 5 ] || { echo "Could not create ${line%% *}" >&2; exit 1; }
        sleep 5
      done
    done
    ;;
  recreate)
    topic="${2:?topic}"
    definition "$topic" >/dev/null
    kafka_topics --delete --if-exists --topic "$topic"
    for _ in $(seq 60); do # deletion is asynchronous: a create too early fails
      gone "$topic" && break
      sleep 1
    done
    gone "$topic" || { echo "$topic is still being deleted after 60 s" >&2; exit 1; }
    create_one "$topic"
    ;;
  delete) kafka_topics --delete --if-exists --topic "${2:?topic}" ;;
  describe) kafka_topics --describe --exclude-internal ;;
  broker) broker ;;
  *) echo "usage: $0 create | recreate <topic> | delete <topic> | describe | broker" >&2; exit 2 ;;
esac
