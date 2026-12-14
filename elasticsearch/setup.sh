#!/usr/bin/env bash
# Index templates, Kibana settings and the AERO dashboard, for the Elasticsearch of the speed layer.
#
#   bash elasticsearch/setup.sh            the Elasticsearch and Kibana of elasticsearch/docker-compose.yml
#   bash elasticsearch/setup.sh cluster    those of k8s/elk.yaml, reached through their pods
#
# Safe to run again: templates and saved objects are replaced, documents are kept.
# A template only shapes an index created after it, so run this before the first write.
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
WHERE="${1:-local}"
KUBECTL=(kubectl --context kind-aero -n aero)

call() { # service method path [curl arguments...]
  local service="$1" method="$2" path="$3" port=9200 pod=elasticsearch-0
  shift 3
  if [ "$service" = kibana ]; then port=5601 pod=deploy/kibana; fi
  local curl=(curl)
  if [ "$WHERE" = cluster ]; then curl=("${KUBECTL[@]}" exec -i "$pod" -- curl); fi
  "${curl[@]}" -sS -f -X "$method" "http://localhost:$port$path" "$@"
}

wait_for() { # what, then the command that succeeds once it is ready
  local what="$1"
  shift
  for _ in $(seq 60); do
    "$@" >/dev/null 2>&1 && return
    sleep 5
  done
  echo "$what does not answer" >&2
  return 1
}

kibana_ready() { call kibana GET /api/status | grep -q '"overall":{"level":"available"'; }

wait_for Elasticsearch call elasticsearch GET "/_cluster/health?wait_for_status=yellow&timeout=5s"
for template in elasticsearch/templates/*.json; do
  name="$(basename "$template" .json)"
  call elasticsearch PUT "/_index_template/$name" -H 'Content-Type: application/json' --data-binary @- <"$template" >/dev/null
  echo "template $name"
done

wait_for Kibana kibana_ready
# The windows carry each airport's local clock labelled UTC: show them as they are.
# A filter on the airport must not empty the airline charts, whose index has no airport field.
call kibana POST /api/kibana/settings -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  -d '{"changes": {"dateFormat:tz": "UTC", "courier:ignoreFilterIfFieldNotInIndex": true}}' >/dev/null
imported="$(call kibana POST '/api/saved_objects/_import?overwrite=true' -H 'kbn-xsrf: true' \
  -F 'file=@-;filename=aero.ndjson' <elasticsearch/kibana/aero.ndjson)"
grep -q '"success":true' <<<"$imported" || { echo "$imported" >&2; exit 1; }
echo "dashboard imported: $(grep -o '"successCount":[0-9]*' <<<"$imported")"
echo "Kibana: http://localhost:5601/app/dashboards#/view/aero-speed-layer"
