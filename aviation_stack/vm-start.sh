#!/usr/bin/env bash
# Start or update the speed layer on the VM: Zookeeper, Kafka, Kafdrop, consumer and producer.
# The deploy workflow runs this after copying the folder; it is safe to run again.
set -euo pipefail
cd "$(dirname "$0")"

if [ ! -f .env ]; then
  echo "Missing $PWD/.env (copy .env.example and fill it in)" >&2
  exit 1
fi
for name in AVIATIONSTACK_API_KEY GCP_PROJECT_ID; do
  if ! grep -Eq "^${name}=.+" .env; then
    echo "${name} is not set in $PWD/.env" >&2
    exit 1
  fi
done

bash docker-setup.sh

JAR=spark-bigquery-with-dependencies_2.12-0.41.1.jar
mkdir -p jar
if [ ! -s "jar/$JAR" ]; then
  curl -fL --retry 3 -o "jar/$JAR.part" "https://storage.googleapis.com/spark-lib/bigquery/$JAR"
  mv "jar/$JAR.part" "jar/$JAR"
fi

compose() {
  sudo docker compose -f docker-compose.yml -f docker-compose.app.yml "$@"
}

compose up -d --build --remove-orphans
compose ps
