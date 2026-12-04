#!/usr/bin/env bash
# Create, once, the Google Cloud resources that the pipeline deploys to.
# Run it as an owner of the project, for example in Cloud Shell:
#   GCP_PROJECT_ID=<id> bash setup/provision_gcp.sh
# It skips what already exists. The project needs billing enabled.
set -euo pipefail

PROJECT_ID="${GCP_PROJECT_ID:?Set GCP_PROJECT_ID}"
BUCKET="${GCS_BUCKET:-${PROJECT_ID}-aero-data}"
# These names must match .github/workflows/deploy.yml
DATA_REGION=asia-east2
REGISTRY_REGION=asia
REPOSITORY=asia-service
VM_NAME="${VM_NAME:-aero-speed}"
VM_ZONE="${VM_ZONE:-asia-east2-a}"

gc() { gcloud --project "$PROJECT_ID" "$@"; }

gc services enable run.googleapis.com artifactregistry.googleapis.com compute.googleapis.com \
  bigquery.googleapis.com storage.googleapis.com iam.googleapis.com

gc artifacts repositories describe "$REPOSITORY" --location "$REGISTRY_REGION" >/dev/null 2>&1 ||
  gc artifacts repositories create "$REPOSITORY" --location "$REGISTRY_REGION" --repository-format docker

gc storage buckets describe "gs://$BUCKET" >/dev/null 2>&1 ||
  gc storage buckets create "gs://$BUCKET" --location "$DATA_REGION"

service_account() {
  local email="$1@${PROJECT_ID}.iam.gserviceaccount.com"
  if ! gc iam service-accounts describe "$email" >/dev/null 2>&1; then
    gc iam service-accounts create "$1" >&2
    sleep 15 # a new account takes a moment to be usable
  fi
  echo "$email"
}

grant() {
  local email="$1"
  shift
  for role in "$@"; do
    gcloud projects add-iam-policy-binding "$PROJECT_ID" --member "serviceAccount:$email" \
      --role "$role" --condition None >/dev/null
  done
}

# GitHub Actions deploys with this account
DEPLOYER="$(service_account aero-deployer)"
grant "$DEPLOYER" roles/run.admin roles/artifactregistry.writer roles/iam.serviceAccountUser \
  roles/compute.instanceAdmin.v1

# The VM writes the real-time table with this account, so it needs no key file
VM_ACCOUNT="$(service_account aero-vm)"
grant "$VM_ACCOUNT" roles/bigquery.dataEditor roles/bigquery.jobUser

# Cloud Run runs the API as the default compute account
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format 'value(projectNumber)')"
RUNTIME="${PROJECT_NUMBER}-compute@developer.gserviceaccount.com"
grant "$RUNTIME" roles/bigquery.dataEditor roles/bigquery.jobUser
gc storage buckets add-iam-policy-binding "gs://$BUCKET" --member "serviceAccount:$RUNTIME" \
  --role roles/storage.admin >/dev/null

gc compute instances describe "$VM_NAME" --zone "$VM_ZONE" >/dev/null 2>&1 ||
  gc compute instances create "$VM_NAME" --zone "$VM_ZONE" --machine-type e2-standard-2 \
    --image-family debian-12 --image-project debian-cloud --boot-disk-size 30GB \
    --service-account "$VM_ACCOUNT" --scopes cloud-platform

cat <<EOF

Done. Now, in the GitHub repository (Settings > Secrets and variables > Actions):
  secrets:  GCP_PROJECT_ID = ${PROJECT_ID}
            AVIATIONSTACK_API_KEY = <your key>
            GCP_SA_KEY = the content of deployer-key.json, created with
              gcloud iam service-accounts keys create deployer-key.json --iam-account ${DEPLOYER}
  variables: GCS_BUCKET = ${BUCKET}
             VM_NAME = ${VM_NAME}, VM_ZONE = ${VM_ZONE}
EOF
