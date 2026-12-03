#!/usr/bin/env bash
# Creates (or updates) the Cloud Scheduler job that runs the monthly batch layer.
# Run it once, after the us-bearu service has been deployed:
#   GCP_PROJECT_ID=<id> bash setup/schedule_batch.sh
set -euo pipefail

PROJECT_ID="${GCP_PROJECT_ID:?Set GCP_PROJECT_ID}"
REGION="${CLOUD_RUN_REGION:-asia-east1}"
SERVICE="${SERVICE_NAME:-us-bearu}"
JOB="aero-monthly-batch"
SCHEDULE="${SCHEDULE:-0 2 20 * *}"
SA_NAME="aero-scheduler"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud services enable cloudscheduler.googleapis.com --project "$PROJECT_ID"

if ! gcloud iam service-accounts describe "$SA_EMAIL" --project "$PROJECT_ID" >/dev/null 2>&1; then
  gcloud iam service-accounts create "$SA_NAME" --project "$PROJECT_ID" \
    --display-name "AERO batch scheduler"
fi

# The service does not accept anonymous calls
gcloud run services add-iam-policy-binding "$SERVICE" --project "$PROJECT_ID" --region "$REGION" \
  --member "serviceAccount:${SA_EMAIL}" --role roles/run.invoker

URL="$(gcloud run services describe "$SERVICE" --project "$PROJECT_ID" --region "$REGION" --format 'value(status.url)')"

if gcloud scheduler jobs describe "$JOB" --project "$PROJECT_ID" --location "$REGION" >/dev/null 2>&1; then
  ACTION=update
else
  ACTION=create
fi

gcloud scheduler jobs "$ACTION" http "$JOB" --project "$PROJECT_ID" --location "$REGION" \
  --schedule "$SCHEDULE" --time-zone "Etc/UTC" \
  --uri "${URL}/api/v1/us_bearu/collect-data/next" --http-method POST \
  --oidc-service-account-email "$SA_EMAIL" --oidc-token-audience "$URL" \
  --attempt-deadline 900s

echo "Done. Test it with: gcloud scheduler jobs run $JOB --project $PROJECT_ID --location $REGION"
