#!/usr/bin/env bash
# Creates a paused Cloud Scheduler job that triggers the Cloud Workflows revenue
# pipeline daily at 06:00 Asia/Bangkok. Kept PAUSED by default to avoid unexpected
# credit burn until ready for scheduled production runs.
set -euo pipefail

PROJECT_ID="${GCP_LAKEHOUSE_PROJECT:-moukda-lakehouse}"
REGION="${GCP_LAKEHOUSE_REGION:-asia-southeast1}"
WORKFLOW_NAME="${WORKFLOW_NAME:-daily-revenue-lakehouse}"
SCHEDULER_JOB="${SCHEDULER_JOB:-daily-revenue-lakehouse-schedule}"
RUNNER_SA="sa-lakehouse-runner@${PROJECT_ID}.iam.gserviceaccount.com"

URI="https://workflowexecutions.googleapis.com/v1/projects/${PROJECT_ID}/locations/${REGION}/workflows/${WORKFLOW_NAME}/executions"

CLOUDSDK_METRICS_ENVIRONMENT=datacloud.antigravity gcloud scheduler jobs create http "${SCHEDULER_JOB}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --schedule="0 6 * * *" \
  --time-zone="Asia/Bangkok" \
  --uri="${URI}" \
  --http-method=POST \
  --oauth-service-account-email="${RUNNER_SA}" \
  --headers="Content-Type=application/json" \
  --message-body='{"argument":"{\"inject_fault\":\"none\"}"}' \
  --description="Daily Stripe revenue lakehouse pipeline (paused by default)"

# Pause immediately so no scheduled credit spend occurs until explicitly resumed.
CLOUDSDK_METRICS_ENVIRONMENT=datacloud.antigravity gcloud scheduler jobs pause "${SCHEDULER_JOB}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}"

echo "Created and paused Cloud Scheduler job ${SCHEDULER_JOB} in ${REGION}."
echo "To enable daily runs: gcloud scheduler jobs resume ${SCHEDULER_JOB} --project=${PROJECT_ID} --location=${REGION}"
