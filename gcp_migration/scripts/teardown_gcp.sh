#!/usr/bin/env bash
# Clean teardown script: deletes Cloud Scheduler jobs, Cloud Workflows, Dataplex scans,
# BigQuery datasets, GCS bucket, and Service Accounts created by setup_gcp.sh.
# Pass --yes to skip interactive confirmation.
set -euo pipefail

export CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:-datacloud.antigravity}"

PROJECT_ID="${GCP_LAKEHOUSE_PROJECT:-moukda-lakehouse}"
REGION="${GCP_LAKEHOUSE_REGION:-asia-southeast1}"
BUCKET="${GCP_LAKEHOUSE_BUCKET:-moukda-lakehouse-openclaw-data}"
WORKFLOW_NAME="${WORKFLOW_NAME:-daily-revenue-lakehouse}"
SCHEDULER_JOB="${SCHEDULER_JOB:-daily-revenue-lakehouse-schedule}"
CONFIRM="${1:-}"

if [ "${CONFIRM}" != "--yes" ]; then
  echo "This will PERMANENTLY DELETE lakehouse resources in project ${PROJECT_ID} (${REGION}):"
  echo "  - Cloud Scheduler job: ${SCHEDULER_JOB}"
  echo "  - Cloud Workflow:      ${WORKFLOW_NAME}"
  echo "  - Dataplex scan:       silver-transactions-dq"
  echo "  - BigQuery datasets:   bronze_revenue, silver_revenue, gold_revenue (and all tables)"
  echo "  - GCS bucket:          gs://${BUCKET} (and all objects)"
  echo "  - Service Accounts:    sa-lakehouse-runner, sa-openclaw-gcp-reader (openclaw-vertex kept by default)"
  read -r -p "Type '${PROJECT_ID}' to confirm: " reply
  if [ "${reply}" != "${PROJECT_ID}" ]; then
    echo "Aborted."
    exit 1
  fi
fi

echo "==> Deleting Cloud Scheduler job (if present)"
gcloud scheduler jobs delete "${SCHEDULER_JOB}" \
  --project="${PROJECT_ID}" --location="${REGION}" --quiet 2>/dev/null || true

echo "==> Deleting Cloud Workflow (if present)"
gcloud workflows delete "${WORKFLOW_NAME}" \
  --project="${PROJECT_ID}" --location="${REGION}" --quiet 2>/dev/null || true

echo "==> Deleting Dataplex Data Quality scan (if present)"
gcloud dataplex datascans delete silver-transactions-dq \
  --project="${PROJECT_ID}" --location="${REGION}" --quiet 2>/dev/null || true

echo "==> Deleting BigQuery datasets (bronze_revenue, silver_revenue, gold_revenue)"
for ds in bronze_revenue silver_revenue gold_revenue; do
  bq rm -r -f -d "${PROJECT_ID}:${ds}" 2>/dev/null || true
done

echo "==> Deleting GCS bucket gs://${BUCKET}"
gcloud storage rm -r "gs://${BUCKET}" --project="${PROJECT_ID}" 2>/dev/null || true

echo "==> Deleting lakehouse Service Accounts (keeping openclaw-vertex unless DELETE_VERTEX_SA=1)"
for sa in sa-lakehouse-runner sa-openclaw-gcp-reader; do
  gcloud iam service-accounts delete "${sa}@${PROJECT_ID}.iam.gserviceaccount.com" \
    --project="${PROJECT_ID}" --quiet 2>/dev/null || true
done

if [ "${DELETE_VERTEX_SA:-0}" = "1" ]; then
  gcloud iam service-accounts delete "openclaw-vertex@${PROJECT_ID}.iam.gserviceaccount.com" \
    --project="${PROJECT_ID}" --quiet 2>/dev/null || true
fi

echo "Teardown complete for ${PROJECT_ID}."
