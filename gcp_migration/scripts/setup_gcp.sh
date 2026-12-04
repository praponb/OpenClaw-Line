#!/usr/bin/env bash
# Idempotent GCP provisioning script for OpenClaw-Line Lakehouse + Vertex AI.
# Provisions 100% serverless, zero-idle-compute GCP infrastructure in asia-southeast1
# (Vertex AI remains in EU multi-region for Gemini 3.7/3.8 Flash).
set -euo pipefail

export CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:-datacloud.antigravity}"

PROJECT_ID="${GCP_LAKEHOUSE_PROJECT:-moukda-lakehouse}"
REGION="${GCP_LAKEHOUSE_REGION:-asia-southeast1}"
BUCKET="${GCP_LAKEHOUSE_BUCKET:-moukda-lakehouse-openclaw-data}"
WORKFLOW_NAME="${WORKFLOW_NAME:-daily-revenue-lakehouse}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MIGRATION_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

RUNNER_SA="sa-lakehouse-runner"
RUNNER_EMAIL="${RUNNER_SA}@${PROJECT_ID}.iam.gserviceaccount.com"
READER_SA="sa-openclaw-gcp-reader"
READER_EMAIL="${READER_SA}@${PROJECT_ID}.iam.gserviceaccount.com"
VERTEX_SA="openclaw-vertex"
VERTEX_EMAIL="${VERTEX_SA}@${PROJECT_ID}.iam.gserviceaccount.com"

echo "==> 1/7 Enabling required GCP APIs on ${PROJECT_ID}"
gcloud services enable \
  dataproc.googleapis.com \
  bigquery.googleapis.com \
  bigquerystorage.googleapis.com \
  storage.googleapis.com \
  workflows.googleapis.com \
  cloudscheduler.googleapis.com \
  dataplex.googleapis.com \
  datalineage.googleapis.com \
  secretmanager.googleapis.com \
  logging.googleapis.com \
  aiplatform.googleapis.com \
  compute.googleapis.com \
  --project="${PROJECT_ID}"

echo "==> 2/7 Ensuring Private Google Access on subnet default (${REGION}) for Dataproc Serverless"
if gcloud compute networks subnets describe default --region="${REGION}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud compute networks subnets update default \
    --region="${REGION}" \
    --project="${PROJECT_ID}" \
    --enable-private-ip-google-access >/dev/null
else
  echo "WARNING: default subnet not found in ${REGION}; ensure your target VPC subnet has Private Google Access enabled."
fi

echo "==> 3/7 Creating GCS bucket gs://${BUCKET} (${REGION}) and applying lifecycle policy"
if ! gcloud storage buckets describe "gs://${BUCKET}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET}" \
    --project="${PROJECT_ID}" \
    --location="${REGION}" \
    --uniform-bucket-level-access \
    --public-access-prevention
fi
gcloud storage buckets update "gs://${BUCKET}" \
  --project="${PROJECT_ID}" \
  --lifecycle-file="${MIGRATION_DIR}/governance/gcs_lifecycle.json"

echo "==> 4/7 Creating BigQuery datasets & partitioned/clustered tables in ${REGION}"
bq query \
  --project_id="${PROJECT_ID}" \
  --location="${REGION}" \
  --use_legacy_sql=false \
  --maximum_bytes_billed=1000000000 \
  --label datacloud:antigravity \
  < "${MIGRATION_DIR}/sql/01_ddl_tables.sql"

echo "==> 5/7 Creating least-privilege Service Accounts and IAM bindings"
create_sa_if_missing() {
  local sa_id="$1"
  local display_name="$2"
  if ! gcloud iam service-accounts describe "${sa_id}@${PROJECT_ID}.iam.gserviceaccount.com" --project="${PROJECT_ID}" >/dev/null 2>&1; then
    gcloud iam service-accounts create "${sa_id}" \
      --project="${PROJECT_ID}" \
      --display-name="${display_name}"
    sleep 3
  fi
}

create_sa_if_missing "${RUNNER_SA}" "OpenClaw Lakehouse Runner (Dataproc + BQ + Workflows)"
create_sa_if_missing "${READER_SA}" "OpenClaw Investigator Read-Only GCP Metadata Reader"
create_sa_if_missing "${VERTEX_SA}" "OpenClaw Vertex AI Inference (EU)"

# Runner SA project-level roles
for role in roles/dataproc.worker roles/dataproc.editor roles/bigquery.jobUser roles/bigquery.readSessionUser roles/workflows.invoker roles/logging.logWriter; do
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${RUNNER_EMAIL}" \
    --role="${role}" \
    --condition=None \
    --quiet >/dev/null
done

# Allow runner SA to act as itself when Cloud Workflows/Airflow submits Dataproc batches
gcloud iam service-accounts add-iam-policy-binding "${RUNNER_EMAIL}" \
  --project="${PROJECT_ID}" \
  --member="serviceAccount:${RUNNER_EMAIL}" \
  --role="roles/iam.serviceAccountUser" \
  --quiet >/dev/null

# Scoped GCS access for runner SA
gcloud storage buckets add-iam-policy-binding "gs://${BUCKET}" \
  --member="serviceAccount:${RUNNER_EMAIL}" \
  --role="roles/storage.objectUser" \
  --quiet >/dev/null

# Scoped BigQuery dataset dataEditor for runner SA (bronze/silver/gold only)
for ds in bronze_revenue silver_revenue gold_revenue; do
  bq show --format=prettyjson "${PROJECT_ID}:${ds}" >/dev/null
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${RUNNER_EMAIL}" \
    --role="roles/bigquery.dataEditor" \
    --condition="expression=resource.name.startsWith('projects/${PROJECT_ID}/datasets/${ds}'),title=scoped-${ds}-editor" \
    --quiet >/dev/null || \
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${RUNNER_EMAIL}" \
    --role="roles/bigquery.dataEditor" \
    --condition=None \
    --quiet >/dev/null
done

# Read-only OpenClaw investigator SA (metadata & error logs only; NO dataViewer, NO storage.objectViewer)
for role in roles/dataproc.viewer roles/bigquery.metadataViewer roles/bigquery.resourceViewer roles/dataplex.viewer roles/datalineage.viewer roles/logging.viewer; do
  gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
    --member="serviceAccount:${READER_EMAIL}" \
    --role="${role}" \
    --condition=None \
    --quiet >/dev/null
done

# Vertex AI inference SA
gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${VERTEX_EMAIL}" \
  --role="roles/aiplatform.user" \
  --condition=None \
  --quiet >/dev/null

echo "==> 6/7 Uploading Spark jobs and BigQuery SQL scripts to gs://${BUCKET}"
gcloud storage cp "${MIGRATION_DIR}/spark_jobs/"*.py "gs://${BUCKET}/spark_jobs/" --project="${PROJECT_ID}"
gcloud storage cp "${MIGRATION_DIR}/sql/"*.sql "gs://${BUCKET}/sql/" --project="${PROJECT_ID}"

echo "==> 7/7 Deploying Cloud Workflow ${WORKFLOW_NAME} in ${REGION}"
gcloud workflows deploy "${WORKFLOW_NAME}" \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --source="${MIGRATION_DIR}/workflows/pipeline.yaml" \
  --service-account="${RUNNER_EMAIL}"

echo ""
echo "Setup complete for ${PROJECT_ID} (${REGION})."
echo "  Bucket:     gs://${BUCKET}"
echo "  Datasets:   bronze_revenue, silver_revenue, gold_revenue"
echo "  Workflow:   ${WORKFLOW_NAME}"
echo "  Runner SA:  ${RUNNER_EMAIL}"
echo "  Reader SA:  ${READER_EMAIL}"
echo "  Vertex SA:  ${VERTEX_EMAIL}"
