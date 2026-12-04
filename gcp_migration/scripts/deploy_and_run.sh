#!/usr/bin/env bash
# Uploads latest Spark/SQL assets, dry-runs BigQuery SQL, and executes one hybrid
# end-to-end pipeline run on moukda-lakehouse (Dataproc Serverless Land+Bronze -> BQ Silver+Gold).
set -euo pipefail

export CLOUDSDK_METRICS_ENVIRONMENT="${CLOUDSDK_METRICS_ENVIRONMENT:-datacloud.antigravity}"

PROJECT_ID="${GCP_LAKEHOUSE_PROJECT:-moukda-lakehouse}"
REGION="${GCP_LAKEHOUSE_REGION:-asia-southeast1}"
BUCKET="${GCP_LAKEHOUSE_BUCKET:-moukda-lakehouse-openclaw-data}"
RUNNER_SA="sa-lakehouse-runner@${PROJECT_ID}.iam.gserviceaccount.com"
RUN_DATE="${RUN_DATE:-$(TZ=Asia/Bangkok date +%Y-%m-%d)}"
INJECT_FAULT="${INJECT_FAULT:-none}"
RUN_STAMP="$(date -u +%Y%m%d%H%M%S)"
LANDED_FILE="${LANDED_FILE:-events-${RUN_DATE}-${RUN_STAMP}.json}"
DRY_RUN_ONLY="${DRY_RUN_ONLY:-0}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MIGRATION_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

echo "==> 1/5 Uploading latest Spark jobs and SQL to gs://${BUCKET}"
gcloud storage cp "${MIGRATION_DIR}/spark_jobs/"*.py "gs://${BUCKET}/spark_jobs/" --project="${PROJECT_ID}"
gcloud storage cp "${MIGRATION_DIR}/sql/"*.sql "gs://${BUCKET}/sql/" --project="${PROJECT_ID}"

echo "==> 2/5 BigQuery SQL --dry_run validation (maximum_bytes_billed=1GB)"
bq query \
  --project_id="${PROJECT_ID}" \
  --location="${REGION}" \
  --use_legacy_sql=false \
  --dry_run \
  --maximum_bytes_billed=1000000000 \
  --label datacloud:antigravity \
  --parameter="run_date:DATE:${RUN_DATE}" \
  --parameter="landed_file:STRING:${LANDED_FILE}" \
  < "${MIGRATION_DIR}/sql/02_silver_transactions.sql"

bq query \
  --project_id="${PROJECT_ID}" \
  --location="${REGION}" \
  --use_legacy_sql=false \
  --dry_run \
  --maximum_bytes_billed=1000000000 \
  --label datacloud:antigravity \
  --parameter="run_date:DATE:${RUN_DATE}" \
  < "${MIGRATION_DIR}/sql/03_gold_daily_revenue.sql"

if [ "${DRY_RUN_ONLY}" = "1" ]; then
  echo "DRY_RUN_ONLY=1 set; skipping live batch execution."
  exit 0
fi

SPARK_PROPS="spark.dynamicAllocation.enabled=true,spark.dynamicAllocation.minExecutors=2,spark.dynamicAllocation.maxExecutors=4,spark.executor.cores=4,spark.executor.memory=4g"

echo "==> 3/5 Submitting Dataproc Serverless batch: land_stripe_events (run_date=${RUN_DATE}, fault=${INJECT_FAULT})"
gcloud dataproc batches submit pyspark "gs://${BUCKET}/spark_jobs/01_land_stripe_events.py" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --batch="openclaw-land-${RUN_STAMP}" \
  --version="2.2" \
  --deps-bucket="gs://${BUCKET}" \
  --subnet="default" \
  --service-account="${RUNNER_SA}" \
  --ttl="15m" \
  --py-files="gs://${BUCKET}/spark_jobs/stripe_events.py" \
  --properties="${SPARK_PROPS}" \
  --labels="project=openclaw-line,domain=finance,stage=land" \
  -- \
  "--project=${PROJECT_ID}" \
  "--bucket=${BUCKET}" \
  "--run-date=${RUN_DATE}" \
  "--inject-fault=${INJECT_FAULT}" \
  "--landed-file=${LANDED_FILE}"

echo "==> 4/5 Submitting Dataproc Serverless batch: bronze_ingest (landed_file=${LANDED_FILE})"
gcloud dataproc batches submit pyspark "gs://${BUCKET}/spark_jobs/02_bronze_ingest.py" \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --batch="openclaw-bronze-${RUN_STAMP}" \
  --version="2.2" \
  --deps-bucket="gs://${BUCKET}" \
  --subnet="default" \
  --service-account="${RUNNER_SA}" \
  --ttl="15m" \
  --py-files="gs://${BUCKET}/spark_jobs/quality.py,gs://${BUCKET}/spark_jobs/stripe_events.py" \
  --properties="${SPARK_PROPS}" \
  --labels="project=openclaw-line,domain=finance,stage=bronze" \
  -- \
  "--project=${PROJECT_ID}" \
  "--bucket=${BUCKET}" \
  "--bronze-dataset=bronze_revenue" \
  "--run-date=${RUN_DATE}" \
  "--landed-file=${LANDED_FILE}" \
  "--temp-bucket=${BUCKET}"

echo "==> 5/5 Executing BigQuery Silver & Gold transforms (${REGION}, maximum_bytes_billed=1GB)"
bq query \
  --project_id="${PROJECT_ID}" \
  --location="${REGION}" \
  --use_legacy_sql=false \
  --maximum_bytes_billed=1000000000 \
  --label datacloud:antigravity \
  --parameter="run_date:DATE:${RUN_DATE}" \
  --parameter="landed_file:STRING:${LANDED_FILE}" \
  < "${MIGRATION_DIR}/sql/02_silver_transactions.sql"

bq query \
  --project_id="${PROJECT_ID}" \
  --location="${REGION}" \
  --use_legacy_sql=false \
  --maximum_bytes_billed=1000000000 \
  --label datacloud:antigravity \
  --parameter="run_date:DATE:${RUN_DATE}" \
  < "${MIGRATION_DIR}/sql/03_gold_daily_revenue.sql"

echo ""
echo "==> Verification row counts for run_date=${RUN_DATE}:"
bq query \
  --project_id="${PROJECT_ID}" \
  --location="${REGION}" \
  --use_legacy_sql=false \
  --maximum_bytes_billed=1000000000 \
  --label datacloud:antigravity \
  "SELECT 'bronze_revenue.stripe_events' AS tbl, COUNT(*) AS row_count FROM \`${PROJECT_ID}.bronze_revenue.stripe_events\` WHERE file_date = '${RUN_DATE}'
   UNION ALL
   SELECT 'silver_revenue.stripe_transactions', COUNT(*) FROM \`${PROJECT_ID}.silver_revenue.stripe_transactions\` WHERE txn_date = DATE '${RUN_DATE}'
   UNION ALL
   SELECT 'gold_revenue.daily_revenue', COUNT(*) FROM \`${PROJECT_ID}.gold_revenue.daily_revenue\` WHERE revenue_date = DATE '${RUN_DATE}'"

bq query \
  --project_id="${PROJECT_ID}" \
  --location="${REGION}" \
  --use_legacy_sql=false \
  --maximum_bytes_billed=1000000000 \
  --label datacloud:antigravity \
  "SELECT revenue_date, currency, gross_amount, refunded_amount, net_amount, charge_count, refund_count FROM \`${PROJECT_ID}.gold_revenue.daily_revenue\` WHERE revenue_date = DATE '${RUN_DATE}'"
