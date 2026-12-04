# OpenClaw-Line — 100% Native GCP Lakehouse Migration Guide

This directory contains the native Google Cloud Platform (GCP) migration of the Databricks `daily_revenue_lakehouse` workload using **zero third-party services** and **zero always-on compute**.

## Target Architecture
- **GCP Project:** `moukda-lakehouse` (unified project for both Lakehouse in `asia-southeast1` and Vertex AI in `eu`)
- **Primary Data Region:** `asia-southeast1` (Singapore — closer to Bangkok, eliminating the Mumbai cross-border transfer)
- **Vertex AI Region:** `eu` *(keep `GOOGLE_CLOUD_LOCATION=eu` — Gemini 3.7/3.8 Flash is served on `eu`/`us`/`global` only)*
- **Storage:** GCS bucket `gs://moukda-lakehouse-openclaw-data` (90-day lifecycle on `bronze/landing/`, 7-day lifecycle on `tmp/spark-bq/`)
- **Warehouse:** BigQuery native partitioned & clustered tables in `asia-southeast1`:
  - `moukda-lakehouse.bronze_revenue.stripe_events` (`PARTITION BY DATE(_ingested_at)`, `CLUSTER BY file_date, _source_file`)
  - `moukda-lakehouse.silver_revenue.stripe_transactions` (`PARTITION BY txn_date`, `CLUSTER BY currency, type`)
  - `moukda-lakehouse.gold_revenue.daily_revenue` (`PARTITION BY revenue_date`, `CLUSTER BY currency`)
- **Hybrid Execution Default:**
  - **Land & Bronze:** Managed Service for Apache Spark (**Dataproc Serverless** runtime `2.2`, capped at `maxExecutors=4`, `ttl=15m`)
  - **Silver & Gold:** **BigQuery GoogleSQL** scripts with value-free PDPA `RAISE USING MESSAGE` data-quality gates, atomic transactions, and `--maximum_bytes_billed=1000000000` (1 GB cap)
  - Full PySpark Silver/Gold scripts (`03_silver_transactions.py`, `04_gold_daily_revenue.py`) and optional BigLake Iceberg DDL (`sql/04_biglake_iceberg_optional.sql`) are also included.
- **Orchestration:**
  - **Local Docker Airflow (`airflow/dags/gcp_daily_revenue.py`)** + `openclaw_callback.py` + read-only OpenClaw tool `get_gcp_job_error` (Dataproc Serverless + BigQuery + Dataplex Data Lineage)
  - **Cloud Workflows + Cloud Scheduler** (`workflows/pipeline.yaml`, `workflows/scheduler.sh`) for fully serverless GCP-native runs.

---

## 1. Enable Required GCP APIs

```bash
export PROJECT_ID=moukda-lakehouse
export REGION=asia-southeast1
export BUCKET=moukda-lakehouse-openclaw-data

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
```

## 2. Provision Service Accounts, GCS Bucket, BigQuery Datasets, and Cloud Workflow

Run the idempotent provisioning script:

```bash
bash gcp_migration/scripts/setup_gcp.sh
```

What `setup_gcp.sh` creates:
1. Enables Private Google Access on the `default` subnet in `asia-southeast1` (required by Dataproc Serverless).
2. Creates `gs://moukda-lakehouse-openclaw-data` (uniform bucket-level access, public access prevention) and applies [governance/gcs_lifecycle.json](governance/gcs_lifecycle.json).
3. Creates `bronze_revenue`, `silver_revenue`, `gold_revenue` datasets and partitioned/clustered tables via [sql/01_ddl_tables.sql](sql/01_ddl_tables.sql).
4. Creates three least-privilege Service Accounts ([governance/iam_roles.yaml](governance/iam_roles.yaml)):
   - `sa-lakehouse-runner@moukda-lakehouse.iam.gserviceaccount.com` (Dataproc batch submit/worker, BQ job/dataEditor on the 3 datasets, GCS objectUser on the lakehouse bucket, Workflows invoker)
   - `sa-openclaw-gcp-reader@moukda-lakehouse.iam.gserviceaccount.com` (strictly read-only metadata + Cloud Logging error traces for `get_gcp_job_error`; **zero** `bigquery.dataViewer` or `storage.objectViewer` access)
   - `openclaw-vertex@moukda-lakehouse.iam.gserviceaccount.com` (`roles/aiplatform.user` for Vertex AI EU)
5. Uploads `spark_jobs/*.py` and `sql/*.sql` to `gs://moukda-lakehouse-openclaw-data/` and deploys Cloud Workflow `daily-revenue-lakehouse`.

### Optional: Create Paused Cloud Scheduler Job & Dataplex Data Quality Scan

```bash
# Paused by default (Asia/Bangkok 06:00 daily)
bash gcp_migration/workflows/scheduler.sh

# Dataplex Auto Data Quality scan on silver_revenue.stripe_transactions
gcloud dataplex datascans create data-quality silver-transactions-dq \
  --project="${PROJECT_ID}" \
  --location="${REGION}" \
  --data-source-resource="//bigquery.googleapis.com/projects/${PROJECT_ID}/datasets/silver_revenue/tables/stripe_transactions" \
  --data-quality-spec-file=gcp_migration/governance/dataplex_dq_scan.yaml
```

---

## 3. Dry-Run Validation (Zero Compute Cost)

### 3.1 Local Unit Tests & Syntax Check
```bash
python3 -m py_compile gcp_migration/spark_jobs/*.py gcp_migration/tests/*.py airflow/dags/gcp_daily_revenue.py
python3 -m pytest -q gcp_migration/tests airflow/tests databricks/tests
make build typecheck test validate-plugin
```

### 3.2 BigQuery SQL Dry-Run (`--dry_run` + 1 GB cap)
```bash
DRY_RUN_ONLY=1 bash gcp_migration/scripts/deploy_and_run.sh
```

Or individually:
```bash
bq query --project_id=moukda-lakehouse --location=asia-southeast1 \
  --use_legacy_sql=false --dry_run --maximum_bytes_billed=1000000000 \
  --parameter='run_date:DATE:2026-12-04' --parameter='landed_file:STRING:events.json' \
  < gcp_migration/sql/02_silver_transactions.sql

bq query --project_id=moukda-lakehouse --location=asia-southeast1 \
  --use_legacy_sql=false --dry_run --maximum_bytes_billed=1000000000 \
  --parameter='run_date:DATE:2026-12-04' \
  < gcp_migration/sql/03_gold_daily_revenue.sql
```

---

## 4. End-to-End Test Execution & Billing Verification

### Option 1: Direct Hybrid CLI Run (`deploy_and_run.sh`)
```bash
bash gcp_migration/scripts/deploy_and_run.sh
```
Test incident-triage fault injection (`schema_drift`, `null_amounts`, or `empty`):
```bash
INJECT_FAULT=schema_drift bash gcp_migration/scripts/deploy_and_run.sh
```

### Option 2: Trigger Cloud Workflow
```bash
gcloud workflows run daily-revenue-lakehouse \
  --project=moukda-lakehouse \
  --location=asia-southeast1 \
  --data='{"inject_fault":"none"}'
```

### Verify Row Counts & Estimated Billing Impact
```bash
bq query --project_id=moukda-lakehouse --location=asia-southeast1 \
  --use_legacy_sql=false --maximum_bytes_billed=1000000000 \
  "SELECT revenue_date, currency, gross_amount, refunded_amount, net_amount, charge_count, refund_count
   FROM \`moukda-lakehouse.gold_revenue.daily_revenue\`
   ORDER BY revenue_date DESC LIMIT 10"
```

### Estimated Cost / Credit Impact per Run
| Component | Usage per Synthetic Run (~213 events) | Estimated Cost (USD) |
|---|---|---|
| Dataproc Serverless (`land` + `bronze`, `maxExecutors=4`) | ~2–4 min total wall time (~2 batches × 4–8 DCUs) | ~$0.03–$0.08 |
| BigQuery SQL (`silver` + `gold`, on-demand) | ~10–20 MB scanned (minimum 10 MB/query, covered by 1 TiB/mo free tier) | $0.00 (free tier) |
| GCS Storage (`asia-southeast1`, 90-day lifecycle) | < 1 MB/day | ~$0.00 |
| Cloud Workflows + Scheduler | ~10 steps/run (5,000 steps/mo free tier) | $0.00 (free tier) |
| **Idle Cost (between runs)** | **Zero persistent clusters or VMs** | **$0.00 / month** |

---

## 5. Connecting Local Airflow & OpenClaw Gateway on the Home Server

1. Generate least-privilege JSON keys (store on the server only with `chmod 600`, never commit):
   ```bash
   # OpenClaw Vertex AI key (unified project moukda-lakehouse, location stays eu)
   gcloud iam service-accounts keys create openclaw-vertex.json \
     --iam-account=openclaw-vertex@moukda-lakehouse.iam.gserviceaccount.com

   # OpenClaw read-only GCP metadata/logs reader key (for get_gcp_job_error)
   gcloud iam service-accounts keys create openclaw-gcp-reader.json \
     --iam-account=sa-openclaw-gcp-reader@moukda-lakehouse.iam.gserviceaccount.com

   # Airflow runner key (for gcp_daily_revenue DAG)
   gcloud iam service-accounts keys create sa-lakehouse-runner.json \
     --iam-account=sa-lakehouse-runner@moukda-lakehouse.iam.gserviceaccount.com
   ```
2. Update the server's `demo/.env`:
   - `GOOGLE_CLOUD_PROJECT=moukda-lakehouse`
   - `GOOGLE_CLOUD_LOCATION=eu` *(do NOT change to `asia-southeast1`)*
   - `GCP_LAKEHOUSE_PROJECT=moukda-lakehouse`
   - `GCP_LAKEHOUSE_REGION=asia-southeast1`
   - `GCP_LAKEHOUSE_BUCKET=moukda-lakehouse-openclaw-data`
   - `GCP_LAKEHOUSE_CREDENTIALS=/run/vertex/openclaw-gcp-reader.json`
3. Rebuild Airflow, worker, and gateway containers (`make demo-prepare-docker && docker compose ... up -d --build`).

---

## 6. Clean Teardown

When testing is finished and you want to remove all lakehouse GCP resources:

```bash
bash gcp_migration/scripts/teardown_gcp.sh
# Non-interactive:
bash gcp_migration/scripts/teardown_gcp.sh --yes
```
