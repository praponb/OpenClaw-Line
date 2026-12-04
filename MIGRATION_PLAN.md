# Databricks → 100% Native GCP Migration Plan

**Prepared:** 2026-12-04  
**Status:** **Approved & Executing Phase 2–3** (Option B, Hybrid PySpark + BigQuery SQL, unified project `moukda-lakehouse`, live provisioning + end-to-end test, merge on green CI)

---

## 1. Executive Summary & Target Architecture

This repository currently runs a 5-stage medallion lakehouse pipeline (`daily_revenue_lakehouse`) on **Databricks on GCP** (`asia-south1`, Mumbai), triggered from a local/home-server Docker **Airflow 3.3.2** stack, with failures triaged by the read-only **OpenClaw** agent (`pipeline-investigator`) running **Gemini 3.8 Flash on Vertex AI (`eu`)** and delivering reports to **LINE**.

Migrating the Databricks workload to **100% first-party serverless GCP** in **`asia-southeast1`** eliminates third-party Databricks DBUs, removes idle compute, moves data closer to Bangkok (eliminating the Mumbai/India cross-border transfer), and preserves the existing value-free incident triage and PDPA guardrails.

### Target Configuration
| Parameter | Value | Notes |
|---|---|---|
| **Lakehouse GCP Project ID** | `moukda-lakehouse` | **Unified project (approved):** both lakehouse (`asia-southeast1`) and Vertex AI (`eu`) share `moukda-lakehouse`. |
| **Primary Data Region** | `asia-southeast1` | Used for GCS, BigQuery, Dataproc Serverless, Cloud Workflows, Cloud Scheduler, and Dataplex. |
| **Vertex AI Location** | `eu` *(unchanged)* | **Do NOT change** `GOOGLE_CLOUD_LOCATION` — Gemini 3.7/3.8 Flash is served on `eu`/`us`/`global` only (`asia-southeast1` returns 404). |
| **GCS Lakehouse Bucket** | `gs://moukda-lakehouse-openclaw-data` | Prefixes: `bronze/landing/stripe_events/`, `bronze/staging/`, `spark_jobs/`, `tmp/spark-bq/`. |
| **BigQuery Datasets** | `bronze_revenue`, `silver_revenue`, `gold_revenue` | All in `asia-southeast1`; partitioned & clustered native BigQuery tables (with optional BigLake Parquet/Iceberg DDL). |
| **Orchestration Mode** | `local-airflow` + declarative Cloud Workflows | Keeps Docker Airflow 3.3.2 + `openclaw_callback.py` for LINE triage, **and** delivers declarative `gcp_migration/workflows/pipeline.yaml` + Cloud Scheduler for 100% GCP-native execution. |
| **Always-On Compute** | **None** | Serverless Dataproc batches (`maxExecutors=4`, 15m TTL), on-demand BigQuery (`--maximum_bytes_billed`), GCS lifecycle rules, Cloud Workflows + Cloud Scheduler. |

### Target Data & Control Flow
```
Local Airflow (Docker, openclaw_callback.py)  ──or──  Cloud Scheduler ──▶ Cloud Workflows (pipeline.yaml)
        │                                                                         │
        ├── 1. land_stripe_events   (Dataproc Serverless PySpark → GCS bronze/landing/)
        ├── 2. bronze_ingest        (Dataproc Serverless PySpark → BQ bronze_revenue.stripe_events)
        ├── 3. silver_transactions  (Dataproc Serverless PySpark OR BQ SQL → BQ silver_revenue.stripe_transactions)
        ├── 4. gold_daily_revenue   (Dataproc Serverless PySpark OR BQ SQL → BQ gold_revenue.daily_revenue)
        └── 5. housekeeping         (GCS Object Lifecycle 90d + optional cleanup batch; BQ auto-manages compaction)
                                                                                  │
        On Failure ──HMAC POST──▶ Ingestion Worker ──▶ OpenClaw (Vertex AI EU) ──▶ LINE
                                                             │
                                                             └── Read-only GCP Job Error + Dataplex/BQ Lineage tool
```

---

## 2. Complete File-by-File Repository Audit

Every `.py`, `.sql`, `.ipynb`, `.json`, `.yml`, `.env`, `.ts`, Dockerfile, and Makefile in the workspace was scanned.

### 2.1 Audited Absent Components (Verified Not Present)
- **MLflow / Feature Store / Model Serving:** None present in the repository (no `mlflow.*` calls or model endpoints).
- **Delta Live Tables (DLT):** None present (`02_bronze_ingest.py` uses Structured Streaming `trigger(availableNow=True)` with Auto Loader `cloudFiles`, which is incremental micro-batch ingestion rather than DLT).
- **Jupyter Notebooks (`.ipynb`) / Raw `.sql` files:** None currently present (Databricks notebooks are stored as `# Databricks notebook source` `.py` files).
- **Terraform (`.tf`):** None present (infrastructure is currently defined via Databricks Asset Bundle YAML and Docker Compose).

### 2.2 Core Databricks Workload (`databricks/`) — Never Overwritten in Phase 2
All migrated assets will be created under `gcp_migration/`, leaving `databricks/` intact.

| Source File | Detected Databricks Dependencies | Target GCP Service | Target Output Path |
|---|---|---|---|
| `databricks/databricks.yml` | Databricks Asset Bundle (`openclaw_lakehouse`), workspace host `8259554454724321.1.gcp.databricks.com`, Unity Catalog `lakehouse`, SP IDs (`airflow_runner_sp`, `investigator_reader_sp`) | GCP IAM Service Accounts, `gcloud` provisioning scripts, Dataplex catalog setup | `gcp_migration/scripts/setup_gcp.sh`, `gcp_migration/governance/iam_roles.yaml` |
| `databricks/resources/daily_revenue.job.yml` | 5-task Serverless Job DAG (`land_stripe_events` → `bronze_ingest` → `silver_transactions` → `gold_daily_revenue` → `housekeeping` with `run_if: ALL_DONE`), `max_concurrent_runs: 1`, `timeout_seconds: 3600`, `max_retries: 0`, params (`catalog`, `run_date`, `inject_fault`, `landing_retention_days`) | Cloud Workflows + Cloud Scheduler **and** Local Airflow DAG (Dataproc Serverless / BigQuery operators) | `gcp_migration/workflows/pipeline.yaml`, `gcp_migration/workflows/scheduler.sh`, `gcp_migration/airflow/gcp_daily_revenue.py` |
| `databricks/resources/volumes.yml` | Unity Catalog managed volumes `lakehouse.bronze.landing` and `lakehouse.bronze.checkpoints` | GCS Bucket `gs://moukda-lakehouse-openclaw-data` with structured prefixes (`bronze/landing/stripe_events/`, `bronze/checkpoints/`, `tmp/spark-bq/`) + 90-day lifecycle policy | `gcp_migration/scripts/setup_gcp.sh`, `gcp_migration/governance/gcs_lifecycle.json` |
| `databricks/src/01_land_stripe_events.py` | `# Databricks notebook source`, `dbutils.widgets.text/get`, POSIX write to `/Volumes/{catalog}/bronze/landing/...`, `dbutils.jobs.taskValues.set` | Dataproc Serverless PySpark batch script (`argparse` CLI args, `google-cloud-storage` write to `gs://moukda-lakehouse-openclaw-data/bronze/landing/stripe_events/date=<run_date>/`, manifest JSON output) + optional BigQuery Studio `.ipynb` | `gcp_migration/spark_jobs/01_land_stripe_events.py` |
| `databricks/src/02_bronze_ingest.py` | `dbutils.widgets`, Auto Loader `spark.readStream.format("cloudFiles")` + `rescuedDataColumn="_rescued_data"`, `_metadata.file_path`, `trigger(availableNow=True)`, Delta `.toTable("{catalog}.bronze.stripe_events")` | Dataproc Serverless PySpark batch script using OSS Spark JSON reader + explicit schema-drift capture into `_rescued_data` (field names only checked by `quality.py`), writing via `spark-bigquery` connector to `moukda-lakehouse.bronze_revenue.stripe_events` | `gcp_migration/spark_jobs/02_bronze_ingest.py`, `gcp_migration/sql/01_ddl_tables.sql` |
| `databricks/src/03_silver_transactions.py` | `dbutils.widgets`, `dbutils.jobs.taskValues.get`, `spark.table("{catalog}.bronze.stripe_events")`, Delta `option("replaceWhere", "txn_date = DATE'...'")`, value-free `quality.py` checks | Dataproc Serverless PySpark batch job writing partitioned `moukda-lakehouse.silver_revenue.stripe_transactions` (atomic single-partition overwrite via BQ partition decorator `$YYYYMMDD`) **and** BigQuery GoogleSQL equivalent | `gcp_migration/spark_jobs/03_silver_transactions.py`, `gcp_migration/sql/02_silver_transactions.sql` |
| `databricks/src/04_gold_daily_revenue.py` | `dbutils.widgets`, `dbutils.jobs.taskValues.get`, `spark.table("{catalog}.silver.stripe_transactions")`, Delta `option("replaceWhere", "revenue_date = DATE'...'")`, empty/negative net revenue gates | Dataproc Serverless PySpark batch job writing partitioned `moukda-lakehouse.gold_revenue.daily_revenue` **and** BigQuery GoogleSQL equivalent (with `ASSERT` / `RAISE USING MESSAGE` gates) | `gcp_migration/spark_jobs/04_gold_daily_revenue.py`, `gcp_migration/sql/03_gold_daily_revenue.sql` |
| `databricks/src/05_housekeeping.py` | `dbutils.widgets`, POSIX `os.listdir`/`shutil.rmtree` on `/Volumes/...`, `spark.sql("VACUUM {catalog}.{table}")` | Native GCS Object Lifecycle rule (90-day auto-delete on `bronze/landing/`, zero compute cost) + Dataproc/Python GCS cleanup script; BigQuery auto-manages compaction & 7-day Time Travel (replaces `VACUUM`) | `gcp_migration/spark_jobs/05_housekeeping.py`, `gcp_migration/governance/gcs_lifecycle.json` |
| `databricks/src/quality.py` | `_RESCUE_META = {"_file_path"}` Auto Loader convention; pure Python value-free error formatters | Reused cleanly under `gcp_migration/spark_jobs/quality.py` (keeps field-names-and-counts-only PDPA guarantee) | `gcp_migration/spark_jobs/quality.py` |
| `databricks/src/stripe_events.py` | Pure Python deterministic synthetic Stripe event generator (zero Databricks APIs) | Reused cleanly under `gcp_migration/spark_jobs/stripe_events.py` | `gcp_migration/spark_jobs/stripe_events.py` |
| `databricks/tests/test_quality.py`, `test_stripe_events.py` | Unit tests for `quality.py` & `stripe_events.py` | Extended with GCP-mocked pytest suite (`storage`, `bigquery`, `dataproc_v1`, `secretmanager`) + SQL validation checks | `gcp_migration/tests/` |

### 2.3 Orchestration, Governance & Lineage Fixtures (`airflow/`, `demo/`, `Makefile`)

| Source File | Detected Databricks Dependencies | Target GCP Service / Migration Strategy | Target Path |
|---|---|---|---|
| `airflow/dags/databricks_daily_revenue.py` | `DatabricksRunNowOperator`, `databricks_default`, `DATABRICKS_JOB_ID` | New Airflow 3 DAG using `DataprocCreateBatchOperator` / `BigQueryInsertJobOperator` (or `CloudWorkflowsCreateExecutionOperator`) with `notify_openclaw` callback, `inject_fault` param, and Bangkok `run_date` | `gcp_migration/airflow/gcp_daily_revenue.py` *(optionally copied to `airflow/dags/` in Phase 2 — see §5.2)* |
| `airflow/plugins/openclaw_callback.py` | `_databricks_run()` checks `Databricks*` operator class and pulls `run_id` / `run_page_url` from XCom | Extend callback helper (`_gcp_job_run()`) to also pull Dataproc Serverless `batch_id` / BigQuery `job_id` / Cloud Workflows `execution_id` from XCom (backward-compatible with existing Databricks callback) | `gcp_migration/airflow/openclaw_callback_gcp.py` *(or direct patch to `airflow/plugins/openclaw_callback.py` — see §5.2)* |
| `demo/airflow.Dockerfile` | Installs `apache-airflow-providers-databricks` | Add `apache-airflow-providers-google` (pinned to Airflow 3.3.2 constraints) | `gcp_migration/airflow/airflow.gcp.Dockerfile` *(or update `demo/airflow.Dockerfile` — see §5.2)* |
| `demo/docker-compose.yml`, `airflow/production/docker-compose.yml`, `demo/.env.example` | `DATABRICKS_HOST`, `DATABRICKS_JOB_ID`, `DATABRICKS_RUNNER_CLIENT_ID/SECRET`, `DATABRICKS_READER_CLIENT_ID/SECRET`, `AIRFLOW_CONN_DATABRICKS_DEFAULT`, `DASHBOARD_TRIGGER_DAG=databricks_daily_revenue` | Replace with `GCP_LAKEHOUSE_PROJECT`, `GCP_LAKEHOUSE_REGION`, `GCP_LAKEHOUSE_BUCKET`, `AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT`, `GCP_LAKEHOUSE_READER_CREDENTIALS`, `DASHBOARD_TRIGGER_DAG=gcp_daily_revenue` | `gcp_migration/airflow/.env.gcp.example` *(and optional Compose updates — see §5.2)* |
| `demo/dbt/manifest.json`, `demo/dbt/lineage_map.json` | Demo dbt manifest (`warehouse.staging.*`, `warehouse.analytics.*`) & task-to-model map | Provide aligned BigQuery lineage map & Dataplex Data Quality / Catalog metadata mapping `bronze_revenue.stripe_events` → `silver_revenue.stripe_transactions` → `gold_revenue.daily_revenue` | `gcp_migration/governance/dataplex_dq_scan.yaml`, `gcp_migration/governance/lineage_map_gcp.json` |
| `Makefile` | `lakehouse-validate`, `lakehouse-deploy`, `lakehouse-run` (`databricks bundle ...`) | Equivalent GCP CLI scripts (`setup_gcp.sh`, `deploy_and_run.sh`, `teardown_gcp.sh`) | `gcp_migration/scripts/` |

### 2.4 OpenClaw Read-Only Investigator & Ingestion Worker (`packages/`, `openclaw/`)

| Source File | Detected Databricks Dependencies | Target GCP Equivalent (Read-Only) |
|---|---|---|
| `packages/shared/src/databricksClient.ts` | OAuth M2M read-only REST client for Databricks Jobs & Unity Catalog APIs | Minimal read-only GCP REST client using Service Account JWT / ADC (`https://dataproc.googleapis.com/v1`, `https://bigquery.googleapis.com/bigquery/v2`, `https://dataplex.googleapis.com/v1`, `https://logging.googleapis.com/v2`) |
| `packages/plugin/src/tools/databricksRun.ts` | `get_databricks_run_error` tool: fetches failed task error/trace, maps cell line → repo line, appends UC lineage | Read-only GCP equivalent (`get_gcp_job_error` or GCP adapter inside `packages/plugin`): fetches failed Dataproc Serverless batch `stateMessage` + Cloud Logging driver traceback (or BigQuery `status.errorResult`) + Dataplex/BigQuery lineage; sanitizes all untrusted text |
| `packages/plugin/src/tools/ucLineage.ts` | Unity Catalog `BROWSE`-only lineage (`/api/2.1/unity-catalog/*`, `/api/2.0/lineage-tracking/table-lineage`) | Dataplex Data Lineage API (`datalineage.googleapis.com/v1:searchLinks`) + BigQuery `INFORMATION_SCHEMA` / static lineage fallback (metadata-only, zero table data read) |
| `packages/ingestion-worker/src/pipelineStatus.ts`, `pipelineTrigger.ts`, `buildMessage.ts`, `config.ts`, `costs.ts`, `types.ts`, `public/dashboard.html` | Dashboard pipeline card (`GET /api/pipeline`), compute minutes (`monthCompute`), `databricks_run_id` prompt hint, `DASHBOARD_TRIGGER_DAG` | Adapt to list Dataproc Serverless batches (`projects/{p}/locations/{r}/batches`) & BigQuery job stats, forward `gcp_batch_id` / `gcp_bq_job_id` in `buildMessage.ts`, and trigger `gcp_daily_revenue` |
| `openclaw/openclaw.json5`, `openclaw/workspace-investigator/AGENTS.md` | Tool allowlist (`get_databricks_run_error`) and Databricks investigation instructions | Keep strict read-only guardrails (`codeMode: false`, `toolSearch: false`, no `profile`, exact `contracts.tools` allowlist checked by `deployConfig.test.ts`), update `AGENTS.md` instructions for Dataproc Serverless / BigQuery / Dataplex |
| `packages/shared/src/sanitize.ts` | Masks Databricks PATs (`dapi…`) and OAuth secrets | Retain existing rules and ensure GCP private keys / OAuth bearer tokens (`ya29.…`) are masked (already covered by private-key + bearer + high-entropy rules) |

---

## 3. SQL & PySpark Incompatibilities & Design Resolutions

| Databricks Feature | Breaking Difference on GCP | Native GCP Resolution |
|---|---|---|
| **Auto Loader** (`spark.readStream.format("cloudFiles")` + `rescuedDataColumn="_rescued_data"`) | Proprietary Databricks connector; does not exist in OSS Apache Spark on Dataproc Serverless. | `02_bronze_ingest.py` reads the landed JSON-lines file(s) from GCS as raw text / permissive JSON, compares each record's keys against `EXPECTED_FIELDS` in pure PySpark, and populates `_rescued_data` with any unexpected fields/values (so `03_silver_transactions.py` + `quality.py` continue to detect `schema_drift` like `amount_cents` without leaking data values). Tracks processed GCS object paths in `bronze_revenue.stripe_events._source_file` for idempotent incremental loads without streaming checkpoints. |
| **Delta `replaceWhere`** (`.option("replaceWhere", "txn_date = DATE'...'")`) | Delta Lake-specific option; unsupported by the BigQuery Spark connector. | Use **BigQuery native partitioned tables** (`PARTITION BY txn_date` / `PARTITION BY revenue_date`, `CLUSTER BY currency`) and perform atomic single-partition overwrites via BigQuery partition decorators (`moukda-lakehouse.silver_revenue.stripe_transactions$YYYYMMDD` with `WRITE_TRUNCATE`) in PySpark, and `DELETE ... WHERE txn_date = @run_date; INSERT INTO ...` inside a `BEGIN TRANSACTION ... COMMIT TRANSACTION` block in BigQuery GoogleSQL. |
| **Delta `VACUUM`** (`05_housekeeping.py`) | BigQuery does not have `VACUUM`; storage compaction and 7-day Time Travel are managed automatically by BigQuery at no extra compute cost. | Remove `VACUUM` calls. Replace POSIX `/Volumes/...` deletion (`shutil.rmtree`) with a native **GCS Object Lifecycle policy** (90-day `Delete` rule on prefix `bronze/landing/`) plus a lightweight Python/Dataproc cleanup script for on-demand verification. |
| **Unity Catalog 3-level names** (`lakehouse.bronze.stripe_events`) | BigQuery uses `project.dataset.table` (`moukda-lakehouse.bronze_revenue.stripe_events`). | Map `lakehouse.bronze.stripe_events` → `moukda-lakehouse.bronze_revenue.stripe_events`, `lakehouse.silver.stripe_transactions` → `moukda-lakehouse.silver_revenue.stripe_transactions`, `lakehouse.gold.daily_revenue` → `moukda-lakehouse.gold_revenue.daily_revenue`. |
| **`dbutils.widgets` & `dbutils.jobs.taskValues`** | Databricks-only runtime APIs. | Replace `dbutils.widgets` with standard `argparse` CLI flags (`--project`, `--bucket`, `--run-date`, `--landed-file`, `--inject-fault`). Pass `run_date` and `landed_file` explicitly between steps via Cloud Workflows variables (or Airflow XCom) plus a deterministic GCS run manifest (`gs://<bucket>/bronze/manifests/<run_date>.json`). |
| **`dbutils.secrets`** | None currently used in `databricks/src/*`, but helper pattern needed if future tasks read secrets. | Provide a clean helper using `google-cloud-secret-manager` (`SecretManagerServiceClient`) with ADC / Service Account impersonation (zero hardcoded keys). |
| **`_metadata.file_path` vs `input_file_name()`** | `_metadata.file_path` requires Spark 3.5+ file source metadata; `input_file_name()` works universally. | Target Dataproc Serverless Runtime **2.2** (Spark 3.5) and use `F.input_file_name()` (or explicit `--landed-file` URI) for portability. |
| **BigQuery Reserved Column Prefixes (`_file_date`)** | BigQuery forbids user columns starting with `_FILE_`, `_TABLE_`, `_PARTITION`, `_ROW_TIMESTAMP`. | Renamed `_file_date` → `file_date` in `bronze_revenue.stripe_events` (`_source_file`, `_ingested_at`, `_rescued_data` are allowed). |
| **BigLake Cross-Engine Access (Optional)** | Native BigQuery tables work cleanly with both BigQuery SQL and `spark-bigquery` (via BigQuery Storage Read/Write API). If GCS-resident open tables are preferred, BigLake Iceberg requires a BigLake connection + Iceberg catalog. | Default to **BigQuery Native partitioned+clustered tables** for lowest operational overhead and zero extra storage/catalog costs, and include a ready-to-use `gcp_migration/sql/04_biglake_iceberg_optional.sql` DDL for BigLake Managed Tables for Apache Iceberg on GCS. |

---

## 4. Cost, Credit & Security Guardrails

1. **Zero Always-On Compute:**
   - **Dataproc Serverless** batches spin up on demand and terminate immediately upon completion (billed per DCU-second, zero idle cost).
   - **BigQuery** on-demand pricing (1 TiB free query tier/month + 10 GiB free storage/month; our synthetic dataset is < 1 MB/day → effectively $0).
   - **GCS** Standard storage in `asia-southeast1` with 90-day lifecycle auto-delete on `bronze/landing/`.
   - **Cloud Workflows + Cloud Scheduler:** First 5,000 internal workflow steps/month and 3 scheduler jobs/month are free tier.
2. **Hard Compute & Query Caps:**
   - Dataproc Serverless properties on every batch:
     - `spark.dynamicAllocation.enabled=true`
     - `spark.dynamicAllocation.minExecutors=2`
     - `spark.dynamicAllocation.maxExecutors=4`
     - `spark.executor.cores=4`
     - `spark.executor.memory=4g`
     - `--ttl=15m` (hard batch timeout so a stuck job cannot drain credits)
     - `--version=2.2`
   - BigQuery CLI & SQL safeguards:
     - `--maximum_bytes_billed=1000000000` (1 GB hard cap per query)
     - Every table partitioned by date (`DATE(_ingested_at)` / `txn_date` / `revenue_date`) and clustered (`file_date`, `currency`, `type`).
3. **Least-Privilege IAM (2 Separate Service Accounts):**
   - **Runner SA** (`sa-lakehouse-runner@moukda-lakehouse.iam.gserviceaccount.com`): `roles/dataproc.worker`, `roles/dataproc.editor` (batch submit), `roles/bigquery.jobUser`, `roles/bigquery.dataEditor` (scoped to the 3 datasets), `roles/storage.objectUser` (scoped to `gs://moukda-lakehouse-openclaw-data`), `roles/workflows.invoker`, `roles/secretmanager.secretAccessor` (only on specific secrets if added).
   - **Investigator Reader SA** (`sa-openclaw-gcp-reader@moukda-lakehouse.iam.gserviceaccount.com`): strictly read-only — `roles/dataproc.viewer`, `roles/logging.viewer` (or scoped log view for Dataproc batch stderr), `roles/bigquery.metadataViewer`, `roles/dataplex.viewer`, `roles/datalineage.viewer`. **No `bigquery.dataViewer` and no `storage.objectViewer`** so the AI agent can never read raw row data.
4. **Full Teardown:** `gcp_migration/scripts/teardown_gcp.sh` cleanly deletes Cloud Scheduler jobs, Cloud Workflows, Dataplex scans/assets, BigQuery datasets, GCS bucket, and IAM service accounts.

---

## 5. Manual Prerequisites & Decisions Needed Before Phase 2

### 5.1 GCP Prerequisites (Manual / `setup_gcp.sh`)
1. **Billing & Project:** Confirm GCP project `moukda-lakehouse` exists and has an active billing account / promotional credits attached.
2. **Vertex AI Project Isolation:** Confirm keeping Vertex AI on `gen-lang-client-0143309127` (`GOOGLE_CLOUD_LOCATION=eu`) while running the lakehouse in `moukda-lakehouse` (`GCP_LAKEHOUSE_PROJECT=moukda-lakehouse`, `GCP_LAKEHOUSE_REGION=asia-southeast1`) so the live OpenClaw gateway's Vertex AI auth is untouched.
3. **Required GCP APIs** (enabled by `setup_gcp.sh`):
   - `dataproc.googleapis.com`
   - `bigquery.googleapis.com`
   - `bigquerystorage.googleapis.com` *(required by `spark-bigquery` Storage Read/Write API)*
   - `storage.googleapis.com`
   - `workflows.googleapis.com`
   - `cloudscheduler.googleapis.com`
   - `dataplex.googleapis.com`
   - `datalineage.googleapis.com` *(Dataplex Data Lineage for blast radius)*
   - `secretmanager.googleapis.com`
   - `logging.googleapis.com`
4. **Dataproc Serverless Networking:** The `default` VPC subnet in `asia-southeast1` must have **Private Google Access (`--enable-private-ip-google-access`)** enabled (Dataproc Serverless requires PGA to reach GCS/BigQuery APIs; `setup_gcp.sh` will configure this).

### 5.2 Scope Confirmation for Phase 2 (`local-airflow` + `packages/plugin`)
Please confirm which scope you prefer for Phase 2:
- **Option A (Recommended — Clean `gcp_migration/` First):** Generate all Phase 2 & Phase 3 deliverables strictly inside `gcp_migration/` (including `gcp_migration/spark_jobs/`, `sql/`, `workflows/`, `governance/`, `scripts/`, `tests/`, `airflow/`, and `README.md`), leaving existing live files (`databricks/`, `airflow/`, `packages/`, `openclaw/`) untouched until you test on `moukda-lakehouse`. We can then wire the live `airflow/` + `packages/plugin` + `ingestion-worker` integration in a dedicated follow-up PR.
- **Option B (End-to-End Including Live OpenClaw/Airflow Wiring):** Generate everything in `gcp_migration/` **plus** wire `local-airflow` (`airflow/dags/gcp_daily_revenue.py`, `airflow/plugins/openclaw_callback.py`, `demo/airflow.Dockerfile`) and add the read-only GCP job error + Dataplex lineage tool to `packages/shared`, `packages/plugin`, `packages/ingestion-worker`, `openclaw/openclaw.json5`, and `AGENTS.md` right away (still keeping `databricks/` untouched).

---

**Paused at Phase 1.** Please review `MIGRATION_PLAN.md`, confirm **Option A or Option B** (and any adjustments to project/dataset names), and let me know when you approve proceeding to **Phase 2**.
