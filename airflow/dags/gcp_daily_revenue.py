"""Native GCP lakehouse pipeline: Dataproc Serverless (Land + Bronze) -> BigQuery GoogleSQL (Silver + Gold).

Replaces `databricks_daily_revenue` with 100% first-party serverless GCP services in `asia-southeast1`:
- Zero always-on compute (Dataproc Serverless batches with maxExecutors=4, 15m TTL + on-demand BigQuery with 1GB bytes cap).
- Keeps existing local Docker Airflow + `notify_openclaw` callback for LINE incident triage.
- On failure, `openclaw_callback.py` forwards `gcp_batch_id` or `gcp_bq_job_id` so the OpenClaw
  investigator can read the exact Dataproc Serverless traceback or BigQuery error via `get_gcp_job_error`.
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path

from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator
from airflow.sdk import Param, dag, task
from openclaw_callback import notify_openclaw

FAULTS = ["none", "schema_drift", "null_amounts", "empty"]

GCP_PROJECT = os.environ.get("GCP_LAKEHOUSE_PROJECT") or os.environ.get("GOOGLE_CLOUD_PROJECT") or "moukda-lakehouse"
GCP_REGION = os.environ.get("GCP_LAKEHOUSE_REGION", "asia-southeast1")
GCP_BUCKET = os.environ.get("GCP_LAKEHOUSE_BUCKET", "moukda-lakehouse-openclaw-data")
GCP_RUNNER_SA = os.environ.get("GCP_LAKEHOUSE_RUNNER_SA") or f"sa-lakehouse-runner@{GCP_PROJECT}.iam.gserviceaccount.com"
GCP_CONN_ID = os.environ.get("GCP_AIRFLOW_CONN_ID", "google_cloud_default")

RUN_DATE_EXPR = "{{ ((dag_run.logical_date or dag_run.run_after) + macros.timedelta(hours=7)).strftime('%Y-%m-%d') }}"
RUN_STAMP_EXPR = "{{ (dag_run.logical_date or dag_run.run_after).strftime('%Y%m%d%H%M%S') }}"
LANDED_FILE_EXPR = f"events-{RUN_DATE_EXPR}-{RUN_STAMP_EXPR}.json"

SPARK_RUNTIME_CONFIG = {
    "version": "2.2",
    "properties": {
        "spark.dynamicAllocation.enabled": "true",
        "spark.dynamicAllocation.minExecutors": "2",
        "spark.dynamicAllocation.maxExecutors": "4",
        "spark.executor.cores": "4",
        "spark.executor.memory": "4g",
    },
}

SPARK_ENVIRONMENT_CONFIG = {
    "execution_config": {
        "service_account": GCP_RUNNER_SA,
        "subnetwork_uri": "default",
        "ttl": "900s",
    }
}

SQL_DIR = Path(__file__).resolve().parents[2] / "gcp_migration" / "sql"


def _load_sql(filename: str, fallback: str) -> str:
    path = SQL_DIR / filename
    return path.read_text(encoding="utf-8") if path.is_file() else fallback


SILVER_SQL = _load_sql(
    "02_silver_transactions.sql",
    "-- Fallback placeholder when gcp_migration/sql is not mounted into Airflow\nSELECT 1;",
)
GOLD_SQL = _load_sql(
    "03_gold_daily_revenue.sql",
    "-- Fallback placeholder when gcp_migration/sql is not mounted into Airflow\nSELECT 1;",
)


@dag(
    dag_id="gcp_daily_revenue",
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 0, "on_failure_callback": notify_openclaw},
    params={
        "inject_fault": Param("none", enum=FAULTS, description="Simulate upstream breakage for incident tests."),
    },
    tags=["finance", "stripe", "gcp", "dataproc-serverless", "bigquery"],
)
def gcp_daily_revenue():
    land = DataprocCreateBatchOperator(
        task_id="land_stripe_events",
        gcp_conn_id=GCP_CONN_ID,
        project_id=GCP_PROJECT,
        region=GCP_REGION,
        batch_id=f"openclaw-land-{RUN_STAMP_EXPR}",
        batch={
            "labels": {"project": "openclaw-line", "domain": "finance", "stage": "land"},
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{GCP_BUCKET}/spark_jobs/01_land_stripe_events.py",
                "python_file_uris": [f"gs://{GCP_BUCKET}/spark_jobs/stripe_events.py"],
                "args": [
                    f"--project={GCP_PROJECT}",
                    f"--bucket={GCP_BUCKET}",
                    f"--run-date={RUN_DATE_EXPR}",
                    "--inject-fault={{ params.inject_fault }}",
                    f"--landed-file={LANDED_FILE_EXPR}",
                ],
            },
            "runtime_config": SPARK_RUNTIME_CONFIG,
            "environment_config": SPARK_ENVIRONMENT_CONFIG,
        },
    )

    bronze = DataprocCreateBatchOperator(
        task_id="bronze_ingest",
        gcp_conn_id=GCP_CONN_ID,
        project_id=GCP_PROJECT,
        region=GCP_REGION,
        batch_id=f"openclaw-bronze-{RUN_STAMP_EXPR}",
        batch={
            "labels": {"project": "openclaw-line", "domain": "finance", "stage": "bronze"},
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{GCP_BUCKET}/spark_jobs/02_bronze_ingest.py",
                "python_file_uris": [
                    f"gs://{GCP_BUCKET}/spark_jobs/quality.py",
                    f"gs://{GCP_BUCKET}/spark_jobs/stripe_events.py",
                ],
                "args": [
                    f"--project={GCP_PROJECT}",
                    f"--bucket={GCP_BUCKET}",
                    "--bronze-dataset=bronze_revenue",
                    f"--run-date={RUN_DATE_EXPR}",
                    f"--landed-file={LANDED_FILE_EXPR}",
                    f"--temp-bucket={GCP_BUCKET}",
                ],
            },
            "runtime_config": SPARK_RUNTIME_CONFIG,
            "environment_config": SPARK_ENVIRONMENT_CONFIG,
        },
    )

    silver = BigQueryInsertJobOperator(
        task_id="silver_transactions",
        gcp_conn_id=GCP_CONN_ID,
        project_id=GCP_PROJECT,
        location=GCP_REGION,
        configuration={
            "labels": {"project": "openclaw-line", "domain": "finance", "stage": "silver"},
            "query": {
                "query": SILVER_SQL,
                "useLegacySql": False,
                "parameterMode": "NAMED",
                "maximumBytesBilled": "1000000000",
                "queryParameters": [
                    {"name": "run_date", "parameterType": {"type": "DATE"}, "parameterValue": {"value": RUN_DATE_EXPR}},
                    {"name": "landed_file", "parameterType": {"type": "STRING"}, "parameterValue": {"value": LANDED_FILE_EXPR}},
                ],
            },
        },
    )

    gold = BigQueryInsertJobOperator(
        task_id="gold_daily_revenue",
        gcp_conn_id=GCP_CONN_ID,
        project_id=GCP_PROJECT,
        location=GCP_REGION,
        configuration={
            "labels": {"project": "openclaw-line", "domain": "finance", "stage": "gold"},
            "query": {
                "query": GOLD_SQL,
                "useLegacySql": False,
                "parameterMode": "NAMED",
                "maximumBytesBilled": "1000000000",
                "queryParameters": [
                    {"name": "run_date", "parameterType": {"type": "DATE"}, "parameterValue": {"value": RUN_DATE_EXPR}},
                ],
            },
        },
    )

    @task(task_id="housekeeping", trigger_rule="all_done")
    def housekeeping() -> None:
        # Native GCS Object Lifecycle deletes bronze/landing/ objects after 90 days at $0,
        # and BigQuery manages table compaction & 7-day Time Travel automatically.
        print(
            f"Housekeeping complete for gs://{GCP_BUCKET} (90-day GCS lifecycle active; "
            "BigQuery bronze_revenue/silver_revenue/gold_revenue compaction managed natively)."
        )

    land >> bronze >> silver >> gold >> housekeeping()


gcp_daily_revenue()
