"""Static validation tests for BigQuery GoogleSQL, Cloud Workflows YAML, and governance configs."""

from __future__ import annotations

import json
import re
from pathlib import Path

MIGRATION_DIR = Path(__file__).resolve().parents[1]
SQL_DIR = MIGRATION_DIR / "sql"
WORKFLOW_FILE = MIGRATION_DIR / "workflows" / "pipeline.yaml"
LIFECYCLE_FILE = MIGRATION_DIR / "governance" / "gcs_lifecycle.json"


def _sql_code(path: Path) -> str:
    return "\n".join(line for line in path.read_text(encoding="utf-8").splitlines() if not line.strip().startswith("--"))


def test_ddl_creates_partitioned_and_clustered_bigquery_tables():
    ddl = _sql_code(SQL_DIR / "01_ddl_tables.sql")
    for dataset in ("bronze_revenue", "silver_revenue", "gold_revenue"):
        assert f"`moukda-lakehouse.{dataset}`" in ddl
    assert "location = 'asia-southeast1'" in ddl
    assert ddl.count("PARTITION BY") >= 3
    assert ddl.count("CLUSTER BY") >= 3
    assert not re.search(r"(?<![a-z0-9-])lakehouse\.", ddl)
    assert "VACUUM" not in ddl


def test_silver_and_gold_sql_enforce_quality_gates_and_transactions():
    silver = _sql_code(SQL_DIR / "02_silver_transactions.sql")
    gold = _sql_code(SQL_DIR / "03_gold_daily_revenue.sql")

    for sql in (silver, gold):
        assert "BEGIN TRANSACTION;" in sql
        assert "COMMIT TRANSACTION;" in sql
        assert "RAISE USING MESSAGE" in sql
        assert "replaceWhere" not in sql
        assert not re.search(r"(?<![a-z0-9-])lakehouse\.", sql)

    # Silver must inspect only JSON_KEYS on _rescued_data (never emit raw values)
    assert "JSON_KEYS(" in silver
    assert "Schema drift" in silver
    assert "null amount" in silver
    # Gold must guard against negative net revenue
    assert "negative" in gold.lower()


def test_cloud_workflow_enforces_credit_guardrails():
    wf = WORKFLOW_FILE.read_text(encoding="utf-8")
    assert 'spark.dynamicAllocation.maxExecutors: "4"' in wf
    assert 'ttl: "900s"' in wf
    assert 'maximumBytesBilled: "1000000000"' in wf
    assert 'region: "asia-southeast1"' in wf
    assert "https://dataproc.googleapis.com/v1/projects/" in wf
    assert "googleapis.bigquery.v2.jobs.insert" in wf
    assert "dbutils" not in wf


def test_gcs_lifecycle_deletes_old_landing_and_temp_files():
    cfg = json.loads(LIFECYCLE_FILE.read_text(encoding="utf-8"))
    rules = cfg["lifecycle"]["rule"]
    prefixes = {tuple(r["condition"]["matchesPrefix"]): r["condition"]["age"] for r in rules}
    assert prefixes[("bronze/landing/stripe_events/",)] == 90
    assert prefixes[("tmp/spark-bq/", "dataproc-staging/")] == 7


def test_scripts_have_bytes_billed_and_teardown():
    deploy = (MIGRATION_DIR / "scripts" / "deploy_and_run.sh").read_text(encoding="utf-8")
    teardown = (MIGRATION_DIR / "scripts" / "teardown_gcp.sh").read_text(encoding="utf-8")
    assert "--maximum_bytes_billed=1000000000" in deploy
    assert "spark.dynamicAllocation.maxExecutors=4" in deploy
    assert "--ttl=\"15m\"" in deploy
    assert "bq rm -r -f -d" in teardown
    assert "gcloud storage rm -r" in teardown
    assert re.search(r"gcloud iam service-accounts delete", teardown)
