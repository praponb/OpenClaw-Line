"""Unit tests for migrated GCP Spark & Python jobs (mocked GCP clients, zero cloud calls)."""

from __future__ import annotations

import ast
import importlib.util
import json
import sys
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

SPARK_JOBS_DIR = Path(__file__).resolve().parents[1] / "spark_jobs"
if str(SPARK_JOBS_DIR) not in sys.path:
    sys.path.insert(0, str(SPARK_JOBS_DIR))

def _load_module(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, SPARK_JOBS_DIR / filename)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


quality_mod = _load_module("gcp_quality", "quality.py")
secrets_mod = _load_module("gcp_secrets", "secrets.py")
stripe_events_mod = _load_module("gcp_stripe_events", "stripe_events.py")
EXPECTED_FIELDS = quality_mod.EXPECTED_FIELDS
null_field_message = quality_mod.null_field_message
schema_drift_message = quality_mod.schema_drift_message
unexpected_fields = quality_mod.unexpected_fields
get_secret = secrets_mod.get_secret
apply_fault = stripe_events_mod.apply_fault
expected_net_revenue = stripe_events_mod.expected_net_revenue
generate_events = stripe_events_mod.generate_events
to_json_lines = stripe_events_mod.to_json_lines

land_mod = _load_module("land_stripe_events", "01_land_stripe_events.py")
housekeeping_mod = _load_module("housekeeping_gcp", "05_housekeeping.py")


def test_zero_databricks_apis_in_migrated_spark_jobs():
    forbidden = ("dbutils", "DATABRICKS_", "cloudFiles", "replaceWhere", "display(", "VACUUM ")
    for py_file in sorted(SPARK_JOBS_DIR.glob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        # Strip module/function/class docstrings so explanatory comments don't trigger false positives.
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                if (
                    node.body
                    and isinstance(node.body[0], ast.Expr)
                    and isinstance(node.body[0].value, ast.Constant)
                    and isinstance(node.body[0].value.value, str)
                ):
                    node.body = node.body[1:]
        code_only = ast.unparse(tree)
        for token in forbidden:
            assert token not in code_only, f"Found forbidden Databricks API {token!r} in {py_file.name}"


def test_land_events_uploads_ndjson_and_manifest():
    uploaded: dict[str, str] = {}

    class FakeBlob:
        def __init__(self, path: str):
            self.path = path

        def upload_from_string(self, data: str, content_type: str = "") -> None:
            uploaded[self.path] = data

    class FakeBucket:
        def blob(self, path: str) -> FakeBlob:
            return FakeBlob(path)

    client = MagicMock()
    client.bucket.return_value = FakeBucket()

    manifest = land_mod.land_events(
        project="moukda-lakehouse",
        bucket_name="moukda-lakehouse-openclaw-data",
        run_date_raw="2026-12-04",
        inject_fault="none",
        landed_file="events-2026-12-04-test.json",
        storage_client=client,
    )

    assert manifest["run_date"] == "2026-12-04"
    assert manifest["landed_file"] == "events-2026-12-04-test.json"
    assert manifest["event_count"] > 200
    assert "bronze/landing/stripe_events/date=2026-12-04/events-2026-12-04-test.json" in uploaded
    assert "bronze/manifests/latest_2026-12-04.json" in uploaded

    lines = [json.loads(line) for line in uploaded["bronze/landing/stripe_events/date=2026-12-04/events-2026-12-04-test.json"].splitlines()]
    assert len(lines) == manifest["event_count"]
    assert expected_net_revenue(lines) > 0


def test_land_events_schema_drift_and_empty_faults():
    events = generate_events(date(2026, 12, 4))
    drifted = apply_fault(events, "schema_drift")
    assert all("amount_cents" in e and "amount" not in e for e in drifted)
    assert apply_fault(events, "empty") == []
    assert to_json_lines([]) == ""


def test_quality_messages_never_leak_values():
    rescued = ['{"amount_cents": 33800, "customer_secret": "sensitive-value", "_file_path": "gs://b/f.json"}']
    fields = unexpected_fields(rescued)
    assert fields == ["amount_cents", "customer_secret"]
    msg = schema_drift_message("events.json", 5, 213, fields, EXPECTED_FIELDS)
    assert "amount_cents" in msg
    assert "33800" not in msg
    assert "sensitive-value" not in msg
    assert "10/213" in null_field_message("events.json", "amount", 10, 213)


def test_housekeeping_deletes_only_expired_date_prefixes():
    old_blob = MagicMock(name="old_blob")
    old_blob.name = "bronze/landing/stripe_events/date=2026-08-01/events.json"
    fresh_blob = MagicMock(name="fresh_blob")
    fresh_blob.name = "bronze/landing/stripe_events/date=2026-12-01/events.json"
    other_blob = MagicMock(name="other_blob")
    other_blob.name = "bronze/landing/stripe_events/README.txt"

    bucket = MagicMock()
    bucket.list_blobs.return_value = [old_blob, fresh_blob, other_blob]
    client = MagicMock()
    client.bucket.return_value = bucket

    removed = housekeeping_mod.cleanup_landing(
        project="moukda-lakehouse",
        bucket_name="moukda-lakehouse-openclaw-data",
        retention_days=90,
        today=date(2026, 12, 4),
        storage_client=client,
    )

    assert removed == ["bronze/landing/stripe_events/date=2026-08-01/events.json"]
    old_blob.delete.assert_called_once()
    fresh_blob.delete.assert_not_called()
    other_blob.delete.assert_not_called()


def test_secret_manager_helper_uses_adc_client():
    fake_client = MagicMock()
    fake_client.access_secret_version.return_value.payload.data = b"super-secret-value"
    val = get_secret("moukda-lakehouse", "stripe-api-key", client=fake_client)
    assert val == "super-secret-value"
    fake_client.access_secret_version.assert_called_once_with(
        request={"name": "projects/moukda-lakehouse/secrets/stripe-api-key/versions/latest"}
    )
