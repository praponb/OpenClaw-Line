"""Land synthetic Stripe payment events to Cloud Storage (GCS).

Replaces Databricks `01_land_stripe_events.py`:
- `dbutils.widgets` -> `argparse` CLI flags
- `/Volumes/<catalog>/bronze/landing/...` -> `gs://<bucket>/bronze/landing/stripe_events/date=<run_date>/<filename>`
- `dbutils.jobs.taskValues` -> deterministic GCS manifest `gs://<bucket>/bronze/manifests/latest_<run_date>.json`
- Relies strictly on ADC / Dataproc Serverless runtime Service Account (no hardcoded credentials).
"""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime
from typing import Any

from stripe_events import BANGKOK, apply_fault, generate_events, to_json_lines


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Land synthetic Stripe JSON-lines events to GCS.")
    parser.add_argument("--project", required=True, help="GCP project ID (e.g. moukda-lakehouse)")
    parser.add_argument("--bucket", required=True, help="GCS lakehouse bucket name (without gs://)")
    parser.add_argument("--run-date", default="", help="Bangkok date YYYY-MM-DD (default: today in UTC+7)")
    parser.add_argument(
        "--inject-fault",
        default="none",
        choices=["none", "schema_drift", "null_amounts", "empty"],
        help="Simulate upstream breakage for incident triage tests",
    )
    parser.add_argument("--landed-file", default="", help="Optional explicit filename (default: timestamped)")
    return parser.parse_args(argv)


def land_events(
    project: str,
    bucket_name: str,
    run_date_raw: str = "",
    inject_fault: str = "none",
    landed_file: str = "",
    storage_client: Any | None = None,
) -> dict[str, Any]:
    run_date_str = run_date_raw.strip()
    run_date = date.fromisoformat(run_date_str) if run_date_str else datetime.now(BANGKOK).date()
    fault = inject_fault.strip() or "none"

    events = apply_fault(generate_events(run_date), fault)
    filename = landed_file.strip() or f"events-{run_date.isoformat()}-{datetime.now(BANGKOK):%Y%m%dT%H%M%S}.json"
    blob_path = f"bronze/landing/stripe_events/date={run_date.isoformat()}/{filename}"
    gcs_uri = f"gs://{bucket_name}/{blob_path}"

    if storage_client is None:
        from google.cloud import storage

        storage_client = storage.Client(project=project)

    bucket = storage_client.bucket(bucket_name)
    bucket.blob(blob_path).upload_from_string(to_json_lines(events), content_type="application/x-ndjson")

    manifest = {
        "run_date": run_date.isoformat(),
        "landed_file": filename,
        "gcs_uri": gcs_uri,
        "event_count": len(events),
        "inject_fault": fault,
        "landed_at": datetime.now(BANGKOK).isoformat(),
    }
    manifest_path = f"bronze/manifests/latest_{run_date.isoformat()}.json"
    bucket.blob(manifest_path).upload_from_string(
        json.dumps(manifest, indent=2) + "\n",
        content_type="application/json",
    )
    print(f"Landed {len(events)} events (fault={fault}) at {gcs_uri}")
    print(f"Manifest written to gs://{bucket_name}/{manifest_path}")
    return manifest


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    land_events(
        project=args.project,
        bucket_name=args.bucket,
        run_date_raw=args.run_date,
        inject_fault=args.inject_fault,
        landed_file=args.landed_file,
    )


if __name__ == "__main__":
    main()
