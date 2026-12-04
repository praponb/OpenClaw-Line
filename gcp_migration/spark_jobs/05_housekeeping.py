"""Housekeeping (retention) for GCS landing files.

Replaces Databricks `05_housekeeping.py`:
- Deletes GCS blobs under `bronze/landing/stripe_events/date=YYYY-MM-DD/` older than
  `--landing-retention-days` (default 90), complementing the zero-cost native GCS
  Object Lifecycle policy (`gcp_migration/governance/gcs_lifecycle.json`).
- Does NOT run Delta `VACUUM`: BigQuery natively manages storage compaction and 7-day
  Time Travel automatically with zero extra compute cost.
"""

from __future__ import annotations

import argparse
import re
from datetime import date, timedelta
from typing import Any

DATE_FOLDER_RE = re.compile(r"^bronze/landing/stripe_events/date=(\d{4}-\d{2}-\d{2})/")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Prune expired GCS Stripe landing files.")
    parser.add_argument("--project", required=True, help="GCP project ID")
    parser.add_argument("--bucket", required=True, help="GCS lakehouse bucket name (without gs://)")
    parser.add_argument("--landing-retention-days", type=int, default=90, help="Retention window in days")
    parser.add_argument("--dry-run", action="store_true", help="List expired objects without deleting them")
    return parser.parse_args(argv)


def cleanup_landing(
    project: str,
    bucket_name: str,
    retention_days: int = 90,
    dry_run: bool = False,
    today: date | None = None,
    storage_client: Any | None = None,
) -> list[str]:
    cutoff = (today or date.today()) - timedelta(days=retention_days)
    if storage_client is None:
        from google.cloud import storage

        storage_client = storage.Client(project=project)

    bucket = storage_client.bucket(bucket_name)
    removed: list[str] = []
    for blob in bucket.list_blobs(prefix="bronze/landing/stripe_events/"):
        match = DATE_FOLDER_RE.match(blob.name)
        if match and date.fromisoformat(match.group(1)) < cutoff:
            if not dry_run:
                blob.delete()
            removed.append(blob.name)

    action = "would remove" if dry_run else "removed"
    print(f"Landing housekeeping: {action} {len(removed)} blob(s) older than {cutoff} ({retention_days} days)")
    print("BigQuery tables (bronze_revenue, silver_revenue, gold_revenue): compaction & 7-day Time Travel managed natively (no VACUUM needed).")
    return removed


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    cleanup_landing(
        project=args.project,
        bucket_name=args.bucket,
        retention_days=args.landing_retention_days,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()
