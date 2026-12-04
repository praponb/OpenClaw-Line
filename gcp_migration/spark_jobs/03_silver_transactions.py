"""Silver (PySpark): validated, deduplicated Stripe transactions in BigQuery.

Replaces Databricks `03_silver_transactions.py` for All-Spark execution.
Note: In the default Hybrid mode, `gcp_migration/sql/02_silver_transactions.sql` runs
directly in BigQuery GoogleSQL for lower latency and credit usage.

Preserves all value-free PDPA data-quality gates (`quality.py`): failure messages
report field names and counts only, never raw row values.
"""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from quality import EXPECTED_FIELDS, null_field_message, schema_drift_message, unexpected_fields
from stripe_events import BANGKOK


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build validated silver transactions in BigQuery.")
    parser.add_argument("--project", required=True, help="GCP project ID")
    parser.add_argument("--bucket", required=True, help="GCS lakehouse bucket name (without gs://)")
    parser.add_argument("--bronze-dataset", default="bronze_revenue")
    parser.add_argument("--silver-dataset", default="silver_revenue")
    parser.add_argument("--run-date", default="", help="Bangkok date YYYY-MM-DD")
    parser.add_argument("--landed-file", default="", help="Optional landed filename; falls back to manifest/latest")
    parser.add_argument("--temp-bucket", default="", help="Temporary GCS bucket for spark-bigquery writes")
    return parser.parse_args(argv)


def _read_manifest_file(project: str, bucket_name: str, run_date: str) -> str:
    from google.cloud import storage

    blob = storage.Client(project=project).bucket(bucket_name).blob(f"bronze/manifests/latest_{run_date}.json")
    if not blob.exists():
        return ""
    return str(json.loads(blob.download_as_text()).get("landed_file", "")).strip()


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    run_date = args.run_date.strip() or datetime.now(BANGKOK).date().isoformat()
    date.fromisoformat(run_date)
    landed_file = args.landed_file.strip() or _read_manifest_file(args.project, args.bucket, run_date)
    temp_bucket = args.temp_bucket.strip() or args.bucket

    bronze_table = f"{args.project}.{args.bronze_dataset}.stripe_events"
    silver_table = f"{args.project}.{args.silver_dataset}.stripe_transactions"
    partition_decorator = run_date.replace("-", "")

    spark = SparkSession.builder.appName("openclaw-silver-transactions").getOrCreate()
    try:
        bronze = (
            spark.read.format("bigquery")
            .option("table", bronze_table)
            .option("filter", f"file_date = '{run_date}'")
            .load()
        )
        if landed_file:
            day = bronze.where(F.col("_source_file").endswith("/" + landed_file))
        else:
            latest_row = bronze.agg(F.max_by("_source_file", "_ingested_at")).first()
            latest = latest_row[0] if latest_row else None
            day = bronze.where(F.col("_source_file") == latest) if latest else bronze.limit(0)

        day.cache()
        total = day.count()
        if total == 0:
            raise RuntimeError(
                f"No bronze rows for run_date={run_date} from landed file {landed_file or '(latest)'}: "
                "the upstream delivery is empty or was not ingested."
            )

        # Value-free error messages: field names and counts only (PDPA guardrail).
        rescued = day.where(F.col("_rescued_data").isNotNull())
        n_rescued = rescued.count()
        if n_rescued:
            fields = unexpected_fields(r[0] for r in rescued.select("_rescued_data").limit(1000).collect())
            raise ValueError(schema_drift_message(landed_file or "(latest)", n_rescued, total, fields, EXPECTED_FIELDS))

        n_null_amount = day.where(F.col("amount").isNull()).count()
        if n_null_amount:
            raise ValueError(null_field_message(landed_file or "(latest)", "amount", n_null_amount, total))

        known = day.where(F.col("type").isin("charge.succeeded", "charge.refunded"))
        skipped = total - known.count()
        if skipped:
            print(f"Ignoring {skipped} events with other types")

        transactions = known.dropDuplicates(["id"]).select(
            F.col("id").cast(T.StringType()).alias("event_id"),
            F.col("type").cast(T.StringType()).alias("type"),
            F.col("charge_id").cast(T.StringType()).alias("charge_id"),
            F.col("customer").cast(T.StringType()).alias("customer"),
            F.col("currency").cast(T.StringType()).alias("currency"),
            F.when(F.col("type") == "charge.refunded", -F.col("amount")).otherwise(F.col("amount")).cast(T.LongType()).alias("amount"),
            F.timestamp_seconds(F.col("created")).cast(T.TimestampType()).alias("created_at"),
            F.lit(run_date).cast(T.DateType()).alias("txn_date"),
            F.lit(landed_file or "(latest)").cast(T.StringType()).alias("source_file"),
        )

        transactions.printSchema()
        # Atomic single-partition overwrite replacing Delta `replaceWhere`.
        (
            transactions.write.format("bigquery")
            .option("table", silver_table)
            .option("temporaryGcsBucket", temp_bucket)
            .option("intermediateFormat", "parquet")
            .option("partitionField", "txn_date")
            .option("partitionType", "DAY")
            .option("datePartition", partition_decorator)
            .option("clusteredFields", "currency,type")
            .mode("overwrite")
            .save()
        )
        print(f"Silver: {transactions.count()} transactions for {run_date} from {total} events ({skipped} skipped, duplicates removed)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
