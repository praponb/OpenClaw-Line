"""Bronze: incremental ingestion of landed Stripe JSON-lines files into BigQuery.

Replaces Databricks `02_bronze_ingest.py` (Auto Loader `cloudFiles`):
- Reads raw NDJSON lines from `gs://<bucket>/bronze/landing/stripe_events/date=<run_date>/`.
- Captures any unexpected top-level JSON fields (e.g. `amount_cents` during `schema_drift`)
  into `_rescued_data` using native Spark SQL expressions — preserving the exact value-free
  schema-drift detection downstream without Databricks proprietary Auto Loader.
- Skips already-ingested `_source_file` URIs for idempotent reruns.
- Writes via the built-in Dataproc Serverless `spark-bigquery` connector to
  `<project>.<bronze_dataset>.stripe_events`.
"""

from __future__ import annotations

import argparse
import json
from datetime import date, datetime
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from quality import EXPECTED_FIELDS
from stripe_events import BANGKOK

EVENT_SCHEMA = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("created", T.LongType()),
    T.StructField("charge_id", T.StringType()),
    T.StructField("amount", T.LongType()),
    T.StructField("currency", T.StringType()),
    T.StructField("customer", T.StringType()),
])


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest landed GCS Stripe events into BigQuery bronze.")
    parser.add_argument("--project", required=True, help="GCP project ID (e.g. moukda-lakehouse)")
    parser.add_argument("--bucket", required=True, help="GCS lakehouse bucket name (without gs://)")
    parser.add_argument("--bronze-dataset", default="bronze_revenue", help="BigQuery bronze dataset")
    parser.add_argument("--run-date", default="", help="Bangkok date YYYY-MM-DD (default: today in UTC+7)")
    parser.add_argument(
        "--landed-file",
        default="",
        help="Optional landed filename; if empty, reads gs://<bucket>/bronze/manifests/latest_<run_date>.json",
    )
    parser.add_argument(
        "--temp-bucket",
        default="",
        help="Temporary GCS bucket for spark-bigquery indirect writes (default: --bucket)",
    )
    return parser.parse_args(argv)


def resolve_landed_file(project: str, bucket_name: str, run_date: str, landed_file: str, storage_client: Any | None = None) -> str:
    if landed_file.strip():
        return landed_file.strip()
    if storage_client is None:
        from google.cloud import storage

        storage_client = storage.Client(project=project)
    blob = storage_client.bucket(bucket_name).blob(f"bronze/manifests/latest_{run_date}.json")
    if not blob.exists():
        return ""
    data = json.loads(blob.download_as_text())
    return str(data.get("landed_file", "")).strip()


def build_bronze_dataframe(raw_df, run_date: str):
    """Parse raw NDJSON text lines into bronze schema with `_rescued_data` for unexpected fields."""
    expected_sql = ", ".join(f"'{field}'" for field in EXPECTED_FIELDS)
    non_empty = raw_df.where(F.length(F.trim(F.col("value"))) > 0)
    with_parsed = (
        non_empty
        .withColumn("_parsed", F.from_json(F.col("value"), EVENT_SCHEMA))
        .withColumn("_raw_map", F.from_json(F.col("value"), T.MapType(T.StringType(), T.StringType())))
        .withColumn(
            "_extra_map",
            F.expr(f"map_filter(_raw_map, (k, v) -> NOT array_contains(array({expected_sql}), k))"),
        )
        .withColumn(
            "_rescued_data",
            F.when(F.col("_raw_map").isNull(), F.col("value"))
            .when(F.size(F.col("_extra_map")) > 0, F.to_json(F.col("_extra_map")))
            .otherwise(F.lit(None).cast(T.StringType())),
        )
        .withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("file_date", F.coalesce(F.nullif(F.regexp_extract("_source_file", r"date=(\d{4}-\d{2}-\d{2})", 1), F.lit("")), F.lit(run_date)))
    )
    return with_parsed.select(
        F.col("_parsed.id").cast(T.StringType()).alias("id"),
        F.col("_parsed.type").cast(T.StringType()).alias("type"),
        F.col("_parsed.created").cast(T.LongType()).alias("created"),
        F.col("_parsed.charge_id").cast(T.StringType()).alias("charge_id"),
        F.col("_parsed.amount").cast(T.LongType()).alias("amount"),
        F.col("_parsed.currency").cast(T.StringType()).alias("currency"),
        F.col("_parsed.customer").cast(T.StringType()).alias("customer"),
        F.col("_rescued_data").cast(T.StringType()).alias("_rescued_data"),
        F.col("_source_file").cast(T.StringType()).alias("_source_file"),
        F.col("_ingested_at").cast(T.TimestampType()).alias("_ingested_at"),
        F.col("file_date").cast(T.StringType()).alias("file_date"),
    )


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    run_date_str = args.run_date.strip() or datetime.now(BANGKOK).date().isoformat()
    # Validate ISO date format early
    date.fromisoformat(run_date_str)

    landed_file = resolve_landed_file(args.project, args.bucket, run_date_str, args.landed_file)
    temp_bucket = args.temp_bucket.strip() or args.bucket
    target_table = f"{args.project}.{args.bronze_dataset}.stripe_events"

    if landed_file:
        source_uri = f"gs://{args.bucket}/bronze/landing/stripe_events/date={run_date_str}/{landed_file}"
    else:
        source_uri = f"gs://{args.bucket}/bronze/landing/stripe_events/date={run_date_str}/*.json"

    spark = SparkSession.builder.appName("openclaw-bronze-ingest").getOrCreate()
    try:
        raw_df = spark.read.text(source_uri)
        bronze_df = build_bronze_dataframe(raw_df, run_date_str)

        # Idempotency: exclude files already ingested into bronze_revenue.stripe_events.
        try:
            existing_files = (
                spark.read.format("bigquery")
                .option("table", target_table)
                .option("filter", f"file_date = '{run_date_str}'")
                .load()
                .select("_source_file")
                .distinct()
            )
            bronze_df = bronze_df.join(existing_files, on="_source_file", how="left_anti")
        except Exception as exc:  # noqa: BLE001 - table may not exist on very first run
            print(f"Skipping existing-file anti-join (table may be new/empty): {exc}")

        row_count = bronze_df.count()
        if row_count == 0:
            print(f"Bronze ingest: 0 new rows found at {source_uri}")
            return

        bronze_df.printSchema()
        (
            bronze_df.write.format("bigquery")
            .option("table", target_table)
            .option("temporaryGcsBucket", temp_bucket)
            .option("intermediateFormat", "parquet")
            .option("partitionField", "_ingested_at")
            .option("partitionType", "DAY")
            .option("clusteredFields", "file_date,_source_file")
            .mode("append")
            .save()
        )
        print(f"Bronze ingest finished: appended {row_count} rows from {source_uri} into {target_table}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
