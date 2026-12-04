"""Gold (PySpark): daily net revenue by currency in BigQuery.

Replaces Databricks `04_gold_daily_revenue.py` for All-Spark execution.
Note: In the default Hybrid mode, `gcp_migration/sql/03_gold_daily_revenue.sql` runs
directly in BigQuery GoogleSQL for lower latency and credit usage.
"""

from __future__ import annotations

import argparse
from datetime import date, datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from stripe_events import BANGKOK


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Compute daily gold revenue in BigQuery.")
    parser.add_argument("--project", required=True, help="GCP project ID")
    parser.add_argument("--bucket", required=True, help="GCS lakehouse bucket name (without gs://)")
    parser.add_argument("--silver-dataset", default="silver_revenue")
    parser.add_argument("--gold-dataset", default="gold_revenue")
    parser.add_argument("--run-date", default="", help="Bangkok date YYYY-MM-DD")
    parser.add_argument("--temp-bucket", default="", help="Temporary GCS bucket for spark-bigquery writes")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    run_date = args.run_date.strip() or datetime.now(BANGKOK).date().isoformat()
    date.fromisoformat(run_date)
    temp_bucket = args.temp_bucket.strip() or args.bucket

    silver_table = f"{args.project}.{args.silver_dataset}.stripe_transactions"
    gold_table = f"{args.project}.{args.gold_dataset}.daily_revenue"
    partition_decorator = run_date.replace("-", "")

    spark = SparkSession.builder.appName("openclaw-gold-daily-revenue").getOrCreate()
    try:
        is_refund = F.col("type") == "charge.refunded"
        daily = (
            spark.read.format("bigquery")
            .option("table", silver_table)
            .option("filter", f"txn_date = DATE '{run_date}'")
            .load()
            .groupBy(F.col("txn_date").alias("revenue_date"), "currency")
            .agg(
                F.sum(F.when(~is_refund, F.col("amount")).otherwise(0)).cast(T.LongType()).alias("gross_amount"),
                F.sum(F.when(is_refund, -F.col("amount")).otherwise(0)).cast(T.LongType()).alias("refunded_amount"),
                F.sum("amount").cast(T.LongType()).alias("net_amount"),
                F.count(F.when(~is_refund, 1)).cast(T.LongType()).alias("charge_count"),
                F.count(F.when(is_refund, 1)).cast(T.LongType()).alias("refund_count"),
            )
            .withColumn("computed_at", F.current_timestamp())
        )

        rows = daily.collect()
        if not rows:
            raise RuntimeError(f"No silver transactions for {run_date}; refusing to publish an empty revenue day.")
        negative = [r.currency for r in rows if r.net_amount < 0]
        if negative:
            raise ValueError(f"Net revenue for {run_date} is negative for {', '.join(negative)}; refunds exceed charges.")

        daily.printSchema()
        (
            daily.write.format("bigquery")
            .option("table", gold_table)
            .option("temporaryGcsBucket", temp_bucket)
            .option("intermediateFormat", "parquet")
            .option("partitionField", "revenue_date")
            .option("partitionType", "DAY")
            .option("datePartition", partition_decorator)
            .option("clusteredFields", "currency")
            .mode("overwrite")
            .save()
        )
        for r in rows:
            print(f"{r.revenue_date} {r.currency}: net {r.net_amount / 100:,.2f} ({r.charge_count} charges, {r.refund_count} refunds)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
