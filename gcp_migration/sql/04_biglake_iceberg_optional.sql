-- Optional: BigLake Managed Tables for Apache Iceberg on Cloud Storage (GCS)
-- Use this DDL if you want open-format Apache Iceberg Parquet tables in GCS shared
-- directly between BigQuery SQL and Dataproc Serverless Spark without data duplication.
--
-- Prerequisites:
--   1. Create a Cloud Resource connection in asia-southeast1:
--        bq mk --connection --location=asia-southeast1 --project_id=moukda-lakehouse \
--          --connection_type=CLOUD_RESOURCE biglake_conn
--   2. Grant the connection's service account `roles/storage.objectAdmin` on
--      `gs://moukda-lakehouse-openclaw-data`.

CREATE TABLE IF NOT EXISTS `moukda-lakehouse.silver_revenue.stripe_transactions_iceberg` (
  event_id STRING,
  type STRING,
  charge_id STRING,
  customer STRING,
  currency STRING,
  amount INT64,
  created_at TIMESTAMP,
  txn_date DATE,
  source_file STRING
)
CLUSTER BY txn_date, currency
WITH CONNECTION `moukda-lakehouse.asia-southeast1.biglake_conn`
OPTIONS (
  file_format = 'PARQUET',
  table_format = 'ICEBERG',
  storage_uri = 'gs://moukda-lakehouse-openclaw-data/iceberg/silver_revenue/stripe_transactions'
);

CREATE TABLE IF NOT EXISTS `moukda-lakehouse.gold_revenue.daily_revenue_iceberg` (
  revenue_date DATE,
  currency STRING,
  gross_amount INT64,
  refunded_amount INT64,
  net_amount INT64,
  charge_count INT64,
  refund_count INT64,
  computed_at TIMESTAMP
)
CLUSTER BY revenue_date, currency
WITH CONNECTION `moukda-lakehouse.asia-southeast1.biglake_conn`
OPTIONS (
  file_format = 'PARQUET',
  table_format = 'ICEBERG',
  storage_uri = 'gs://moukda-lakehouse-openclaw-data/iceberg/gold_revenue/daily_revenue'
);
