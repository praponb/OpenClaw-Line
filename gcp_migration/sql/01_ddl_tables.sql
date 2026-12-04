-- BigQuery Lakehouse DDL for OpenClaw-Line (100% Native GCP, asia-southeast1)
-- Replaces Unity Catalog `lakehouse.{bronze,silver,gold}.*` Delta tables with
-- partitioned and clustered native BigQuery tables (zero idle compute, auto-compaction).

CREATE SCHEMA IF NOT EXISTS `moukda-lakehouse.bronze_revenue`
OPTIONS (
  location = 'asia-southeast1',
  description = 'Raw landed Stripe payment events ingested via Dataproc Serverless.'
);

CREATE SCHEMA IF NOT EXISTS `moukda-lakehouse.silver_revenue`
OPTIONS (
  location = 'asia-southeast1',
  description = 'Validated, deduplicated Stripe transactions (signed amounts).'
);

CREATE SCHEMA IF NOT EXISTS `moukda-lakehouse.gold_revenue`
OPTIONS (
  location = 'asia-southeast1',
  description = 'Curated daily net revenue aggregates per currency.'
);

CREATE TABLE IF NOT EXISTS `moukda-lakehouse.bronze_revenue.stripe_events` (
  id STRING,
  type STRING,
  created INT64,
  charge_id STRING,
  amount INT64,
  currency STRING,
  customer STRING,
  _rescued_data STRING,
  _source_file STRING,
  _ingested_at TIMESTAMP,
  file_date STRING
)
PARTITION BY DATE(_ingested_at)
CLUSTER BY file_date, _source_file
OPTIONS (
  description = 'Append-only Stripe webhook events; unexpected JSON fields captured in _rescued_data.'
);

CREATE TABLE IF NOT EXISTS `moukda-lakehouse.silver_revenue.stripe_transactions` (
  event_id STRING NOT NULL,
  type STRING NOT NULL,
  charge_id STRING,
  customer STRING,
  currency STRING NOT NULL,
  amount INT64 NOT NULL,
  created_at TIMESTAMP NOT NULL,
  txn_date DATE NOT NULL,
  source_file STRING
)
PARTITION BY txn_date
CLUSTER BY currency, type
OPTIONS (
  description = 'Deduplicated Stripe charges and negative-signed refunds, partitioned by Bangkok txn_date.'
);

CREATE TABLE IF NOT EXISTS `moukda-lakehouse.gold_revenue.daily_revenue` (
  revenue_date DATE NOT NULL,
  currency STRING NOT NULL,
  gross_amount INT64 NOT NULL,
  refunded_amount INT64 NOT NULL,
  net_amount INT64 NOT NULL,
  charge_count INT64 NOT NULL,
  refund_count INT64 NOT NULL,
  computed_at TIMESTAMP NOT NULL
)
PARTITION BY revenue_date
CLUSTER BY currency
OPTIONS (
  description = 'Daily gross, refunded, and net revenue by currency (minor units), partitioned by revenue_date.'
);
