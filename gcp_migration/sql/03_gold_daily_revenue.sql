-- BigQuery GoogleSQL: Gold daily net revenue by currency
-- Replaces Databricks `04_gold_daily_revenue.py` with native BigQuery aggregation,
-- empty/negative revenue gates, and an atomic single-partition transaction.
--
-- Required query parameters:
--   @run_date (DATE) Bangkok date to process, e.g. DATE '2026-12-04'

DECLARE n_rows INT64 DEFAULT 0;
DECLARE negative_currencies STRING;

CREATE TEMP TABLE _gold_daily_stage AS
SELECT
  txn_date AS revenue_date,
  currency,
  SUM(CASE WHEN type != 'charge.refunded' THEN amount ELSE 0 END) AS gross_amount,
  SUM(CASE WHEN type = 'charge.refunded' THEN -amount ELSE 0 END) AS refunded_amount,
  SUM(amount) AS net_amount,
  COUNTIF(type != 'charge.refunded') AS charge_count,
  COUNTIF(type = 'charge.refunded') AS refund_count,
  CURRENT_TIMESTAMP() AS computed_at
FROM `moukda-lakehouse.silver_revenue.stripe_transactions`
WHERE txn_date = @run_date
GROUP BY txn_date, currency;

SET (n_rows, negative_currencies) = (
  SELECT AS STRUCT
    COUNT(*),
    STRING_AGG(IF(net_amount < 0, currency, NULL), ', ' ORDER BY currency)
  FROM _gold_daily_stage
);

IF n_rows = 0 THEN
  RAISE USING MESSAGE = FORMAT(
    'No silver transactions for %s; refusing to publish an empty revenue day.',
    CAST(@run_date AS STRING)
  );
END IF;

IF negative_currencies IS NOT NULL THEN
  RAISE USING MESSAGE = FORMAT(
    'Net revenue for %s is negative for %s; refunds exceed charges.',
    CAST(@run_date AS STRING),
    negative_currencies
  );
END IF;

BEGIN TRANSACTION;

DELETE FROM `moukda-lakehouse.gold_revenue.daily_revenue`
WHERE revenue_date = @run_date;

INSERT INTO `moukda-lakehouse.gold_revenue.daily_revenue` (
  revenue_date,
  currency,
  gross_amount,
  refunded_amount,
  net_amount,
  charge_count,
  refund_count,
  computed_at
)
SELECT
  revenue_date,
  currency,
  gross_amount,
  refunded_amount,
  net_amount,
  charge_count,
  refund_count,
  computed_at
FROM _gold_daily_stage;

COMMIT TRANSACTION;
