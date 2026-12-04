-- BigQuery GoogleSQL: Silver validated, deduplicated Stripe transactions
-- Replaces Databricks `03_silver_transactions.py` (Delta `replaceWhere`) with an
-- atomic BigQuery transaction + value-free PDPA data-quality gates.
--
-- Required query parameters:
--   @run_date    (DATE)   Bangkok date to process, e.g. DATE '2026-12-04'
--   @landed_file (STRING) Specific landed filename, or '' to select the latest delivery for @run_date

DECLARE target_source_file STRING;
DECLARE landed_label STRING;
DECLARE total_rows INT64 DEFAULT 0;
DECLARE n_rescued INT64 DEFAULT 0;
DECLARE n_null_amount INT64 DEFAULT 0;
DECLARE unexpected_field_list STRING;

IF TRIM(IFNULL(@landed_file, '')) != '' THEN
  SET target_source_file = (
    SELECT _source_file
    FROM `moukda-lakehouse.bronze_revenue.stripe_events`
    WHERE file_date = CAST(@run_date AS STRING)
      AND ENDS_WITH(_source_file, CONCAT('/', TRIM(@landed_file)))
    ORDER BY _ingested_at DESC
    LIMIT 1
  );
  SET landed_label = TRIM(@landed_file);
ELSE
  SET target_source_file = (
    SELECT _source_file
    FROM `moukda-lakehouse.bronze_revenue.stripe_events`
    WHERE file_date = CAST(@run_date AS STRING)
    ORDER BY _ingested_at DESC
    LIMIT 1
  );
  SET landed_label = IFNULL(
    REGEXP_EXTRACT(target_source_file, r'[^/]+$'),
    '(latest)'
  );
END IF;

SET (total_rows, n_rescued, n_null_amount) = (
  SELECT AS STRUCT
    COUNT(*),
    COUNTIF(_rescued_data IS NOT NULL),
    COUNTIF(amount IS NULL)
  FROM `moukda-lakehouse.bronze_revenue.stripe_events`
  WHERE file_date = CAST(@run_date AS STRING)
    AND _source_file = target_source_file
);

IF target_source_file IS NULL OR total_rows = 0 THEN
  RAISE USING MESSAGE = FORMAT(
    'No bronze rows for run_date=%s from landed file %s: the upstream delivery is empty or was not ingested.',
    CAST(@run_date AS STRING),
    landed_label
  );
END IF;

-- PDPA guardrail: report field names and counts only, never raw row values.
IF n_rescued > 0 THEN
  SET unexpected_field_list = (
    SELECT STRING_AGG(DISTINCT k, ', ' ORDER BY k)
    FROM (
      SELECT k
      FROM `moukda-lakehouse.bronze_revenue.stripe_events`,
           UNNEST(JSON_KEYS(SAFE.PARSE_JSON(_rescued_data), max_depth => 1)) AS k
      WHERE file_date = CAST(@run_date AS STRING)
        AND _source_file = target_source_file
        AND _rescued_data IS NOT NULL
        AND k != '_file_path'
      LIMIT 1000
    )
  );
  RAISE USING MESSAGE = FORMAT(
    'Schema drift in %s: %d/%d events have fields outside the expected schema (id, type, created, charge_id, amount, currency, customer). Unexpected fields: %s.',
    landed_label,
    n_rescued,
    total_rows,
    IFNULL(unexpected_field_list, '(none recognised)')
  );
END IF;

IF n_null_amount > 0 THEN
  RAISE USING MESSAGE = FORMAT(
    '%d/%d events in %s have a null amount; refusing to publish partial revenue.',
    n_null_amount,
    total_rows,
    landed_label
  );
END IF;

-- Atomic single-partition overwrite (BigQuery GoogleSQL equivalent of Delta replaceWhere).
BEGIN TRANSACTION;

DELETE FROM `moukda-lakehouse.silver_revenue.stripe_transactions`
WHERE txn_date = @run_date;

INSERT INTO `moukda-lakehouse.silver_revenue.stripe_transactions` (
  event_id,
  type,
  charge_id,
  customer,
  currency,
  amount,
  created_at,
  txn_date,
  source_file
)
SELECT
  id AS event_id,
  type,
  charge_id,
  customer,
  currency,
  CASE WHEN type = 'charge.refunded' THEN -amount ELSE amount END AS amount,
  TIMESTAMP_SECONDS(created) AS created_at,
  @run_date AS txn_date,
  landed_label AS source_file
FROM (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY id ORDER BY _ingested_at ASC) AS _rn
  FROM `moukda-lakehouse.bronze_revenue.stripe_events`
  WHERE file_date = CAST(@run_date AS STRING)
    AND _source_file = target_source_file
    AND type IN ('charge.succeeded', 'charge.refunded')
)
WHERE _rn = 1;

COMMIT TRANSACTION;
