-- Task 2 / Step 4: register the price audit output and split it into
-- clean and rejected tables. Raw data is never modified.
--
-- Run on the EMR primary node (Hive on Tez):
--   hive --hivevar root=/user/hadoop/quant-kings --hivevar run=v1 \
--        -f sql/task2/01_price_tables.hql
--
-- Inputs : ${root}/audit/prices/${run}/            (Hadoop Streaming output)
--          ${root}/config/price_event_review/       (team-reviewed jump list)
-- Outputs: qk.price_audit, qk.price_event_review (external)
--          qk.price_clean, qk.price_rejected (managed, Parquet)

CREATE DATABASE IF NOT EXISTS qk;
USE qk;

-- 1. Every raw row, classified by the Streaming reducer.
DROP TABLE IF EXISTS price_audit;
CREATE EXTERNAL TABLE price_audit (
  ticker         STRING,
  trade_date     STRING,
  open           DOUBLE,
  high           DOUBLE,
  low            DOUBLE,
  close          DOUBLE,
  volume         DOUBLE,
  status         STRING,
  reason_codes   STRING,
  flags          STRING,
  prev_close     DOUBLE,
  overnight_gap  DOUBLE,
  next_gap       DOUBLE
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION '${hivevar:root}/audit/prices/${hivevar:run}';

-- 2. Team decisions on flagged jumps. OpenCSVSerde reads every column as STRING.
DROP TABLE IF EXISTS price_event_review;
CREATE EXTERNAL TABLE price_event_review (
  ticker               STRING,
  trade_date           STRING,
  prev_close           STRING,
  open                 STRING,
  overnight_gap        STRING,
  next_gap             STRING,
  auto_flags           STRING,
  suggested_category   STRING,
  suggested_reason     STRING,
  confirmed_category   STRING,
  official_source_url  STRING,
  reviewed_by          STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
STORED AS TEXTFILE
LOCATION '${hivevar:root}/config/price_event_review'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- 3. Clean bars: accepted by the audit, minus bars the team confirmed as BAD_BAR.
--    Corporate actions stay in the table with event_category set, so the
--    PySpark feature step can exclude any weekly window that touches them.
DROP TABLE IF EXISTS price_clean;
CREATE TABLE price_clean STORED AS PARQUET AS
SELECT a.ticker,
       CAST(a.trade_date AS DATE)       AS trade_date,
       a.open, a.high, a.low, a.close,
       CAST(a.volume AS BIGINT)         AS volume,
       a.flags,
       a.overnight_gap,
       NULLIF(r.confirmed_category, '') AS event_category
FROM price_audit a
LEFT JOIN price_event_review r
  ON a.ticker = r.ticker AND a.trade_date = r.trade_date
WHERE a.status = 'ACCEPTED'
  AND COALESCE(r.confirmed_category, '') <> 'BAD_BAR';

-- 4. Rejected bars, each with a reason code. Out-of-scope rows (outside
--    2013-02-08 .. 2017-12-29) are counted in the reconciliation, not rejected.
DROP TABLE IF EXISTS price_rejected;
CREATE TABLE price_rejected STORED AS PARQUET AS
SELECT a.ticker, a.trade_date, a.open, a.high, a.low, a.close, a.volume,
       CASE WHEN a.status = 'REJECTED' THEN a.reason_codes
            ELSE 'REVIEWED_BAD_BAR' END AS reason_codes
FROM price_audit a
LEFT JOIN price_event_review r
  ON a.ticker = r.ticker AND a.trade_date = r.trade_date
WHERE a.status = 'REJECTED'
   OR (a.status = 'ACCEPTED' AND r.confirmed_category = 'BAD_BAR');

-- 5. Row reconciliation (save this output as evidence).
--    Expected: raw = clean + rejected + out_of_scope.
SELECT 'raw_rows'      AS check_name, COUNT(*) AS n_rows FROM price_audit
UNION ALL
SELECT 'out_of_scope', COUNT(*) FROM price_audit WHERE status = 'OUT_OF_SCOPE'
UNION ALL
SELECT 'clean',        COUNT(*) FROM price_clean
UNION ALL
SELECT 'rejected',     COUNT(*) FROM price_rejected
UNION ALL
SELECT 'clean_tickers', COUNT(DISTINCT ticker) FROM price_clean;

-- Rejection reasons, for the Task 2 cleaning table in the report.
SELECT reason_codes, COUNT(*) AS n_rows
FROM price_rejected
GROUP BY reason_codes
ORDER BY n_rows DESC;
