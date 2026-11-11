-- Task 4: business analytics over the frozen downside watchlist, as actual Hive on Tez.
-- Run after the downside stages of the combined pipeline:
--   hive --hivevar database=<run database> --hivevar downside=<run root>/downside \
--        --hivevar out=<run root>/task4 -f sql/05_task4_downside.sql
--
-- Inputs, all written earlier in the same run, are used read-only:
--   <downside>/frames/<year>   cutoff-time features and matured labels (2016 validation, 2017 test)
--   <downside>/scores/<year>   S0_risk_only probabilities and top-10% alerts, chosen over every
--                              cutoff-eligible stock before outcome availability was checked
--   <downside>/baselines/history_frequency/<year>
--                              the Task 3 comparison baseline (each stock's own 60-session event
--                              frequency) with its top-10% alerts, chosen the same way on the same rows
--   event_features             the run's GDELT daily context (Task 2 Hive table)
-- No model is fitted or rescored here. Every group cut point comes from 2016 features only, so the
-- 2017 groups are fixed before any 2017 outcome is read. All results are descriptive.
-- Rerunnable on the same database: derived tables are dropped and rebuilt; inputs stay external.
--
-- Questions (from the brief's examples):
--   Q1  Where and when is the watchlist most and least reliable, against the Task 3 baseline?
--       (quarter, volatility tercile, week; confusion counts at the 10% alert budget; and whether the
--       model's probabilities are calibrated: realised event rate by predicted-probability decile)
--   Q2  Do stocks with unusual trading volume carry more downside risk, beyond what volatility explains?
--   Q3  Is downside risk, or the watchlist's precision, different under negative or busy news periods?
SET hive.execution.engine=tez;
SET hive.strict.checks.cartesian.product=false;
SET hive.mapred.mode=nonstrict;
CREATE DATABASE IF NOT EXISTS ${hivevar:database};
USE ${hivevar:database};

CREATE EXTERNAL TABLE IF NOT EXISTS t4_frames (
 name STRING, anchor_date DATE, sigma_20 DOUBLE, log_relative_volume_20 DOUBLE,
 label_complete BOOLEAN, label_end_date DATE, downside_label DOUBLE
) PARTITIONED BY (score_year INT) STORED AS PARQUET LOCATION '${hivevar:downside}/frames';
ALTER TABLE t4_frames ADD IF NOT EXISTS PARTITION (score_year=2016) LOCATION '${hivevar:downside}/frames/2016';
ALTER TABLE t4_frames ADD IF NOT EXISTS PARTITION (score_year=2017) LOCATION '${hivevar:downside}/frames/2017';

CREATE EXTERNAL TABLE IF NOT EXISTS t4_scores (
 name STRING, anchor_date DATE, risk_score DOUBLE, alert BOOLEAN
) PARTITIONED BY (score_year INT) STORED AS PARQUET LOCATION '${hivevar:downside}/scores';
ALTER TABLE t4_scores ADD IF NOT EXISTS PARTITION (score_year=2016) LOCATION '${hivevar:downside}/scores/2016';
ALTER TABLE t4_scores ADD IF NOT EXISTS PARTITION (score_year=2017) LOCATION '${hivevar:downside}/scores/2017';

CREATE EXTERNAL TABLE IF NOT EXISTS t4_baseline (
 name STRING, anchor_date DATE, risk_score DOUBLE, alert BOOLEAN
) PARTITIONED BY (score_year INT) STORED AS PARQUET LOCATION '${hivevar:downside}/baselines/history_frequency';
ALTER TABLE t4_baseline ADD IF NOT EXISTS PARTITION (score_year=2016) LOCATION '${hivevar:downside}/baselines/history_frequency/2016';
ALTER TABLE t4_baseline ADD IF NOT EXISTS PARTITION (score_year=2017) LOCATION '${hivevar:downside}/baselines/history_frequency/2017';

-- Derived tables are rebuilt from scratch on every run (external inputs above are never dropped).
DROP TABLE IF EXISTS t4_cuts;
DROP TABLE IF EXISTS t4_rows;
DROP TABLE IF EXISTS t4_summary;

-- 1. Exact cut points from 2016 only (rank-based, so reruns give identical values).
--    Volatility and volume: all 2016 cutoff-eligible stock rows. News: one value per 2016 weekly
--    anchor, because GDELT context is market-wide and weeks, not stock rows, are the unit.
--    Each branch aggregates without GROUP BY, so a measure with no data still yields one NULL row.
CREATE TABLE t4_cuts (measure STRING, observations BIGINT, c1 DOUBLE, c2 DOUBLE, c3 DOUBLE, c4 DOUBLE)
STORED AS ORC;
INSERT OVERWRITE TABLE t4_cuts
SELECT * FROM (
  SELECT 'sigma_20' AS measure, MAX(n) AS observations,
         MAX(IF(rn = CEIL(n / 3.0), v, NULL)) AS c1, MAX(IF(rn = CEIL(2 * n / 3.0), v, NULL)) AS c2,
         CAST(NULL AS DOUBLE) AS c3, CAST(NULL AS DOUBLE) AS c4
  FROM (SELECT sigma_20 AS v, ROW_NUMBER() OVER (ORDER BY sigma_20) AS rn, COUNT(*) OVER () AS n
        FROM t4_frames WHERE score_year = 2016 AND sigma_20 IS NOT NULL) a
  UNION ALL
  SELECT 'log_relative_volume_20', MAX(n),
         MAX(IF(rn = CEIL(n * 0.2), v, NULL)), MAX(IF(rn = CEIL(n * 0.4), v, NULL)),
         MAX(IF(rn = CEIL(n * 0.6), v, NULL)), MAX(IF(rn = CEIL(n * 0.8), v, NULL))
  FROM (SELECT log_relative_volume_20 AS v, ROW_NUMBER() OVER (ORDER BY log_relative_volume_20) AS rn,
               COUNT(*) OVER () AS n
        FROM t4_frames WHERE score_year = 2016 AND log_relative_volume_20 IS NOT NULL) b
  UNION ALL
  SELECT 'tone_7', MAX(n), MAX(IF(rn = CEIL(n / 3.0), v, NULL)), MAX(IF(rn = CEIL(2 * n / 3.0), v, NULL)),
         CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE)
  FROM (SELECT e.tone_7 AS v, ROW_NUMBER() OVER (ORDER BY e.tone_7) AS rn, COUNT(*) OVER () AS n
        FROM (SELECT DISTINCT anchor_date FROM t4_frames WHERE score_year = 2016) w
        JOIN event_features e ON e.available_date = w.anchor_date WHERE e.tone_7 IS NOT NULL) c
  UNION ALL
  SELECT 'event_intensity', MAX(n), MAX(IF(rn = CEIL(n / 3.0), v, NULL)), MAX(IF(rn = CEIL(2 * n / 3.0), v, NULL)),
         CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE)
  FROM (SELECT e.event_intensity AS v, ROW_NUMBER() OVER (ORDER BY e.event_intensity) AS rn, COUNT(*) OVER () AS n
        FROM (SELECT DISTINCT anchor_date FROM t4_frames WHERE score_year = 2016) w
        JOIN event_features e ON e.available_date = w.anchor_date WHERE e.event_intensity IS NOT NULL) d
) cuts;

-- 2. One row per realised forecast (outcome matured by 31 December of its year, as in the
--    recorded evaluation), with every grouping attached. Alerts keep their saved values.
--    score_decile: tenth of the year's realised forecasts by the model's saved probability (D01 lowest),
--    ties broken by name and date so reruns give the same deciles. It describes calibration only;
--    nothing is refitted or rescaled.
CREATE TABLE t4_rows (
 score_year INT, name STRING, anchor_date DATE, quarter_label STRING, volatility_group STRING,
 volume_group STRING, tone_group STRING, intensity_group STRING, news_covered BOOLEAN,
 risk_score DOUBLE, alert BOOLEAN, downside_label DOUBLE, base_alert BOOLEAN, score_decile STRING
) STORED AS ORC;
INSERT OVERWRITE TABLE t4_rows
SELECT f.score_year, f.name, f.anchor_date, CONCAT('Q', CAST(quarter(f.anchor_date) AS STRING)),
  CASE WHEN f.sigma_20 IS NULL OR v.c1 IS NULL THEN 'missing'
       WHEN f.sigma_20 <= v.c1 THEN 'low' WHEN f.sigma_20 <= v.c2 THEN 'medium' ELSE 'high' END,
  CASE WHEN f.log_relative_volume_20 IS NULL OR q.c1 IS NULL THEN 'missing'
       WHEN f.log_relative_volume_20 <= q.c1 THEN 'V1' WHEN f.log_relative_volume_20 <= q.c2 THEN 'V2'
       WHEN f.log_relative_volume_20 <= q.c3 THEN 'V3' WHEN f.log_relative_volume_20 <= q.c4 THEN 'V4' ELSE 'V5' END,
  CASE WHEN e.available_date IS NULL THEN 'no_coverage' WHEN t.c1 IS NULL THEN 'no_reference'
       WHEN e.tone_7 <= t.c1 THEN 'negative' WHEN e.tone_7 <= t.c2 THEN 'middle' ELSE 'positive' END,
  CASE WHEN e.available_date IS NULL THEN 'no_coverage' WHEN i.c1 IS NULL THEN 'no_reference'
       WHEN e.event_intensity <= i.c1 THEN 'quiet' WHEN e.event_intensity <= i.c2 THEN 'normal' ELSE 'busy' END,
  e.available_date IS NOT NULL, s.risk_score, s.alert, f.downside_label, b.alert,
  CONCAT('D', LPAD(CAST(NTILE(10) OVER (PARTITION BY f.score_year ORDER BY s.risk_score, f.name, f.anchor_date)
                        AS STRING), 2, '0'))
FROM t4_frames f
JOIN t4_scores s ON s.score_year = f.score_year AND s.name = f.name AND s.anchor_date = f.anchor_date
JOIN t4_baseline b ON b.score_year = f.score_year AND b.name = f.name AND b.anchor_date = f.anchor_date
LEFT JOIN event_features e ON e.available_date = f.anchor_date
CROSS JOIN (SELECT c1, c2 FROM t4_cuts WHERE measure = 'sigma_20') v
CROSS JOIN (SELECT c1, c2, c3, c4 FROM t4_cuts WHERE measure = 'log_relative_volume_20') q
CROSS JOIN (SELECT c1, c2 FROM t4_cuts WHERE measure = 'tone_7') t
CROSS JOIN (SELECT c1, c2 FROM t4_cuts WHERE measure = 'event_intensity') i
WHERE f.label_complete AND year(f.label_end_date) <= f.score_year AND f.downside_label IS NOT NULL;

-- 3. Every question's groups in one pass: each row is emitted once per grouping, then aggregated.
--    precision = events among alerts / alerts; recall = events among alerts / events;
--    lift = precision / the group's own event rate (1.0 means no better than picking at random
--    inside that group). base_* repeat the counts for the history_frequency baseline's alerts.
--    Confusion counts follow: TP = alert_events, FP = alerts - alert_events,
--    FN = events - alert_events, TN = forecast_rows - alerts - FN.
--    'overall' must reconcile with the recorded evaluation of both the model and the baseline.
CREATE TABLE t4_summary (
 question STRING, score_year INT, dim1 STRING, dim2 STRING, weeks BIGINT, forecast_rows BIGINT,
 events DOUBLE, alerts BIGINT, alert_events DOUBLE, event_rate DOUBLE, alert_share DOUBLE,
 precision_at_budget DOUBLE, recall_at_budget DOUBLE, lift DOUBLE, mean_risk_score DOUBLE,
 base_alerts BIGINT, base_alert_events DOUBLE, base_precision DOUBLE, base_lift DOUBLE
) STORED AS ORC;
INSERT OVERWRITE TABLE t4_summary
SELECT question, score_year, dim1, dim2,
  COUNT(DISTINCT anchor_date), COUNT(*), SUM(downside_label), SUM(IF(alert, 1, 0)),
  SUM(IF(alert, downside_label, 0.0)), SUM(downside_label) / COUNT(*), SUM(IF(alert, 1, 0)) / COUNT(*),
  IF(SUM(IF(alert, 1, 0)) > 0, SUM(IF(alert, downside_label, 0.0)) / SUM(IF(alert, 1, 0)), NULL),
  IF(SUM(downside_label) > 0, SUM(IF(alert, downside_label, 0.0)) / SUM(downside_label), NULL),
  IF(SUM(IF(alert, 1, 0)) > 0 AND SUM(downside_label) > 0,
     (SUM(IF(alert, downside_label, 0.0)) / SUM(IF(alert, 1, 0))) / (SUM(downside_label) / COUNT(*)), NULL),
  AVG(risk_score),
  SUM(IF(base_alert, 1, 0)), SUM(IF(base_alert, downside_label, 0.0)),
  IF(SUM(IF(base_alert, 1, 0)) > 0, SUM(IF(base_alert, downside_label, 0.0)) / SUM(IF(base_alert, 1, 0)), NULL),
  IF(SUM(IF(base_alert, 1, 0)) > 0 AND SUM(downside_label) > 0,
     (SUM(IF(base_alert, downside_label, 0.0)) / SUM(IF(base_alert, 1, 0))) / (SUM(downside_label) / COUNT(*)), NULL)
FROM t4_rows r
LATERAL VIEW inline(array(
  named_struct('question', 'overall', 'dim1', 'all', 'dim2', 'all'),
  named_struct('question', 'q1_quarter', 'dim1', quarter_label, 'dim2', 'all'),
  named_struct('question', 'q1_volatility', 'dim1', volatility_group, 'dim2', 'all'),
  named_struct('question', 'q1_quarter_volatility', 'dim1', quarter_label, 'dim2', volatility_group),
  named_struct('question', 'q1_week', 'dim1', CAST(anchor_date AS STRING), 'dim2', 'all'),
  named_struct('question', 'q1_calibration', 'dim1', score_decile, 'dim2', 'all'),
  named_struct('question', 'q2_volume', 'dim1', volume_group, 'dim2', 'all'),
  named_struct('question', 'q2_volume_volatility', 'dim1', volume_group, 'dim2', volatility_group),
  named_struct('question', 'q3_tone', 'dim1', tone_group, 'dim2', 'all'),
  named_struct('question', 'q3_intensity', 'dim1', intensity_group, 'dim2', 'all'),
  named_struct('question', 'q3_tone_volatility', 'dim1', tone_group, 'dim2', volatility_group)
)) g AS question, dim1, dim2
GROUP BY question, score_year, dim1, dim2;

-- 4. Small CSV exports for the charts and the report (comma-separated, NULL written as \N).
INSERT OVERWRITE DIRECTORY '${hivevar:out}/summary'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
SELECT * FROM t4_summary;
INSERT OVERWRITE DIRECTORY '${hivevar:out}/cuts'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE
SELECT * FROM t4_cuts;

SELECT 'T4_CUTS', measure, observations, c1, c2, c3, c4 FROM t4_cuts ORDER BY measure;
SELECT 'T4_OVERALL', score_year, weeks, forecast_rows, events, alerts, alert_events, precision_at_budget,
       base_alerts, base_alert_events, base_precision
FROM t4_summary WHERE question = 'overall' ORDER BY score_year;
SELECT 'T4_NEWS_COVERAGE', score_year, SUM(IF(news_covered, 1, 0)), COUNT(*) FROM t4_rows GROUP BY score_year ORDER BY score_year;
