-- Task 3B: actual Hive on Tez registration, reconciliation and analytics over the
-- Parquet written by scripts/task3b. Run after peer_evaluate.py:
--   hive --hivevar database=quant_kings_RUN --hivevar root=<task3b output root> \
--        --hivevar selected=<selected candidate id from selection.json> -f sql/04_task3b_peers.sql
-- Score column names follow config/task3b-peer-plan.json; update t3b_test_scores if the plan changes.
SET hive.execution.engine=tez;
SET hive.strict.checks.cartesian.product=false;
SET hive.mapred.mode=nonstrict;
CREATE DATABASE IF NOT EXISTS ${hivevar:database};
USE ${hivevar:database};

CREATE EXTERNAL TABLE IF NOT EXISTS t3b_peer_groups (
 period_start DATE, name STRING, peer STRING, overlap_sessions BIGINT, correlation DOUBLE, peer_rank INT
) STORED AS PARQUET LOCATION '${hivevar:root}/peers/peer_groups';

CREATE EXTERNAL TABLE IF NOT EXISTS t3b_peer_relative (
 name STRING, anchor_date DATE, end_date DATE, period_start DATE,
 relative_move_5 DOUBLE, relative_move_20 DOUBLE, daily_range DOUBLE,
 peer_move_5 DOUBLE, peer_move_20 DOUBLE, peer_volume_20 DOUBLE, peer_range DOUBLE,
 group_move_5 DOUBLE, peer_mean_correlation DOUBLE,
 peers_with_history BIGINT, peers_with_outcome BIGINT, peer_target DOUBLE, label DOUBLE,
 peer_status STRING, forecast_eligible BOOLEAN, labelled BOOLEAN
) PARTITIONED BY (split STRING) STORED AS PARQUET LOCATION '${hivevar:root}/prepared/peer_relative';
MSCK REPAIR TABLE t3b_peer_relative;

CREATE EXTERNAL TABLE IF NOT EXISTS t3b_test_scores (
 name STRING, anchor_date DATE, labelled BOOLEAN, peer_target DOUBLE, label DOUBLE,
 s_basket_reversal5 DOUBLE, s_basket_reversal20 DOUBLE, s_peer_reversal5 DOUBLE, s_peer_reversal20 DOUBLE,
 s_ridge_010 DOUBLE, s_ridge_100 DOUBLE, s_logistic_001 DOUBLE, s_gbt_d2 DOUBLE, s_gbt_d3 DOUBLE,
 watchlist_rank INT, research_weight DOUBLE
) STORED AS PARQUET LOCATION '${hivevar:root}/scores/test';

-- 1. Reconciliation: forecast and labelled rows by split/status, to compare with prepare.json.
CREATE TABLE IF NOT EXISTS t3b_status_summary (split STRING, peer_status STRING, forecast_rows BIGINT,
 labelled_rows BIGINT, weeks BIGINT, outperform_share DOUBLE) STORED AS ORC;
INSERT OVERWRITE TABLE t3b_status_summary
SELECT split, peer_status, COUNT(*), SUM(IF(labelled, 1, 0)), COUNT(DISTINCT anchor_date), AVG(label)
FROM t3b_peer_relative GROUP BY split, peer_status;

-- 2. Peer cohesion and stability per formation period (Task 4 evidence on "data-driven industries").
CREATE TABLE IF NOT EXISTS t3b_peer_period_summary (period_start DATE, stocks BIGINT, links BIGINT,
 mean_correlation DOUBLE, min_correlation DOUBLE, retained_from_previous DOUBLE) STORED AS ORC;
INSERT OVERWRITE TABLE t3b_peer_period_summary
SELECT c.period_start, COUNT(DISTINCT c.name), COUNT(*), AVG(c.correlation), MIN(c.correlation),
       AVG(IF(c.previous_period IS NULL, NULL, IF(p.peer IS NULL, 0.0, 1.0)))
FROM (SELECT g.period_start, g.name, g.peer, g.correlation, o.previous_period
      FROM t3b_peer_groups g
      JOIN (SELECT period_start, LAG(period_start) OVER (ORDER BY period_start) AS previous_period
            FROM (SELECT DISTINCT period_start FROM t3b_peer_groups) d) o ON g.period_start = o.period_start) c
LEFT JOIN t3b_peer_groups p ON p.period_start = c.previous_period AND p.name = c.name AND p.peer = c.peer
GROUP BY c.period_start;

-- 3. Where is the frozen watchlist most and least reliable in 2017? Quarter x recent-range
--    tercile, with tercile cut points from labelled 2013-2015 training rows only.
--    Top decile = the frozen research weights; bottom decile uses the same ceil(10%) count.
CREATE TABLE IF NOT EXISTS t3b_test_reliability (quarter INT, range_group STRING, weeks BIGINT,
 labelled_rows BIGINT, top_rows BIGINT, bottom_rows BIGINT, top_mean_target DOUBLE,
 bottom_mean_target DOUBLE, top_minus_bottom DOUBLE, top_hit_rate DOUBLE) STORED AS ORC;
INSERT OVERWRITE TABLE t3b_test_reliability
SELECT quarter, range_group, COUNT(DISTINCT anchor_date), COUNT(*), SUM(IF(is_top, 1, 0)), SUM(IF(is_bottom, 1, 0)),
       AVG(IF(is_top, peer_target, NULL)), AVG(IF(is_bottom, peer_target, NULL)),
       AVG(IF(is_top, peer_target, NULL)) - AVG(IF(is_bottom, peer_target, NULL)),
       AVG(IF(is_top, label, NULL))
FROM (
  SELECT s.anchor_date, s.peer_target, s.label, quarter(s.anchor_date) AS quarter,
         CASE WHEN f.daily_range <= t.q1 THEN 'low' WHEN f.daily_range <= t.q2 THEN 'medium' ELSE 'high' END AS range_group,
         s.research_weight > 0 AS is_top,
         ROW_NUMBER() OVER (PARTITION BY s.anchor_date ORDER BY s.s_${hivevar:selected} ASC, s.name DESC)
           <= CEIL(0.1 * COUNT(*) OVER (PARTITION BY s.anchor_date)) AS is_bottom
  FROM t3b_test_scores s
  JOIN t3b_peer_relative f ON f.split = 'test' AND f.name = s.name AND f.anchor_date = s.anchor_date
  CROSS JOIN (SELECT percentile_approx(daily_range, 0.3333333) AS q1, percentile_approx(daily_range, 0.6666667) AS q2
              FROM t3b_peer_relative WHERE split = 'train' AND labelled) t
) ranked_rows
WHERE peer_target IS NOT NULL
GROUP BY quarter, range_group;

SELECT * FROM t3b_status_summary ORDER BY split, peer_status;
SELECT * FROM t3b_peer_period_summary ORDER BY period_start;
SELECT * FROM t3b_test_reliability ORDER BY quarter, range_group;
