-- QUERY q1_volume_direction
SELECT volume_group, recent_direction, COUNT(*) AS weeks, SUM(rows) AS rows,
       AVG(mean_target) AS mean_weekly_group_target,
       SUM(target_sum)/SUM(rows) AS pooled_group_target
FROM task4_direction_weekly
GROUP BY volume_group, recent_direction
ORDER BY volume_group, recent_direction;

-- QUERY q2_tone
SELECT family, tone_group, COUNT(*) AS weeks, SUM(rows) AS rows,
       AVG(price_ic) AS price_ic, AVG(context_ic) AS context_ic,
       AVG(context_ic-price_ic) AS mean_paired_difference
FROM task4_paired_weekly
GROUP BY family, tone_group
ORDER BY family, tone_group;

-- QUERY q2_intensity
SELECT family, intensity_group, COUNT(*) AS weeks, SUM(rows) AS rows,
       AVG(price_ic) AS price_ic, AVG(context_ic) AS context_ic,
       AVG(context_ic-price_ic) AS mean_paired_difference
FROM task4_paired_weekly
GROUP BY family, intensity_group
ORDER BY family, intensity_group;

-- QUERY q3_quarter_error
SELECT arm, model_id, quarter, COUNT(*) AS rows, COUNT(DISTINCT anchor_date) AS weeks,
       AVG(ABS(prediction-target)) AS mae,
       SQRT(AVG(POWER(prediction-target,2))) AS rmse
FROM task4_scored
GROUP BY arm, model_id, quarter
ORDER BY arm, model_id, quarter;

-- QUERY q3_range_error
SELECT arm, model_id, range_group, COUNT(*) AS rows, COUNT(DISTINCT anchor_date) AS weeks,
       AVG(ABS(prediction-target)) AS mae,
       SQRT(AVG(POWER(prediction-target,2))) AS rmse
FROM task4_scored
WHERE is_overall_selected OR model_id='zero'
GROUP BY arm, model_id, range_group
ORDER BY arm, model_id, range_group;
