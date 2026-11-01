# Task 4: fixed-model business analytics

Task 4 is an explanatory audit of the existing Task 3 outputs, not a new model-selection round. Models, feature whitelists, training periods, predictions and research weights remain fixed. Inputs come exclusively from Task 2's corpus-derived price/GDELT tables and Task 3 outputs. No new company mappings, sector labels, prices, adjustment factors or news are introduced.

## Questions and named analyses

1. **When do momentum and reversal look more useful?** Study A test rows are grouped by log relative volume, measured against each stock's preceding twenty-session average. Training-only tertiles define low/medium/high groups; these are relative-volume categories, not externally validated anomaly cutoffs. Compare momentum/reversal within-week ranking correlation in each group. Also compare subsequent relative source-price targets for stocks with negative versus nonnegative recent five-session relative movement. Average group outcomes across weeks with equal week weights; retain stock-row and week counts.
2. **Does GDELT's contribution vary across news conditions?** On the same 26 test weeks/12,980 stock rows, compare each frozen linear/forest price-only family winner against its context-augmented counterpart. Slice paired weekly Spearman differences by lagged tone and event intensity. Thresholds use the twenty distinct event training weeks, not thousands of duplicated stock/context rows. Report training/test context ranges and counts outside the observed training range. Reconstruct the linear augmented score from its saved coefficients and training scaler; separate price main effects, shared context main effects and stock/context interactions. Check the reconstruction numerically, report their within-week dispersions and conditional feature slopes. Dispersion ratios describe component amplitudes; they are not percentages of explained variance or causal attribution.
3. **Where are frozen model errors largest?** Compare held-out MAE/RMSE by quarter and lagged daily-price-range groups. Range thresholds use Study A training features. Compare the validation-selected overall model in each arm against the zero-relative-performance baseline on identical rows. Also retain quarterly within-week ranking metrics and the simple momentum/reversal baselines. These diagnostics do not replace the original validation selection.

The daily-price-range grouping is a descriptive error audit, not a change to the project's prediction question or a return to volatility forecasting.

## Execution and safeguards

Full financial tables remain in PySpark. Actual Spark SQL queries in sql/03_task4_analytics.sql produce the named question summaries; PySpark handles matched joins, per-week ranks and component reconstruction. Task 2 already supplies the separate actual Hive-on-Tez contribution required by the overall pipeline; Task 4 permits Hive and/or PySpark.

All eight prepared input objects and the saved test-prediction objects are pinned by key/size/ETag. Selection/evaluation metadata are read at recorded S3 version IDs. Every saved model prediction must match the prepared stock/week key multiset, target and expected row count. Recomputed overall metrics must reproduce all fifteen Task 3 model/baseline records within 1e-10. No fit is called and no model checkpoint is overwritten.

For subgroup ranks, average ties within the arm/model/week/group rather than mixing model scores or groups. Constant-score correlations stay undefined. Preserve missing-group coverage; do not replace absent groups with zero outcomes. All reported subgroup findings are descriptive and were chosen after the overall Task 3 result was known. Do not interpret them as new confirmatory tests or use them to retune on 2017. Shared market-wide context makes weeks, not stock rows, the relevant independent-history count; no subgroup p-values are claimed.

Only small query/weekly aggregate tables (at most 10,000 rows per explicit output) may be collected for reporting/plots. Financial joins, cleaning checks and aggregations execute on EMR. The exported Task 4 notebook records real execution and logs. Plotting may run locally on the small EMR-generated aggregates; it does not replace distributed processing.

Use the professor's EMR 7.10.0 reference nodes/storage, replication 2 and two two-core/6 GiB executors. Retain job-group IDs/job IDs, input/output locators, actual SQL, runtime/resource evidence and memory samples, then shut down compute. This single analytics run is not the required median-of-three end-to-end benchmark or the final combined submission notebook.

AI assistance: ChatGPT/Codex assisted with analysis design, implementation, synthetic checks and drafting. Team review of conclusions and agreed contributions remains necessary for submission.
