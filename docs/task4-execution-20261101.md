# Task 4: business findings from fixed model outputs

Executed **1 November 2026** on **daryl**, using the existing corpus and frozen Task 3 predictions. All three questions ran successfully in PySpark/Spark SQL. There was **no model fitting, model reselection or change to the research weights**. Task 2's prepared inputs and all 144 Task 3 output objects were unchanged after execution.

The main findings are descriptive: momentum ranked better in lower relative-volume observations; broad event context did not deliver consistent improvement; and prediction errors were larger among stocks with wider recent price ranges. These findings support cautious research prioritisation, not a demonstrated trading strategy.

## Scope, questions and definitions

Study A covers 25,531 stock/week observations over 51 test weeks in 2017. Study B compares price-only and context-augmented models on the same 12,980 observations over 26 weeks. All fifteen Task 3 model/baseline metric records were reproduced within 1e-10 before subgroup interpretation. Stacking comparisons produces 257,455 scored rows; this is not a count of independent observations.

[The analysis plan](task4-analysis-plan.md) fixes three questions and safeguards. Stock-feature tertiles use 66,082 Study A training observations. News tertiles use the **20 distinct event training weeks**, not duplicated stock rows. No subgroup thresholds use test outcomes. These analyses were nevertheless chosen after the overall Task 3 test result was known, so they are exploratory, not new confirmatory tests. No subgroup p-values or test-driven model changes are claimed.

The outcome is the next weekly anchor's opening-price log ratio minus the eligible-stock basket mean. It is a source-price diagnostic, not total return or an external index. A negative relative target need not mean an absolute price decline. Calendar/session rules, event availability assumptions and source-price limitations remain as documented in Tasks 2/3.

## Question 1: when did momentum or reversal look more useful?

Relative volume is current completed-session volume divided by that stock's preceding twenty-session mean, expressed as a log feature. Training tertiles correspond to **low <= 0.7715 times** the historical mean, **medium up to 1.0585 times**, and **high above 1.0585 times**. These are distribution groups; “high” is not an externally validated extreme-volume alarm.

| Relative-volume group | Stock/week rows | Weeks | Momentum mean weekly Spearman | Reversal mean weekly Spearman |
|---|---:|---:|---:|---:|
| low | 7,552 | 51 | 0.04953 | 0.02644 |
| medium | 8,985 | 51 | 0.02352 | 0.02188 |
| high | 8,994 | 51 | 0.00009 | 0.00880 |

Momentum was strongest in the low-volume group (0.04953), moderate in the middle group (0.02352), and nearly zero in the high-volume group (0.00009). Reversal was also stronger in low than high relative volume. Higher activity therefore did not imply stronger historical-movement rankings in this sample. The different group populations and correlated weeks prevent treating these differences as independently validated effects.

The recent-negative versus recent-nonnegative five-session groups also show a descriptive reversal contrast: recent losers had a higher equal-week mean relative target than recent winners in each volume group. That does not mean every loser rose, and most group means remained below the basket benchmark.

Weighting matters. For example, high-volume recent winners had a **-0.000313** equal-week mean target but a **+0.000401** pooled stock-row mean. Low-volume recent losers also changed sign between weightings. Changing group sizes across weeks can change the conclusion; use the prespecified equal-week summaries and report both, rather than choosing a favourable weighting. The full tables retain row/week counts and both means.

![Volume, historical movement and subsequent outcomes](figures/task4-volume-signals.svg)

Evidence: analysis.json tables q1_volume_rank, q1_volume_distribution, q1_direction_weekly and q1_volume_direction. The last is named SQL query q1_volume_direction.

## Question 2: did event context help under particular news conditions?

The primary overall Task 3 linear comparison remains **0.05263 price-only versus 0.02428 with context/interactions**. The forest comparison remains **0.03031 versus -0.01901**. No model was changed after these results. Both linear models use ridge penalty 0.1; the price/context forests use validation-selected depths 3/5. The forest comparison therefore concerns the frozen pipelines, not a fixed-depth causal feature ablation.

Paired weekly ranking differences varied over time: augmentation improved linear rankings in **11 of 26** weeks and forest rankings in **9 of 26**, with negative average differences overall. A positive value below means better ranking with context; a negative value means worse.

| Event-intensity group | Weeks | Matched stock/week rows | Linear context-minus-price difference | Forest difference |
|---|---:|---:|---:|---:|
| low | 13 | 6,494 | -0.05587 | -0.06869 |
| medium | 8 | 3,996 | 0.01846 | -0.03884 |
| high | 5 | 2,490 | -0.03166 | -0.01574 |

The linear model's medium-intensity subgroup improved by 0.01846 over eight weeks. This is an observed exception, not a validated “use news only in medium-intensity weeks” rule. The low/high intensity groups were negative, and the forest differences were negative in all three groups.

Tone groups were especially unbalanced:

| Lagged-tone group | Weeks | Matched stock/week rows | Linear difference | Forest difference |
|---|---:|---:|---:|---:|
| low | 2 | 998 | -0.06205 | -0.20838 |
| medium | 2 | 996 | -0.00237 | -0.03911 |
| high | 22 | 10,986 | -0.02764 | -0.03579 |

Twenty-two test weeks were above the training tone upper-tertile boundary; only two weeks fell into each other group. Large low/medium-tone differences are particularly unstable. “High tone” means less negative on this supplied global event measure, not necessarily positive company-specific financial news.

The training tone range was [-2.47637, -1.81777], versus [-2.29335, -1.63493] in testing. **Four test weeks** lay outside the observed training range for each of tone, intensity and conflict share, considered separately; these counts must not be added as independent weeks. This documents coverage/extrapolation risk, not proof of the cause of poorer performance.

![News-condition matched comparisons](figures/task4-news-conditions.svg)

The interaction mechanism was implemented, not merely an additive common score. Reconstructing the saved linear prediction from its trained scaler and coefficients gave maximum difference **1.73e-18**, below 1e-10. The shared additive context term had maximum within-week SD **1.88e-20**, effectively zero across stocks. By contrast, the interaction component's SD was **0.61-4.02 times** the price-main-effect SD, exceeding it in **15 of 26** weeks (median ratio 1.17).

The partial coefficient on the skip-recent longer-lookback feature changed sign across weeks as intensity changed: its conditional slope ranged from -0.01285 to +0.01641. These are model responses holding other features fixed, not causal effects or standalone investment rules. Component SD ratios are amplitudes, not explained-variance shares; correlated components can offset each other. Interactions clearly varied stock scores, but this did not ensure better held-out rankings.

![Weekly differences and interaction amplitudes](figures/task4-weekly-interactions.svg)

Evidence: q2_paired_weekly, q2_tone, q2_intensity, q2_context_coverage and q2_linear_components. Both grouped comparison queries are in sql/03_task4_analytics.sql.

## Question 3: where were model errors largest?

Price-range groups use the preceding completed session's (high-low)/close. Training boundaries are approximately **1.351% and 2.042%**. This is a descriptive error audit using an available historical feature, not a volatility prediction task.

For Study A's preselected depth-5 forest:

| Lagged range group | Rows | Weeks | Model MAE | Zero-baseline MAE | MAE change versus zero |
|---|---:|---:|---:|---:|---:|
| low | 10,346 | 51 | 0.016210 | 0.016214 | -0.027% |
| medium | 7,940 | 51 | 0.019842 | 0.019862 | -0.103% |
| high | 7,245 | 51 | 0.025504 | 0.025474 | 0.119% |

Absolute error was about **1.57 times larger** in the high-range than low-range group. The differences versus the zero baseline were small and mixed; these results do not demonstrate a strong calibrated forecasting advantage.

Across Study A quarters, model MAE was 0.01806 in Q1, 0.02007 in Q2, 0.02021 in Q3 and 0.02167 in Q4. Only Q2 improved on the zero baseline, by about 0.275% relative MAE; the other quarters were slightly worse. These percentages describe **changes in prediction error**, not investment returns.

The selected Study B context forest was worse than zero in both covered quarters: approximately **+1.001% MAE in Q1** and **+0.673% in Q2**. Its relative MAE penalty was also positive in every range group, with the largest relative penalty in low-range observations (+1.500%), even though absolute errors were largest in high-range observations. Distinguish error magnitude from improvement relative to a baseline.

![Quarter and lagged-range error comparisons](figures/task4-error-groups.svg)

Evidence: q3_quarter_error, q3_range_error and q3_quarter_rank, with sample counts for every model/group. There are no Study B Q3/Q4 prediction anchors; the final Q2 forecast's outcome ends on 7 July. Absent groups are not zero errors.

## Business interpretation and limits

For a research team, these results favour keeping transparent price-based baselines as reference points and treating model-derived rankings as tentative. Relative volume and past price range help describe where signals/errors differ, while the current GDELT design supplies no consistent incremental ranking benefit. The positive eight-week intensity subgroup is a hypothesis for future independent validation, not a reason to overwrite the fixed model or weight outputs.

Limitations remain: only twenty event training weeks and twenty-six event test weeks; temporally dependent observations; broad rather than company-linked news; proxy archive availability; uncertain complete price-adjustment conventions; excluded dividends; and snapshot-selection/survivorship risk. The analyses establish associations and model behaviour. They do not establish causality, historical investability or economic profits. This consumed test period must not be reused for tuning.

## Execution, evidence and cleanup

Executed core source: `7774bcbb37e233c19b1c860a9876eb497fac48a8`. Spark application: **application_1793504334749_0001**; EMR step: **s-00087203KMI95QYIO56M**. Five named SQL queries and the distributed PySpark analyses produced **14 result tables / 1,042 aggregate rows**. Each result has a unique job-group locator and actual Spark job IDs in the [analysis record](../evidence/task4/analysis-20261101.json). These small tables alone were collected for plotting; all full financial joins and aggregations stayed on EMR.

The [executed Task 4 notebook](../notebooks/Task4_Analytics_Executed.ipynb) has three executed code cells without errors. Figures were rendered locally from the small EMR aggregates using Python 3.13.5, Matplotlib 3.10.0 and NumPy 2.1.3 and the published plotting helper. This is not local financial-table processing or a claim of EMR plot rendering. The figure-rendering record pins the source analysis object/version.

The cluster used EMR 7.10.0, one primary/two core m5.xlarge, no task/autoscaling, 30 GiB roots, one 200 GiB gp3 data volume per core (3,000 IOPS/125 MiB/s), replication 2 and two two-core/6 GiB executors. Actual inspection also found the primary's default two 32 GiB gp2 scratch volumes. Runtime versions were Spark 3.5.5-amzn-1, Python 3.9.25, NumPy 1.26.4, nbformat 5.10.4 and nbclient 0.10.2.

The analytics script took **112.78 seconds** including initialization and table persistence; notebook wall time was **126.09 seconds**, from **11:40:17 to 11:42:23 Singapore time**. This is a single Task 4 run, not the required median-of-three full raw-to-output assessment. Five-second samples during the notebook recorded host used-memory peaks of **8.65 GiB primary**, **6.18 GiB core** and **5.69 GiB core**, with 25 samples per node. These include OS/services/monitoring and are lower-bound sampled peaks, not executor heap measurements.

HDFS fsck was healthy. All **115 table-output files / 282,035 logical bytes** matched S3 names/sizes, with 564,070 replicated HDFS bytes at replication 2. The original eight prepared objects and all 144 Task 3 output objects retained their names/sizes/ETags. The cluster reached **TERMINATED at 11:47:16 Singapore time**, with all three instances terminated and all seven attached volumes gone on verification.

- Query tables: outputs/task4/task4-20261101-v1/ in the existing private project bucket.
- Original JSON/notebook/log/resource evidence: evidence/task4/task4-20261101-v1/.
- [Runtime/query evidence](../evidence/task4/runtime-evidence-20261101.json), [source/output checks](../evidence/task4/memory-output-and-source-check-20261101.json), [run record](../evidence/task4/emr-run-record-20261101.json), [output manifest](../evidence/task4/output-manifest-20261101.json), [rerun guide](task4-runbook.md).

All 36 tests passed before the EMR run. Main and its README remain unchanged. The final combined notebook/fresh-session submission rerun, development/full workload/resource comparison using median-of-three runs, final report and team ZIP remain project-level work.
