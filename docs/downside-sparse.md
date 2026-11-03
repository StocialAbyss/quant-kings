# Risk-first feature selection and regularisation

Registered 3 November 2026 before fitting. The user explicitly reopened model experimentation after the earlier stopping recommendation, authorising predictor screening and a small regularisation grid. This supersedes the earlier stopping point for this bounded study only. Work on `daryl`; main and the current default model stay unchanged.

## Fixed data and target

Reuse the frozen prepared downside table and exact forecast/realised cohorts. Keep the existing 20-session/5% closing-price loss event, complete-label/maturity purges and top-10% review budget. No external sources, label changes, class reweighting, portfolio-policy changes or new 2017 evaluation. Previously examined 2014-2016 are development data; this experiment cannot restore independent holdouts.

## Screening from the risk baseline

Baseline S0 uses only `log_sigma_20 = log(max(sigma_20, 1e-8))`. Start every pair from this baseline. Add each of the eight existing original predictors separately: raw_move_5, raw_move_20, sigma_20, downside_deviation_20, drawdown_60, log_relative_volume_20, daily_range and history_event_frequency_60. Adding raw sigma tests another representation of the same risk input, not new observations. Every screening fit has exactly two inputs, ridge lambda 0.01 and alpha 0.

Fit train-through-2013/evaluate-2014 and train-through-2014/evaluate-2015. A candidate can pass one of two predeclared routes:

- **Ranking:** early mean weekly AP gain >=0.002, neither year's AP declines beyond 1e-12 numerical tolerance, mean Brier no worse, mean alert recall loss <=0.002.
- **Equal-ranking probability quality:** AP unchanged within 1e-12 in both years, Brier strictly improves in both years and by at least 0.0005 on average, mean recall loss <=0.002. This route does not count as better stock ordering.

Both early fits must terminate before the fixed 200-iteration cap; reaching the cap is logged and excludes a candidate from selection. All transformations/scaling fit within the chronological training data. Rank passing predictors by early mean AP (rounded to 12 decimals), then lower mean Brier, higher mean alert recall and ID. Keep at most two. If none passes, the screened set stays risk-only. Record every per-year difference, gate and choice.

## Small regularisation grid

Test lambda **0.001 / 0.01 / 0.1** and alpha **0 / 0.5 / 1** (ridge / elastic net / L1): nine combinations per feature set. Compare risk-only, the screened set if distinct, and all nine available inputs (log risk plus the original eight). The full set allows the penalty to suppress weak inputs and to test jointly useful predictors that pair screening might miss. It is a declared comparison, not an unlogged feature search.

Use identical training-fitted StandardScaler settings; the classifier has standardization=False to avoid double standardisation. Fix tolerance 1e-8 and maxIter 200 for every newly trained study model. Log iterations, objective, coefficients and active coefficient count using abs(coefficient)>1e-10. Save the complete transformations/scaling/classifier pipeline.

Reuse identical feature/parameter/year fits and their predictions, explicitly logging aliases. Never count an alias as independent evidence. At most 72 actual fits / 74 evaluated model cases: 18 initial screening cases; at most 54 grid cases with baseline reuse; one/two final 2016 fits. The existing eight-feature pilot is loaded as a comparator without retraining.

Apply the same two routes to all screened/grid alternatives. Keep S0 if none passes. Select among eligible candidates plus S0 by the fixed early AP/Brier/recall/ID order. Freeze the complete selected specification and gate records before any 2016 fit. In 2016 evaluate only S0, the frozen selected model if distinct, five fixed rules and the frozen existing eight-feature model. Rejected alternatives do not receive a new 2016 evaluation.

## Metrics, reproducibility and resources

Primary ranking metric: mean weekly exact non-interpolated AP. Also report pooled AP, fixed-budget precision/recall, weekly AUC, Brier, balanced and ordinary alert-decision accuracy. Show ranking and probability-error improvements separately. Paired circular 8-week-block intervals use 2,000 resamples and remain conditional on exposed data and the full search history.

Reproduce the original eight-feature model and the newly refitted risk-only baseline against their frozen reference forecasts. Verify complete key coverage, probability error <=1e-10 and identical alerts. Save final models and reference predictions, then reload every final predictor in a new Spark application. Retain every fit/screen/grid decision and coefficient table in S3, with source hashes, executed notebook, YARN/HDFS checks and a complete paginated manifest.

Use one automatically terminating EMR 7.10.0 cluster with the reference one-primary/two-core m5.xlarge configuration, 30 GiB roots, one 200 GiB gp3 per core (3,000 IOPS/125 MiB/s), HDFS replication 2 and two executors each two cores/6 GiB. No task nodes/autoscaling. Prepared inputs only; no raw restaging or portfolio reruns. Capture actual volumes and verify removal. Large computed evidence stays in S3; publish concise reports and small provenance records on `daryl` in bounded uploads.

This authorised study does not complete the separate coursework raw-pipeline/repeated resource benchmark, final combined notebook or submission report. No automatic promotion or claim of live trading profitability.

Status: implemented; execution pending.
