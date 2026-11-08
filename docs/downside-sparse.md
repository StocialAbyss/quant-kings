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

## Executed result

The registered study completed on 3 November 2026. All 98 source tests passed before launch. No added feature or parameter was selected using 2016 outcomes. These years were already exposed by earlier experiments; this chronological procedure controls this experiment's decisions but does not make 2016 an independent holdout again.

**Early-selected model: `T_screened_l1000_a00`.** Features: `log_sigma_20`, `history_event_frequency_60`. Lambda 0.1; alpha 0. 70 actual fits / 74 model cases; 4 identical-fit aliases.

### Add one original predictor at a time

AP/Brier differences are candidate minus risk-only. Positive AP and negative Brier are better. Gates require consistency across the two early years.

| Added predictor | 2014 AP change | 2015 AP change | Mean Brier change | Gate |
| --- | --- | --- | --- | --- |
| raw_move_5 | 0.001383 | -0.004283 | -0.000100 | reject |
| raw_move_20 | -0.032416 | -0.028025 | 0.001049 | reject |
| sigma_20 | 0.000000 | 0.000000 | -0.000327 | reject |
| downside_deviation_20 | -0.014904 | 0.000508 | 0.000104 | reject |
| drawdown_60 | -0.005846 | -0.000616 | -0.000891 | reject |
| log_relative_volume_20 | -0.004860 | -0.034973 | 0.000019 | reject |
| daily_range | 0.010710 | -0.021084 | -0.000517 | reject |
| history_event_frequency_60 | 0.008178 | 0.014840 | -0.002075 | ranking |

Screened set: `log_sigma_20`, `history_event_frequency_60`. The frequency feature uses only historical 20-session outcomes whose complete label window had matured by the prior trading session, averaged over the trailing 60 history rows; it does not read future outcomes.

### Regularisation grid

Alpha 0 = ridge, 0.5 = elastic net, 1 = L1. Active coefficients use abs(coefficient)>1e-10. The full set contains log risk and the eight original predictors; an active coefficient is not proof of useful out-of-period information.

| Set | Lambda | Alpha | 2014 AP | 2015 AP | Mean Brier | Active 2014/15 | Gate |
| --- | --- | --- | --- | --- | --- | --- | --- |
| risk_only | 0.001 | 0 | 0.355642 | 0.459810 | 0.213517 | 1/1 | reject |
| risk_only | 0.001 | 0.5 | 0.355642 | 0.459810 | 0.213546 | 1/1 | reject |
| risk_only | 0.001 | 1 | 0.355642 | 0.459810 | 0.213576 | 1/1 | reject |
| risk_only | 0.01 | 0 | 0.355642 | 0.459810 | 0.213539 | 1/1 | reject |
| risk_only | 0.01 | 0.5 | 0.355642 | 0.459810 | 0.213853 | 1/1 | reject |
| risk_only | 0.01 | 1 | 0.355642 | 0.459810 | 0.214224 | 1/1 | reject |
| risk_only | 0.1 | 0 | 0.355642 | 0.459810 | 0.213805 | 1/1 | reject |
| risk_only | 0.1 | 0.5 | 0.258056 | 0.349285 | 0.215088 | 0/0 | reject |
| risk_only | 0.1 | 1 | 0.258056 | 0.349285 | 0.215088 | 0/0 | reject |
| all_available | 0.001 | 0 | 0.351527 | 0.447657 | 0.211582 | 9/9 | reject |
| all_available | 0.001 | 0.5 | 0.352336 | 0.448444 | 0.211520 | 9/9 | reject |
| all_available | 0.001 | 1 | 0.352880 | 0.449279 | 0.211470 | 9/9 | reject |
| all_available | 0.01 | 0 | 0.354036 | 0.450369 | 0.211278 | 9/9 | reject |
| all_available | 0.01 | 0.5 | 0.351908 | 0.454940 | 0.211452 | 7/7 | reject |
| all_available | 0.01 | 1 | 0.348512 | 0.458068 | 0.211936 | 6/4 | reject |
| all_available | 0.1 | 0 | 0.358030 | 0.459467 | 0.211266 | 9/9 | reject |
| all_available | 0.1 | 0.5 | 0.258056 | 0.349285 | 0.215088 | 0/0 | reject |
| all_available | 0.1 | 1 | 0.258056 | 0.349285 | 0.215088 | 0/0 | reject |
| screened | 0.001 | 0 | 0.364015 | 0.474195 | 0.211410 | 2/2 | ranking |
| screened | 0.001 | 0.5 | 0.363953 | 0.473921 | 0.211456 | 2/2 | ranking |
| screened | 0.001 | 1 | 0.363949 | 0.473666 | 0.211503 | 2/2 | ranking |
| screened | 0.01 | 0 | 0.363819 | 0.474650 | 0.211464 | 2/2 | ranking |
| screened | 0.01 | 0.5 | 0.364022 | 0.471739 | 0.211965 | 2/2 | ranking |
| screened | 0.01 | 1 | 0.364161 | 0.465896 | 0.212559 | 2/2 | ranking |
| screened | 0.1 | 0 | 0.363271 | 0.476083 | 0.212026 | 2/2 | ranking |
| screened | 0.1 | 0.5 | 0.258056 | 0.349285 | 0.215088 | 0/0 | reject |
| screened | 0.1 | 1 | 0.258056 | 0.349285 | 0.215088 | 0/0 | reject |

None of the full nine-input grid settings passed the early-year gate. Seven settings on the screened two-input set passed; ridge 0.1 had the highest early mean AP. L1 at 0.01 reduced the full-set active coefficient counts to six in 2014 and four in 2015, but did not pass the consistency gate. At L1 0.1, all nine coefficients became zero in both early fits, producing constant probabilities rather than a useful stock ordering.

Fits reaching the 200-iteration cap: none. Capped fits are excluded from selection.

### Does the improvement persist?

| Year | Risk-only AP | Selected AP | AP change | Risk-only Brier | Selected Brier |
| --- | --- | --- | --- | --- | --- |
| 2014 | 0.355642 | 0.363271 | 0.007629 | 0.193185 | 0.192055 |
| 2015 | 0.459810 | 0.476083 | 0.016273 | 0.233893 | 0.231998 |
| 2016 | 0.409380 | 0.407549 | -0.001831 | 0.208281 | 0.208539 |

The early-year gain did not persist in 2016. All three 2016 comparisons against risk-only (AP, recall and Brier) failed the improvement checks. The AP-difference interval spans zero, so this is not evidence that the added predictor is reliably harmful either; it is insufficient evidence to promote it.

### Frozen choice checked on 2016

AP and AUC measure ranking. Brier measures probability error (lower is better). Precision and recall use the fixed top-10% alert budget. Accuracy describes this alert decision, not a separately tuned 0.5 probability threshold.

| Model/rule | Weekly AP | Weekly AUC | Precision | Recall | Accuracy | Brier |
| --- | --- | --- | --- | --- | --- | --- |
| S0_risk_only | 0.409380 | 0.625030 | 0.449388 | 0.151174 | 0.688956 | 0.208281 |
| T_screened_l1000_a00 | 0.407549 | 0.623474 | 0.449346 | 0.151037 | 0.688956 | 0.208539 |
| C0_original8 | 0.407838 | 0.619171 | 0.447530 | 0.150487 | 0.688584 | 0.211652 |
| historical_sigma | 0.409380 | 0.625030 | 0.449388 | 0.151174 | 0.688956 | n/a |
| global_frequency | 0.300945 | 0.500000 | n/a | 0.000000 | 0.699199 | 0.210581 |
| never_event | 0.300945 | 0.500000 | n/a | 0.000000 | 0.699199 | 0.300945 |

Selected minus risk-only: AP **-0.001831**, Brier **+0.000258**. Selected minus original eight-feature model: AP **-0.000289**, Brier **-0.003113**.

Paired circular eight-week-block intervals (2,000 resamples) are conditional comparisons after prior exposure and model search.

| Selected minus | Metric | Mean weekly difference | 95% lower | 95% upper |
| --- | --- | --- | --- | --- |
| C0_original8 | average_precision | -0.000289 | -0.005218 | 0.004693 |
| C0_original8 | brier | -0.003113 | -0.008748 | 0.000498 |
| S0_risk_only | average_precision | -0.001831 | -0.013464 | 0.010135 |
| S0_risk_only | brier | 0.000258 | -0.001657 | 0.002727 |
| global_frequency | average_precision | 0.106605 | 0.073904 | 0.139986 |
| global_frequency | brier | -0.002042 | -0.008488 | 0.005258 |
| historical_sigma | average_precision | -0.001831 | -0.013464 | 0.010135 |
| historical_sigma | brier | n/a | n/a | n/a |

The paired AP interval against historical risk includes zero or lies below it. This study therefore does not establish superior ranking over the risk rule. The current default model is unchanged. No portfolio-policy rerun, profitable-return claim or new 2017 evaluation is part of this study.

### Selected fitted coefficients

These coefficients apply after training-fitted scaling. Shrinkage and correlated predictors affect their size; they are not causal effects.

| Year | Input | Scaled coefficient | Active | Iterations |
| --- | --- | --- | --- | --- |
| 2014 | log_sigma_20 | 0.114341 | True | 7 |
| 2014 | history_event_frequency_60 | 0.086295 | True | 7 |
| 2015 | log_sigma_20 | 0.045441 | True | 6 |
| 2015 | history_event_frequency_60 | 0.089618 | True | 6 |
| 2016 | log_sigma_20 | 0.126647 | True | 9 |
| 2016 | history_event_frequency_60 | 0.157498 | True | 9 |

### Evidence and closure

Run `sparse-20261103-v1`; source `6a68a71f663af1f1d4e2b8e4bb0e0a7a5023075c`. Both Spark/YARN applications succeeded. The three notebook code cells executed without errors. Original eight-feature and log-risk forecasts reproduced their frozen references with probability error <=1e-10 and identical alerts; all 3 final saved predictors reproduced in a fresh Spark application. Independent aggregate verification recomputed gates, choice, fit reuse, grid coverage, coefficients, cohort counts, maturity guards and export totals.

See [compact results](../evidence/downside-sparse/summary.json), [verification](../evidence/downside-sparse/aggregate-checks.json), [source checks](../evidence/downside-sparse/source-checks.json), [executed notebook](../notebooks/Downside_Sparse_Executed.ipynb), and [exact S3 evidence locations](../evidence/downside-sparse/data-locations.json). Full per-week aggregates, every fit and prediction/reference files remain archived in S3. Prepared inputs were reused; this is not the full raw-data coursework benchmark.

The reference EMR cluster terminated after successful completion. All three EC2 instances are terminated and all seven captured EBS volumes are absent. Main is unchanged. The full raw-pipeline/repeated resource benchmark, final combined notebook and remaining submission work are still separate deliverables.
