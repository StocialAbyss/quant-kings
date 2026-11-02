# Sequential feature experiments

Each experiment adds exactly one scalar predictor to a declared frozen reference feature set. Refit both reference and augmented models on the same rows, chronological folds, partition order, seeds and hyperparameters. Do not silently retain an unsuccessful feature or stack additions. Record feature registration, implementation commit, run start/end, feature availability, model metrics, matched differences and decision. Failed experiments remain in this log.

## F001 â€” positive-day fraction over 20 sessions

- Registered: 2026-11-02T07:41:21Z (15:41:21 Singapore).
- Feature: `positive_day_fraction_20`.
- Definition: number of strictly positive close-to-close changes among the latest 20 consecutive completed panel sessions, divided by 20. Flat changes are non-positive. Requires 21 closes; missing sessions invalidate the window. This measures raw stock-price consistency, not relative outperformance consistency.
- Availability: calculate through `history_date`, strictly earlier than `anchor_date`. No future prices, labels or external data enter the feature.
- Hypothesis: two stocks with similar cumulative movement can have different paths; repeated small positive changes may carry different continuation information from an isolated jump. This is a hypothesis, not an expected accuracy guarantee.
- Reference: the previously tested 20 enhanced price features; augmented set has exactly 21. No added feature rank or interaction in this experiment.
- Models: logistic regression (ridge .01, 100 iterations); boosted trees (depth 2, 30 iterations, step .1, minimum node 50, subsampling .8); seed 1234. Hyperparameters unchanged from the preceding run.
- Folds: train through 2013/evaluate 2014; train through 2014/evaluate 2015; train through 2015/evaluate 2016. Training labels must end inside the training year. Twelve fits in total, including six matched reference refits.
- Metrics: continuation/reversal accuracy and balanced accuracy; weekly AUC, Brier score, mean within-week Spearman and top-decile precision. Learners predict relative outperformance directly, then probabilities map to continuation according to the past five-session relative direction. Use identical realised cohorts for every comparison.
- Uncertainty: paired circular four-week block intervals, 2,000 resamples, seed 1234. Conditional development evidence only; repeated experimentation adds selection uncertainty. 2017 is already consumed and is not evaluated again.
- Comparison rule: report all folds and both model families. A positive 2016 accuracy difference alone is insufficient to promote a feature; consider ranking, calibration, earlier-fold consistency and intervals. No automatic promotion after one experiment.
- Runtime: reuse immutable Task 2 outputs in S3; financial processing in distributed Spark on the issued EMR reference configuration. Save all four 2016 pipelines and check prediction reproduction in a separate Spark application. Terminate compute after evidence collection.
- Status: completed; see executed results below. No automatic feature promotion.

## Queue â€” not added or tested

Path efficiency, overnight movement history, intraday movement history, historical range position and volume persistence. These were not included in F001. F002-F006 below now register their independent tests.

## F001 executed results

- Source commit: `df6aa70aa526ce112608f391897413aec7ee872e`.
- Run: `feature-F001-20261102-v1`.
- Started: 2026-11-02T07:53:51.100370+00:00; completed: 2026-11-02T07:56:31.358585+00:00.
- Fits completed: 12. Exactly one new predictor; reference refits use the same ordering and seed.
- The 2014, 2015 and 2016 evaluation rows match the frozen cohorts. No 2017 predictions were evaluated.
- Decision: **tested, not retained in the default feature set**. Small accuracy gains in 2014/2015 did not carry into 2016: both model families lost accuracy. The 2016 boosted-tree IC change was positive but its conditional interval crosses zero and the resulting IC is still negative. This does not establish a repeatable gain.

| Year | Model | Inputs | Accuracy | Balanced accuracy | Mean weekly AUC | Brier | Mean weekly Spearman | Top-decile precision |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 2014 | logistic_base20 | 20 | 0.496195 | 0.495034 | 0.493065 | 0.250959 | -0.008232 | 0.503235 |
| 2014 | logistic_plus_F001 | 21 | 0.496399 | 0.495206 | 0.493814 | 0.250963 | -0.007039 | 0.506044 |
| 2014 | boost_base20 | 20 | 0.499125 | 0.497992 | 0.500799 | 0.251422 | 0.002569 | 0.508428 |
| 2014 | boost_plus_F001 | 21 | 0.502462 | 0.501171 | 0.501012 | 0.251328 | 0.002625 | 0.506052 |
| 2014 | reversal20 | rule | 0.508525 | 0.507726 | 0.507495 | n/a | 0.011307 | 0.495948 |
| 2015 | logistic_base20 | 20 | 0.487742 | 0.487315 | 0.483785 | 0.250518 | -0.021147 | 0.491469 |
| 2015 | logistic_plus_F001 | 21 | 0.487823 | 0.487449 | 0.483948 | 0.250506 | -0.021067 | 0.489020 |
| 2015 | boost_base20 | 20 | 0.499255 | 0.499488 | 0.496796 | 0.250626 | 0.000471 | 0.489724 |
| 2015 | boost_plus_F001 | 21 | 0.500503 | 0.500517 | 0.497687 | 0.250518 | 0.001996 | 0.502513 |
| 2015 | reversal20 | rule | 0.495914 | 0.493343 | 0.495280 | n/a | -0.001333 | 0.491477 |
| 2016 | logistic_base20 | 20 | 0.494207 | 0.494502 | 0.491293 | 0.250292 | -0.016091 | 0.492308 |
| 2016 | logistic_plus_F001 | 21 | 0.493118 | 0.493995 | 0.492389 | 0.250311 | -0.016742 | 0.496923 |
| 2016 | boost_base20 | 20 | 0.497201 | 0.496605 | 0.495694 | 0.250532 | -0.005989 | 0.505385 |
| 2016 | boost_plus_F001 | 21 | 0.496073 | 0.495703 | 0.497332 | 0.250498 | -0.004661 | 0.506154 |
| 2016 | reversal20 | rule | 0.510342 | 0.509729 | 0.515688 | n/a | 0.035934 | 0.528077 |

### Matched changes: augmented minus reference

| Year | Model | Accuracy change (percentage points) | Mean weekly Spearman change | Conditional 95% interval for Spearman change |
|---|---|---:|---:|---|
| 2014 | logistic | +0.0203 | +0.001192 | [+0.000272, +0.002068] |
| 2014 | boost | +0.3337 | +0.000056 | [-0.005297, +0.005143] |
| 2015 | logistic | +0.0081 | +0.000080 | [-0.002018, +0.002007] |
| 2015 | boost | +0.1248 | +0.001526 | [-0.003437, +0.006597] |
| 2016 | logistic | -0.1089 | -0.000651 | [-0.004575, +0.002984] |
| 2016 | boost | -0.1128 | +0.001328 | [-0.004742, +0.007773] |

These intervals are conditional development comparisons. They do not adjust for the wider history of feature and model searches. Accuracy uses pooled classification counts; balanced accuracy and AUC average weekly values. These are continuation/reversal classification metrics after mapping the direct relative-outperformance probability using past direction.

Both reference models were refitted with deterministic hash partitioning by ticker and within-partition ticker/date sorting. Their values can differ from earlier saved runs, particularly for stochastic trees; use the matched controls above to assess F001. No transaction-cost or investment-profit claim is established by this feature ablation.

### Fit chronology

| Year | Variant | Fit started (UTC) | Evaluation completed (UTC) |
|---|---|---|---|
| 2014 | logistic_base20 | 2026-11-02T07:54:28.858868+00:00 | 2026-11-02T07:54:43.160384+00:00 |
| 2014 | logistic_plus_F001 | 2026-11-02T07:54:43.239591+00:00 | 2026-11-02T07:54:50.034322+00:00 |
| 2014 | boost_base20 | 2026-11-02T07:54:50.101729+00:00 | 2026-11-02T07:55:01.911616+00:00 |
| 2014 | boost_plus_F001 | 2026-11-02T07:55:01.971747+00:00 | 2026-11-02T07:55:10.998552+00:00 |
| 2015 | logistic_base20 | 2026-11-02T07:55:17.869730+00:00 | 2026-11-02T07:55:23.261529+00:00 |
| 2015 | logistic_plus_F001 | 2026-11-02T07:55:23.329332+00:00 | 2026-11-02T07:55:28.524087+00:00 |
| 2015 | boost_base20 | 2026-11-02T07:55:28.549859+00:00 | 2026-11-02T07:55:37.901497+00:00 |
| 2015 | boost_plus_F001 | 2026-11-02T07:55:37.966679+00:00 | 2026-11-02T07:55:46.654603+00:00 |
| 2016 | logistic_base20 | 2026-11-02T07:55:51.949399+00:00 | 2026-11-02T07:55:57.080122+00:00 |
| 2016 | logistic_plus_F001 | 2026-11-02T07:56:00.004322+00:00 | 2026-11-02T07:56:04.706111+00:00 |
| 2016 | boost_base20 | 2026-11-02T07:56:05.800456+00:00 | 2026-11-02T07:56:15.286428+00:00 |
| 2016 | boost_plus_F001 | 2026-11-02T07:56:16.661654+00:00 | 2026-11-02T07:56:25.478053+00:00 |

Machine-readable evidence: [development](../evidence/feature-ablation/F001-development.json), [reload](../evidence/feature-ablation/F001-reload.json), [runtime](../evidence/feature-ablation/F001-runtime.json), and [executed notebook](../notebooks/F001_Executed.ipynb). Complete weekly aggregates and model artifacts remain under the recorded S3 run prefix.

### Execution and resource closure

- Code checks: [55 tests passed](https://github.com/StocialAbyss/quant-kings/actions/runs/41408145509), including four F001 path, warmup, gap and future-mutation checks.
- Distributed development application: `application_1793605921531_0001`, 175.18 seconds; fresh reload application: `application_1793605921531_0002`, 69.39 seconds. Both YARN applications succeeded. This is a feature-development experiment, not the required full-project benchmark.
- All four complete 2016 pipelines reproduced scores within 2.23e-16 maximum absolute error. HDFS was healthy with replication 2, 926,715 logical bytes and 1,853,430 replicated bytes across 72 output files; models and references were saved to S3 before shutdown.
- Reference resources: EMR 7.10.0, one primary and two core m5.xlarge nodes, 30 GiB roots, 200 GiB gp3 per core, two executors with two cores and 6 GiB heap each. No task nodes or autoscaling. The primary also had two EMR-provisioned 32 GiB gp2 scratch volumes.
- Cluster `j-0270213CJ2XSM38PGE6` terminated at 2026-11-02T07:59:04.709Z (15:59:04 Singapore). All three instances were terminated and all seven attached EBS volumes were gone at the cleanup check. Source inputs and old experiments were preserved.
- Reproduction: use a new run ID, stage the immutable scripts recorded in [launch evidence](../evidence/feature-ablation/F001-launch.json), and run `execute_single_feature.py` followed by `collect_single_feature.py` with the same `--plan`, `--run-id` and `--source-commit`. The inherited `improvement-plan.json` supplies immutable input inventories and existing fold/feature definitions; the actual F001 model variants and fit budget are declared by `run_single_feature.py` and this log. Historical candidate/control fields in that inherited plan are not executed by F001.
- [Feature registry](../evidence/feature-ablation/feature-registry.json), [verification](../evidence/feature-ablation/F001-verification.json), [artifact manifest](../evidence/feature-ablation/F001-artifact-manifest.json) and [cleanup](../evidence/feature-ablation/F001-cleanup.json).

## F002-F006: registered independent additions

Registered 2 November 2026 at 12:30:48 UTC (20:30:48 Singapore), before execution or results. Status: implementation prepared; execution pending.

| ID | Added scalar | Definition | Why test it? |
|---|---|---|---|
| F002 | `path_efficiency_20` | Net 20-session close log move / sum of absolute daily close log moves; zero for a flat path | Separate steady from choppy paths |
| F003 | `overnight_log_move_20` | Sum of 20 completed-session log(open / previous close) | Isolate overnight movement history |
| F004 | `intraday_log_move_20` | Sum of 20 completed-session log(close / open) | Isolate sustained daytime movement |
| F005 | `range_position_60` | Position of latest close between the minimum low and maximum high over 60 sessions; .5 for zero range | Describe the stock's historical range position |
| F006 | `log_volume_persistence_5_20` | Log(mean volume over 5 sessions / mean volume over 20 sessions) | Separate persistent volume from a one-day spike |

Each test is reference 20 inputs versus reference plus exactly one scalar (21 inputs). F001 is excluded. Features are not stacked. Reference fits are shared within each year and model family; all models have identical cohorts, stable hash partitioning and sorting, seed 1234 and the existing fixed hyperparameters. Two model families, three chronological folds, six reference fits and thirty candidate fits: **36 fits**, with twelve saved 2016 pipelines and a fresh Spark reload. The five columns may be materialised together for efficiency, but the assembler whitelist admits only one new scalar per candidate.

All feature histories end at `history_date < anchor_date`; gaps invalidate windows. Twenty-session additions use a common guard requiring twenty consecutive close changes (21 closes); F005 requires 60 consecutive completed sessions. No new source data, external sector labels or verified adjustment assumptions are introduced. The overnight/daytime decomposition uses the source OHLC values, whose adjustment limitations remain documented.

**Predeclared tuning gate:** a candidate must exceed the 2016 reversal20 baseline on both mean weekly balanced accuracy and mean weekly Spearman, and improve balanced accuracy over its matched reference in at least two of the three folds. Passing this gate warrants bounded tuning as exploratory development; it does not demonstrate generalisation or profitable investment performance. Report ordinary accuracy, balanced accuracy, AUC, Brier, shortlist precision and paired four-week block intervals for every feature and fold. Do not choose a new metric or threshold after seeing results. If no candidate passes, preserve the evidence and stop this batch rather than run an open-ended paid search.

The reused 2016 validation and already-consumed 2017 test prevent a new independent confirmation claim. Do not evaluate 2017 again. This is a targeted development run; it does not replace the required full-project benchmark. Use the same issued EMR resources and automatic termination on completion/failure.
