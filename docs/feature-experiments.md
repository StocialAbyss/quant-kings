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

Registered 2 November 2026 at 12:30:48 UTC (20:30:48 Singapore), before execution or results. Status: completed; see executed results below.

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

## F002-F006 executed results

- Source commit: `0124f5cdd2f88d8075a516f6ba1c70eb0dfcfbfe`; run `feature-F002-F006-20261102-v1`.
- Development started 2026-11-02T12:46:57.346181+00:00; completed 2026-11-02T12:52:46.926849+00:00.
- 36 fits completed. Each addition is evaluated independently; the default inputs remain unchanged. No 2017 evaluation.

### Matched reference models and simple baseline

| Year | Model | Accuracy | Balanced accuracy | Spearman | AUC | Brier | Top-decile precision |
|---|---|---:|---:|---:|---:|---:|---:|
| 2014 | logistic_base20 | 0.496195 | 0.495034 | -0.008232 | 0.493065 | 0.250959 | 0.503235 |
| 2014 | boost_base20 | 0.499125 | 0.497992 | 0.002569 | 0.500799 | 0.251422 | 0.508428 |
| 2014 | reversal20 | 0.508525 | 0.507726 | 0.011307 | 0.507495 | n/a | 0.495948 |
| 2015 | logistic_base20 | 0.487742 | 0.487315 | -0.021147 | 0.483785 | 0.250518 | 0.491469 |
| 2015 | boost_base20 | 0.499255 | 0.499488 | 0.000471 | 0.496796 | 0.250626 | 0.489724 |
| 2015 | reversal20 | 0.495914 | 0.493343 | -0.001333 | 0.495280 | n/a | 0.491477 |
| 2016 | logistic_base20 | 0.494207 | 0.494502 | -0.016091 | 0.491293 | 0.250292 | 0.492308 |
| 2016 | boost_base20 | 0.497201 | 0.496605 | -0.005989 | 0.495694 | 0.250532 | 0.505385 |
| 2016 | reversal20 | 0.510342 | 0.509729 | 0.035934 | 0.515688 | n/a | 0.528077 |

### F002 - `path_efficiency_20`

- Registered 2026-11-02T12:30:48Z; first fit 2026-11-02T12:47:53.361307+00:00; last evaluation 2026-11-02T12:51:52.554601+00:00.
- Definition: Sum of 20 daily close log changes divided by sum of their absolute values; zero for a flat path.
- Decision: **tested; not retained in default set; tuning gate failed**.

| Year | Model | Accuracy | Change (percentage points) | Balanced accuracy | Spearman | IC change [conditional 95% interval] | AUC | Brier | Top-decile precision |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|
| 2014 | logistic | 0.496968 | +0.0773 | 0.495820 | -0.008524 | -0.000292 [-0.002092, +0.001442] | 0.493049 | 0.250927 | 0.502026 |
| 2014 | boost | 0.504903 | +0.5778 | 0.503459 | 0.002653 | +0.000083 [-0.009908, +0.009976] | 0.501431 | 0.251408 | 0.506403 |
| 2015 | logistic | 0.487984 | +0.0242 | 0.488048 | -0.020121 | +0.001026 [-0.002003, +0.003687] | 0.486215 | 0.250552 | 0.490236 |
| 2015 | boost | 0.498531 | -0.0725 | 0.498608 | -0.001366 | -0.001837 [-0.008490, +0.005033] | 0.495352 | 0.250698 | 0.505082 |
| 2016 | logistic | 0.492379 | -0.1827 | 0.492406 | -0.016032 | +0.000060 [-0.002857, +0.002763] | 0.490333 | 0.250301 | 0.494615 |
| 2016 | boost | 0.495918 | -0.1283 | 0.495564 | -0.003028 | +0.002961 [-0.001149, +0.007404] | 0.497237 | 0.250510 | 0.507692 |

### F003 - `overnight_log_move_20`

- Registered 2026-11-02T12:30:48Z; first fit 2026-11-02T12:48:00.830710+00:00; last evaluation 2026-11-02T12:52:03.801253+00:00.
- Definition: Sum of log(open / previous close) over 20 consecutive completed sessions.
- Decision: **tested; not retained in default set; tuning gate failed**.

| Year | Model | Accuracy | Change (percentage points) | Balanced accuracy | Spearman | IC change [conditional 95% interval] | AUC | Brier | Top-decile precision |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|
| 2014 | logistic | 0.496643 | +0.0448 | 0.495218 | -0.006697 | +0.001535 [-0.001076, +0.004131] | 0.493242 | 0.250929 | 0.505602 |
| 2014 | boost | 0.501974 | +0.2848 | 0.500460 | 0.002372 | -0.000197 [-0.005442, +0.005028] | 0.500866 | 0.251383 | 0.499917 |
| 2015 | logistic | 0.488990 | +0.1248 | 0.489160 | -0.017964 | +0.003183 [-0.003334, +0.010003] | 0.487358 | 0.250499 | 0.491829 |
| 2015 | boost | 0.496759 | -0.2496 | 0.497274 | -0.001834 | -0.002305 [-0.012982, +0.008590] | 0.499190 | 0.250567 | 0.510364 |
| 2016 | logistic | 0.495529 | +0.1322 | 0.494998 | -0.012617 | +0.003474 [-0.010605, +0.016774] | 0.492525 | 0.250328 | 0.486923 |
| 2016 | boost | 0.494557 | -0.2644 | 0.494773 | -0.010078 | -0.004089 [-0.015316, +0.006809] | 0.496245 | 0.250563 | 0.500000 |

### F004 - `intraday_log_move_20`

- Registered 2026-11-02T12:30:48Z; first fit 2026-11-02T12:48:07.214690+00:00; last evaluation 2026-11-02T12:52:14.545193+00:00.
- Definition: Sum of log(close / open) over 20 consecutive completed sessions.
- Decision: **tested; not retained in default set; tuning gate failed**.

| Year | Model | Accuracy | Change (percentage points) | Balanced accuracy | Spearman | IC change [conditional 95% interval] | AUC | Brier | Top-decile precision |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|
| 2014 | logistic | 0.496806 | +0.0610 | 0.495633 | -0.006621 | +0.001610 [-0.000756, +0.004046] | 0.493467 | 0.250991 | 0.504427 |
| 2014 | boost | 0.503845 | +0.4720 | 0.502895 | 0.003667 | +0.001097 [-0.006158, +0.008436] | 0.501823 | 0.251401 | 0.506369 |
| 2015 | logistic | 0.488225 | +0.0483 | 0.488025 | -0.020257 | +0.000890 [-0.001751, +0.003805] | 0.484208 | 0.250502 | 0.485842 |
| 2015 | boost | 0.497685 | -0.1570 | 0.497796 | -0.000675 | -0.001146 [-0.008058, +0.005427] | 0.496829 | 0.250616 | 0.505690 |
| 2016 | logistic | 0.496190 | +0.1983 | 0.496756 | -0.014485 | +0.001607 [-0.007496, +0.010323] | 0.494905 | 0.250303 | 0.491538 |
| 2016 | boost | 0.496345 | -0.0855 | 0.496555 | -0.001643 | +0.004346 [-0.011536, +0.021326] | 0.499094 | 0.250523 | 0.497692 |

### F005 - `range_position_60`

- Registered 2026-11-02T12:30:48Z; first fit 2026-11-02T12:48:13.377821+00:00; last evaluation 2026-11-02T12:52:24.549226+00:00.
- Definition: (Latest close - minimum low over 60 sessions) / (maximum high - minimum low); .5 for zero range.
- Decision: **tested; not retained in default set; tuning gate failed**.

| Year | Model | Accuracy | Change (percentage points) | Balanced accuracy | Spearman | IC change [conditional 95% interval] | AUC | Brier | Top-decile precision |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|
| 2014 | logistic | 0.498230 | +0.2035 | 0.497909 | -0.006354 | +0.001878 [-0.003175, +0.006879] | 0.496703 | 0.251044 | 0.503968 |
| 2014 | boost | 0.503642 | +0.4517 | 0.502395 | 0.011561 | +0.008992 [-0.001104, +0.018068] | 0.504926 | 0.251257 | 0.520183 |
| 2015 | logistic | 0.490157 | +0.2415 | 0.489180 | -0.015945 | +0.005202 [-0.001107, +0.012544] | 0.485391 | 0.250497 | 0.484658 |
| 2015 | boost | 0.501469 | +0.2214 | 0.500848 | 0.007258 | +0.006788 [-0.004724, +0.017561] | 0.502654 | 0.250539 | 0.520168 |
| 2016 | logistic | 0.495995 | +0.1788 | 0.496495 | -0.017483 | -0.001392 [-0.008384, +0.005820] | 0.492058 | 0.250368 | 0.496154 |
| 2016 | boost | 0.491874 | -0.5327 | 0.493023 | -0.009996 | -0.004008 [-0.014326, +0.006411] | 0.495503 | 0.250672 | 0.501538 |

### F006 - `log_volume_persistence_5_20`

- Registered 2026-11-02T12:30:48Z; first fit 2026-11-02T12:48:19.014325+00:00; last evaluation 2026-11-02T12:52:34.674380+00:00.
- Definition: Log(mean volume over 5 completed sessions / mean volume over 20 completed sessions).
- Decision: **tested; not retained in default set; tuning gate failed**.

| Year | Model | Accuracy | Change (percentage points) | Balanced accuracy | Spearman | IC change [conditional 95% interval] | AUC | Brier | Top-decile precision |
|---|---|---:|---:|---:|---:|---|---:|---:|---:|
| 2014 | logistic | 0.495422 | -0.0773 | 0.494289 | -0.008222 | +0.000009 [-0.000277, +0.000281] | 0.492963 | 0.250965 | 0.502876 |
| 2014 | boost | 0.498922 | -0.0203 | 0.497418 | -0.004382 | -0.006952 [-0.014540, -0.000494] | 0.497077 | 0.251607 | 0.496757 |
| 2015 | logistic | 0.490801 | +0.3059 | 0.490944 | -0.014474 | +0.006673 [+0.001189, +0.012710] | 0.488148 | 0.250468 | 0.496663 |
| 2015 | boost | 0.499416 | +0.0161 | 0.499680 | 0.005395 | +0.004924 [-0.002544, +0.013176] | 0.499317 | 0.250510 | 0.504490 |
| 2016 | logistic | 0.492885 | -0.1322 | 0.493945 | -0.014244 | +0.001848 [-0.007291, +0.009829] | 0.492112 | 0.250363 | 0.498462 |
| 2016 | boost | 0.496734 | -0.0467 | 0.497220 | 0.000346 | +0.006335 [-0.004577, +0.017501] | 0.498207 | 0.250434 | 0.507308 |

### Interpretation and evidence

Ordinary accuracy pools classification counts; balanced accuracy, AUC, IC and shortlist precision average weekly values. Every model uses the same realised rows and weeks. Block intervals condition on this experiment and do not correct for prior feature searches or test exposure. Small positive changes against a weak model are not sufficient to justify tuning: consult the predeclared baseline gate. Repeated development scores are not new independent confirmation. Price-only diagnostics are not verified investment returns.

The 20-feature reference models were refitted with identical ordering, seeds and hyperparameters. Earlier stochastic model values from a different run should not be used as the control. Feature inputs are whitelisted; unused new columns are not predictors. None of these candidates includes F001 or another addition.

[Development aggregates](../evidence/feature-ablation/F002-F006-development.json), [reload](../evidence/feature-ablation/F002-F006-reload.json), [runtime](../evidence/feature-ablation/F002-F006-runtime.json), [verification](../evidence/feature-ablation/F002-F006-verification.json), [cleanup](../evidence/feature-ablation/F002-F006-cleanup.json), and [executed notebook](../notebooks/F002_F006_Executed.ipynb). Complete weekly results and pipeline artifacts remain at the recorded S3 run prefix.

### F002-F006 execution closure

- [59 checks passed](https://github.com/StocialAbyss/quant-kings/actions/runs/41445787086), including known numerical paths, day/night decomposition, gap handling and future-price mutation checks for the new additions.
- All 36 fits completed. Both YARN applications succeeded: `application_1793623473340_0001` (372.59 seconds) and `application_1793623473340_0002` (111.03 seconds). All twelve complete 2016 pipelines reloaded in the second application with maximum score error 2.23e-16. The executed notebook has three successful code cells and no error output.
- HDFS was healthy with replication 2: 2,688,309 logical bytes, 5,376,618 replicated bytes, 216 exported output files. This development runtime does not substitute for the full-project raw-to-output benchmark.
- EMR reference resources were retained: emr-7.10.0, one primary and two core m5.xlarge nodes, 30 GiB roots, 200 GiB gp3 per core (3,000 IOPS, 125 MiB/s), two executors with two cores and 6 GiB heap, no task nodes or autoscaling. EMR also provisioned two 32 GiB gp2 primary scratch volumes.
- Cluster `j-0703511XZM996O6WJMF` terminated at 2026-11-02T12:56:16.479Z (20:56:16 Singapore). All three EC2 instances are terminated. All four EMR-recorded data/scratch volume IDs are absent, and no EBS volumes remain with this cluster's job-flow tag. Root volume IDs were no longer available in the post-termination instance mappings; the evidence reports that scope explicitly.
- [Launch](../evidence/feature-ablation/F002-F006-launch.json), [source assets](../evidence/feature-ablation/F002-F006-source-assets.json), [resources](../evidence/feature-ablation/F002-F006-resources.json), [artifact manifest](../evidence/feature-ablation/F002-F006-artifact-manifest.json), and the combined [feature registry](../evidence/feature-ablation/feature-registry.json).
- Reproduce using a new run ID, the immutable launch assets, `execute_feature_batch.py` and `collect_single_feature.py`, with the inherited `improvement-plan.json` input inventory. Actual F002-F006 variants, 36-fit budget and gate are declared in `run_feature_batch.py`; historical candidate fields in the inherited plan are not executed.
- Result: zero of ten new feature/model combinations passed the declared tuning gate. F003, F004 and F005 improved logistic balanced accuracy against its matched control in all three folds, but each still underperformed reversal20 on the 2016 gate. No feature was promoted and no hyperparameter tuning was performed.
