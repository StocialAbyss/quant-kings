# Sequential model improvement approaches

Registered 2 November 2026 at 13:56:52 UTC (21:56:52 Singapore), before new fits. Work remains on `daryl`; main and earlier experiments are preserved. Corpus-only inputs, the existing weekly relative-price target, fixed chronological cohorts and existing model hyperparameters are retained. No 2017 evaluation.

## Sequence and stopping rule

| Stage | Approach | Fixed experiment |
|---|---|---|
| A1 | Smaller feature sets | Four predefined 3-6 feature sets, logistic regression and depth-2 boosted trees. Select using mean 2014/2015 balanced accuracy, then IC and ID. Compare selected 2016 version with both 20-feature controls and simple baselines. |
| A2 | Diagnose fit | For the A1 winner, chronological 33%, 66%, 100% training-history learning curves on the 2015 fold; compare training and validation accuracy, balanced accuracy, AUC and ranking. Full fit is reused. Diagnosis is not itself a new predictive candidate. |
| A3 | Recent training | Same A1 features and learner; compare rolling 12- and 24-month annual training windows. Choose window on 2014/2015, then fit/evaluate selected 2016 variant. Reuse identical expanding fits instead of repeating them. |
| A4 | Targeted interactions | Add each of three scalar interactions separately to the A1 winner: trend20 x centered historical range60, trend5 x volume persistence, and trend55 x intraday20. Choose on 2014/2015, evaluate selected 2016 version. No interactions are stacked. |
| A5 | Baseline blend | Choose underlying A1/A3/A4 model using 2014/2015. Blend its centered within-week percentile ranks with reversal20 ranks using model weights .10/.25/.50/.75; select weight on 2014/2015. Evaluate selected 2016 blend plus rank-only reversal and rank-only model controls. |

After each predictive stage, stop if the selected candidate has greater 2016 mean weekly balanced accuracy and Spearman than raw reversal20, improves balanced accuracy over reversal20 in at least two of three folds, and has a strictly positive lower bound on the paired 2016 balanced-accuracy difference interval. Blend candidates must also outperform the rank-only reversal control in 2016 balanced accuracy and IC. Intervals use circular four-week blocks, 2,000 resamples, seed 1234. These are conditional development comparisons, without adjustment for prior searches. Passing warrants limited exploratory tuning; it is not independent confirmation or proof of profitability.

If no stage passes, finish all five stages and stop this finite protocol. Maximum **37 fitted pipelines**: A1 up to 23, A2 two extra prefixes, A3 up to five (identical training windows are reused), A4 seven. A5 requires no new fitting. Fit budget is enforced in code. Skipped stages after an early stop are explicitly recorded. No automatic hyperparameter search occurs here.

## Feature sets and timing

- `small3`: relative_move_20, log_relative_volume_20, daily_range.
- `raw6`: original 5/20/60/60-skip-5 relative moves, relative volume and daily range.
- `rank6`: within-week centered percentile ranks of those six originals.
- `compact6`: relative_move_5, relative_move_20, relative_move_60_skip_5, overnight_log_move_20, intraday_log_move_20, range_position_60.

The compact set is informed by earlier exploratory feature experiments; it is not a new independent hypothesis. All feature histories precede the cutoff. Rankings use all cutoff-eligible names before future-label filtering. Training includes only rows whose label end date is strictly before the validation year; rolling windows also bound anchor dates. Prefix learning curves require label end dates on or before the historical prefix cutoff. All stocks for a week remain together.

A5 combines **ranking scores**, not calibrated probabilities. Its class decision uses past direction times the blended score, with a zero threshold. Brier scores are therefore unavailable for blends. Rank-only reversal is an explicit control because ranking and centering can change classification decisions even when stock order is unchanged. Preserve the raw reversal20 control as well. Blend inference requires the saved underlying PipelineModel, frozen blend-rule JSON and the supplied cross-sectional scoring helper.

## Runtime and evidence

Use the issued reference resources: EMR 7.10.0, one primary and two core m5.xlarge, 30 GiB roots, 200 GiB gp3 per core (3,000 IOPS, 125 MiB/s), HDFS replication 2, two executors with two cores and 6 GiB heap, no task nodes or autoscaling. Reuse immutable Task 2 S3 outputs; financial processing remains distributed Spark. This is a development experiment, separate from the required full-project benchmark.

Record every candidate, feature list, fit time, training cohort, validation metric and stage decision. Save stage snapshots to S3. Persist complete pipelines and cutoff prediction references, then check selected models and any blend in a fresh Spark application. Preserve the executed notebook and runtime evidence. Automatically terminate the cluster on completion or failure.

Status: completed; see executed results below.

## Executed sequential results

- Source commit: `81f798e214b083412a4401061ab09ce08f48005a`; run `approaches-20261102-v1`.
- Development started 2026-11-02T14:17:29.156401+00:00; completed 2026-11-02T14:26:42.340043+00:00.
- Fits: 34 of at most 37. Stages not run: none.
- Candidate and setting selection uses 2014/2015 only; 2016 is never used to select the displayed winner. Earlier exploratory searches already exposed 2016/2017, so these remain development results.

| Stage / control | Selected model | 2016 accuracy | Balanced accuracy | Spearman | AUC | Brier | Gate |
|---|---|---:|---:|---:|---:|---:|---|
| control | reversal20 | 0.510342 | 0.509729 | 0.035934 | 0.515688 | n/a | reference |
| control | A1_reference20_logistic | 0.494207 | 0.494502 | -0.016091 | 0.491293 | 0.250292 | reference |
| control | A1_reference20_boost | 0.497201 | 0.496605 | -0.005989 | 0.495694 | 0.250532 | reference |
| A1 | A1_rank6_boost | 0.494401 | 0.494189 | -0.007720 | 0.493910 | 0.250434 | failed |
| A2 | diagnostic only | n/a | n/a | n/a | n/a | n/a | not a predictive candidate |
| A3 | A3_rolling24 | 0.497784 | 0.498659 | -0.010004 | 0.498745 | 0.250327 | failed |
| A4 | A4_trend55_intraday20 | 0.494207 | 0.494771 | -0.009242 | 0.493646 | 0.250366 | failed |
| A5 | A5_weight75 | 0.496462 | 0.496487 | 0.000732 | 0.497697 | n/a | failed |

### A1: Smaller feature sets

- Started 2026-11-02T14:18:34.606339+00:00; completed 2026-11-02T14:22:16.167741+00:00.
- Selected using early folds: `A1_rank6_boost`.
- 2016 balanced-accuracy difference versus reversal20: -0.015540, conditional 95% interval [-0.033449, +0.004057]. Positive folds versus reversal20: 1/3.
- Early-stop gate: **failed**.

| Candidate | 2014 balanced accuracy | 2015 balanced accuracy | Early-fold mean | 2014 IC | 2015 IC |
|---|---:|---:|---:|---:|---:|
| A1_compact6_boost | 0.499839 | 0.497633 | 0.498736 | 0.002414 | 0.015274 |
| A1_compact6_logistic | 0.498218 | 0.496137 | 0.497177 | -0.001545 | 0.022455 |
| A1_rank6_boost | 0.496393 | 0.501501 | 0.498947 | -0.006397 | -0.001131 |
| A1_rank6_logistic | 0.492301 | 0.495454 | 0.493878 | -0.007479 | -0.004275 |
| A1_raw6_boost | 0.497019 | 0.498896 | 0.497957 | -0.005533 | 0.001099 |
| A1_raw6_logistic | 0.499270 | 0.496832 | 0.498051 | -0.005880 | 0.012443 |
| A1_reference20_boost | 0.497992 | 0.499488 | 0.498740 | 0.002569 | 0.000471 |
| A1_reference20_logistic | 0.495034 | 0.487315 | 0.491174 | -0.008232 | -0.021147 |
| A1_small3_boost | 0.503781 | 0.492553 | 0.498167 | 0.001385 | -0.012581 |
| A1_small3_logistic | 0.500864 | 0.494125 | 0.497495 | 0.002317 | -0.017165 |

### A2: Training and validation diagnostics

- Started 2026-11-02T14:22:23.935296+00:00; completed 2026-11-02T14:22:58.450959+00:00.

| Historical prefix | Training rows | Train accuracy | Validation accuracy | Train balanced accuracy | Validation balanced accuracy | Train AUC | Validation AUC |
|---|---:|---:|---:|---:|---:|---:|---:|
| 33% | 12818 | 0.538384 | 0.510849 | 0.537887 | 0.510655 | 0.561851 | 0.511986 |
| 66% | 26314 | 0.532568 | 0.501630 | 0.530791 | 0.500928 | 0.546148 | 0.498016 |
| 100% | 40755 | 0.525310 | 0.502033 | 0.525063 | 0.501501 | 0.535116 | 0.502164 |

Full-history training minus validation AUC gap: +0.032952. Training results describe in-sample fit; they are not prediction evidence. Learning curves diagnose this selected learner and do not identify whether other model classes could learn a useful signal. No settings were changed after this diagnostic.


### A3: Rolling training windows

- Started 2026-11-02T14:23:05.400980+00:00; completed 2026-11-02T14:23:41.864373+00:00.
- Selected using early folds: `A3_rolling24`.
- 2016 balanced-accuracy difference versus reversal20: -0.011070, conditional 95% interval [-0.027206, +0.004518]. Positive folds versus reversal20: 1/3.
- Early-stop gate: **failed**.

| Candidate | 2014 balanced accuracy | 2015 balanced accuracy | Early-fold mean | 2014 IC | 2015 IC |
|---|---:|---:|---:|---:|---:|
| A3_rolling12 | 0.496393 | 0.491316 | 0.493855 | -0.006397 | -0.017408 |
| A3_rolling24 | 0.496393 | 0.501501 | 0.498947 | -0.006397 | -0.001131 |

Identical rolling and expanding training cohorts reused the saved model. Actual window training row counts and reused sources are retained in the evidence. Prediction cohorts are unchanged.


### A4: Targeted interactions

- Started 2026-11-02T14:23:49.938994+00:00; completed 2026-11-02T14:25:02.571038+00:00.
- Selected using early folds: `A4_trend55_intraday20`.
- 2016 balanced-accuracy difference versus reversal20: -0.014958, conditional 95% interval [-0.032120, +0.000920]. Positive folds versus reversal20: 1/3.
- Early-stop gate: **failed**.

| Candidate | 2014 balanced accuracy | 2015 balanced accuracy | Early-fold mean | 2014 IC | 2015 IC |
|---|---:|---:|---:|---:|---:|
| A4_trend20_range60 | 0.494827 | 0.500793 | 0.497810 | -0.006516 | 0.002147 |
| A4_trend55_intraday20 | 0.495249 | 0.508128 | 0.501688 | -0.009014 | 0.010832 |
| A4_trend5_volume_persistence | 0.496283 | 0.503209 | 0.499746 | -0.003040 | 0.002358 |

### A5: Blend with reversal baseline

- Started 2026-11-02T14:25:11.537738+00:00; completed 2026-11-02T14:26:22.309980+00:00.
- Selected using early folds: `A5_weight75`.
- 2016 balanced-accuracy difference versus reversal20: -0.013242, conditional 95% interval [-0.026513, -0.000161]. Positive folds versus reversal20: 1/3.
- Early-stop gate: **failed**.

| Candidate | 2014 balanced accuracy | 2015 balanced accuracy | Early-fold mean | 2014 IC | 2015 IC |
|---|---:|---:|---:|---:|---:|
| A5_weight0 | 0.508120 | 0.494893 | 0.501506 | 0.011307 | -0.001333 |
| A5_weight10 | 0.507134 | 0.492799 | 0.499966 | 0.010801 | -0.000381 |
| A5_weight100 | 0.496199 | 0.506511 | 0.501355 | -0.009014 | 0.010832 |
| A5_weight25 | 0.505875 | 0.494680 | 0.500278 | 0.009522 | 0.000514 |
| A5_weight50 | 0.503397 | 0.498096 | 0.500746 | 0.004183 | 0.004241 |
| A5_weight75 | 0.498370 | 0.505519 | 0.501945 | -0.003882 | 0.009117 |

Underlying model: `A4_trend55_intraday20`; model rank weight 0.75. Blends use known-at-cutoff cross-sectional scores, not calibrated probabilities. Brier is unavailable.

| 2016 rank control | Accuracy | Balanced accuracy | Spearman |
|---|---:|---:|---:|
| A5_weight0 | 0.510264 | 0.509614 | 0.035934 |
| A5_weight100 | 0.495140 | 0.495051 | -0.009242 |

### Decision and evidence

**All five approaches completed; no selected candidate passed the stopping gate.** No fine-tuning was started and no default model was promoted.

Ordinary accuracy pools classification counts. Balanced accuracy, AUC and IC average weekly values. The class outcome is continuation/reversal of the recent five-session relative move; learners predict next-period relative outperformance and map probabilities using past direction. All model evaluation cohorts stay fixed. These results do not establish investment profits or independent out-of-sample confirmation.

[Development aggregates](../evidence/approaches/development.json), [fresh reload](../evidence/approaches/reload.json), [runtime](../evidence/approaches/runtime.json), [verification](../evidence/approaches/verification.json), [cleanup](../evidence/approaches/cleanup.json), [executed notebook](../notebooks/Sequential_Approaches_Executed.ipynb), [launch](../evidence/approaches/launch.json), and [artifact manifest](../evidence/approaches/artifact-manifest.json). Full weekly results, stage snapshots, every fitted pipeline and cutoff prediction references remain at the recorded S3 prefix.

## Execution closure

- [63 checks passed](https://github.com/StocialAbyss/quant-kings/actions/runs/41458630205), including early-fold-only selection, temporal label availability, cutoff rank scope and the stopping gate.
- All five approaches completed in order, with 34 actual fitted pipelines. Three identical rolling-window fits and the full learning-curve fit reused saved models. No candidate passed; none was promoted and no fine-tuning was started.
- Development application `application_1793628897174_0001` completed in 581.20 seconds; fresh reload application `application_1793628897174_0002` completed in 94.42 seconds. Both YARN applications succeeded. The executed notebook has three successful code cells and no error output.
- Five selected/control PipelineModels and the frozen rank-blend predictor reproduced all cutoff predictions in the fresh application. Maximum score error was 2.23e-16; class decisions were identical. The blend consists of the saved underlying PipelineModel plus [its frozen scoring rule](../evidence/approaches/blend-rule.json) and `approach_tools.blend`.
- HDFS was healthy with replication 2: 11,199,504 logical bytes and 22,399,008 replicated bytes. All 774 model/reference output files were exported and matched the S3 artifact inventory.
- Cluster `j-06592481UR3YX227I8PE` terminated at 2026-11-02T14:29:53.400Z (22:29:53 Singapore). All three instances and all seven recorded EBS volumes were removed, including the 30 GiB roots, 200 GiB core data volumes and primary scratch volumes. See [resource inventory](../evidence/approaches/resources.json) and [cleanup](../evidence/approaches/cleanup.json).
- Immutable input guards passed in both applications. The run reused Task 2 outputs and did not replace raw inputs, earlier experiments or default models. It is not the full-project timed benchmark.
- Top-decile and source-price diagnostics in the generic aggregate tables describe the realised evaluation cohort. They are not an executable portfolio simulation: actual cutoff holdings, unavailable prices, fees and dividends would require the separate portfolio-validation protocol. A5 feature ranks and prediction references do include all cutoff-eligible names before future-outcome filtering.
- The 33% learning-curve model scored better on the 2015 fold than the full-history fit. That observation remains a diagnostic result; it was not promoted or evaluated on 2016 after seeing the curve. Further searches would be additional exploratory experiments, not independent confirmation.
- [Source assets](../evidence/approaches/source-assets.json), [registry](../evidence/approaches/registry.json), [verification](../evidence/approaches/verification.json), [artifact manifest](../evidence/approaches/artifact-manifest.json), and [notebook status](../evidence/approaches/notebook-status.json).
