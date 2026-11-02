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

Status: prepared; execution pending.
