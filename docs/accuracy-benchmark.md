# Downside model accuracy benchmark

Registered 3 November 2026 before fitting. The user selected **model accuracy first**, rather than the full coursework raw-data/runtime/resource benchmark. Work remains on `daryl`; main, the original prototype and earlier experiments are preserved.

## Fixed scope

Reuse the immutable downside prepared table. Keep the existing target: at least one closing price <= 95% of the hypothetical entry-session opening price within twenty consecutive observed sessions, including entry-session close. Feature histories and matured event-frequency observations precede each cutoff. Preserve missing-horizon censoring and training label-end purging. Do not evaluate 2017 again.

Compare the original four configurations: eight-feature logistic regression; eight-feature depth-2 GBT, 30 iterations; eight-feature 60-tree depth-3 random forest; fourteen-feature depth-2 GBT, 30 iterations. Feature lists and all hyperparameters are unchanged. Refit each at seeds **1234, 2026 and 3407**, using identical hash partitioning and ticker/date order. Logistic regression has no random seed setting, so its three fits assess numerical/refit repeatability. Across the three chronological folds this is **36 fits**, enforced in code.

At no additional fitting cost, also evaluate one equal-probability three-seed ensemble per configuration. Round the mean event probability to twelve decimal places for stable numerical tie resolution across shuffle orders. Form all means on identical cutoff-eligible names; a missing/duplicated member key is an error. Select top-10% alerts before future-outcome filtering, exactly as in the pilot.

Global-frequency and never-event controls issue no differentiating alerts. Rank-based comparisons are historical stock-specific event frequency, historical price variability and recent losses. Freeze all definitions; do not change the loss threshold or horizon after seeing results.

## Selection and goals

Use train-through-2013/evaluate-2014, train-through-2014/evaluate-2015, then train-through-2015/evaluate-2016. Keep the exact pilot cohorts: 23,083/5,966, 23,339/8,152 and 24,212/7,283 evaluated rows/events respectively. Cutoff forecast counts remain 25,061, 25,342 and 26,220. A new fit must not acquire a different label or availability cohort.

After the first two folds and before any 2016 model scoring, select among eight strategies: each configuration's **seed-1234 model** and its **mean-three ensemble**. Highest mean 2014/2015 weekly AP wins, then mean alert recall and ID. Other individual seeds describe stability and are not eligible for post-result seed selection. Also select the primary heuristic using those early folds. Save the selection with a timestamp before the 2016 phase.

Report all 2016 results for transparency, but a better 2016 alternative is exploratory and cannot silently replace the early-selected winner. Seeds and refits are not independent market samples, and the already-exposed 2016 period is not restored to an untouched holdout.

Primary metric: mean weekly non-interpolated average precision. Also report pooled AP, ROC-AUC, alert precision/recall, Brier, balanced accuracy, confusion counts and ordinary accuracy at the fixed review budget. Report each configuration's median, range and standard deviation across seeds. Ordinary accuracy alone is not success: the never-event rule already has about 69.9% accuracy in 2016 while missing every event.

The **early-selected strategy** is ready for limited exploratory tuning only if its 2016 AP exceeds the strongest heuristic, alert recall at least matches that heuristic, Brier is no worse than the global-frequency baseline, the paired AP-difference interval has a positive lower bound, and AP beats the strongest heuristic in at least two folds. Use circular eight-week blocks and 2,000 resamples, seed 1234. Intervals remain conditional comparisons, not correction for the wider search history.

## Reproducibility and resources

First reproduce the original frozen pilot PipelineModel against its saved 2016 probability/alert references. Save all twelve newly fitted 2016 pipelines, the four ensemble rules and cutoff references. In a second Spark application reload all twelve pipelines and reconstruct all four ensembles; probabilities must agree within 1e-10 and selected alerts exactly. Record any refit difference from the old pilot separately from saved-model reproduction.

Use the same reference resources: EMR 7.10.0; one primary and two core m5.xlarge; 30 GiB roots; one 200 GiB gp3 per core, 3,000 IOPS/125 MiB/s; HDFS replication 2; two executors with two cores and 6 GiB heap; no task nodes/autoscaling. Record actual primary scratch storage. Preserve evidence and automatically terminate compute after completion or failure.

Stage timings here start from saved prepared data and cover model fitting, scoring and comparisons. They do **not** satisfy the coursework's raw MapReduce/Hive/Spark benchmark, its input-growth test or its resource comparison. That work remains separate.

Status: implemented; execution pending.
