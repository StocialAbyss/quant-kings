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

Stage timings here start from saved prepared data and cover model fitting, scoring and comparisons. They do **not** satisfy the coursework's raw MapReduce/Hive/Spark benchmark, its input-growth test or its resource comparison. Those were measured later in the combined pipeline (`docs/combined-pipeline.md`).

Status: executed; see results below.

## Executed accuracy benchmark

- Source commit: `4fbe850c67e6d9d50d98262f7da7afd3aaf8239e`; run `accuracy-20261103-v1`.
- Started 2026-11-03T01:31:30.221797+00:00; completed 2026-11-03T01:38:06.952647+00:00.
- 36 fixed fits; three seeds, four configurations, three chronological folds. Four equal-probability three-seed ensembles per fold require no extra fitting.
- Early-selected strategy: **D1_logistic8_mean3**; selected heuristic: **historical_sigma**. Selection was frozen at 2026-11-03T01:35:54.961339+00:00, before 2016 fitting.
- Readiness for bounded exploratory tuning: **not established**. The original default prototype remains unchanged.

## 2016 results on identical labels and cutoff review budget

| Model / rule | Mean weekly AP | Pooled AP | Alert precision | Event recall | Weekly ROC-AUC | Brier | Alert-decision accuracy |
|---|---:|---:|---:|---:|---:|---:|---:|
| global_frequency | 0.300945 | 0.300801 | n/a | 0.000000 | 0.500000 | 0.210581 | 0.699199 |
| never_event | 0.300945 | 0.300801 | n/a | 0.000000 | 0.500000 | 0.300945 | 0.699199 |
| history_frequency | 0.375170 | 0.331814 | 0.404820 | 0.136070 | 0.599118 | 0.253165 | 0.679952 |
| historical_sigma | 0.409380 | 0.349769 | 0.449388 | 0.151174 | 0.625030 | n/a | 0.688956 |
| recent_loss | 0.333714 | 0.363536 | 0.355801 | 0.119594 | 0.506521 | n/a | 0.670040 |
| D1_logistic8_mean3 **selected** | 0.407838 | 0.350865 | 0.447530 | 0.150487 | 0.619171 | 0.211652 | 0.688584 |
| D1_logistic8_seed1234 | 0.407838 | 0.350865 | 0.447530 | 0.150487 | 0.619171 | 0.211652 | 0.688584 |
| D1_logistic8_seed2026 | 0.407838 | 0.350865 | 0.447530 | 0.150487 | 0.619171 | 0.211652 | 0.688584 |
| D1_logistic8_seed3407 | 0.407838 | 0.350865 | 0.447530 | 0.150487 | 0.619171 | 0.211652 | 0.688584 |
| D2_boost8_mean3 | 0.396738 | 0.344576 | 0.436096 | 0.146643 | 0.610440 | 0.214224 | 0.686271 |
| D2_boost8_seed1234 | 0.393829 | 0.344966 | 0.440588 | 0.148153 | 0.609242 | 0.214106 | 0.687180 |
| D2_boost8_seed2026 | 0.392714 | 0.343526 | 0.432830 | 0.145544 | 0.609434 | 0.214741 | 0.685610 |
| D2_boost8_seed3407 | 0.395802 | 0.343894 | 0.439542 | 0.147741 | 0.609316 | 0.214391 | 0.686973 |
| D3_forest8_mean3 | 0.394748 | 0.347134 | 0.439363 | 0.147741 | 0.610123 | 0.209503 | 0.686932 |
| D3_forest8_seed1234 | 0.388559 | 0.343882 | 0.436505 | 0.146780 | 0.606999 | 0.209556 | 0.686354 |
| D3_forest8_seed2026 | 0.386793 | 0.344281 | 0.439951 | 0.147879 | 0.604325 | 0.209497 | 0.687056 |
| D3_forest8_seed3407 | 0.394437 | 0.347734 | 0.441176 | 0.148291 | 0.609199 | 0.209522 | 0.687304 |
| D4_boost14_mean3 | 0.393958 | 0.345167 | 0.436861 | 0.146780 | 0.611053 | 0.213870 | 0.686436 |
| D4_boost14_seed1234 | 0.391238 | 0.343518 | 0.432366 | 0.145270 | 0.607966 | 0.214110 | 0.685528 |
| D4_boost14_seed2026 | 0.392181 | 0.342910 | 0.433592 | 0.145682 | 0.609546 | 0.214552 | 0.685776 |
| D4_boost14_seed3407 | 0.393110 | 0.346188 | 0.435635 | 0.146368 | 0.610231 | 0.213692 | 0.686189 |

All models use the same 24,212 evaluated 2016 rows and 7,283 event outcomes over 49 weeks. There are 26,220 cutoff forecasts over 53 cutoffs. Alert selection precedes label availability filtering; the evidence retains cutoff alert counts and realised alert counts. Their difference is the number of unavailable alert outcomes. Global and never-event controls do not differentiate names and issue no alerts.

Mean weekly AP is the primary risk-ranking measure; ordinary accuracy is secondary. Median scores across seeds do not describe an independent test. An attractive non-selected 2016 row cannot silently become the selected model.

## Variation across training seeds

| Year | Configuration | Median AP | AP range | AP sample SD | Median alert precision | Median event recall | Median Brier | Median fit seconds |
|---|---|---:|---|---:|---:|---:|---:|---:|
| 2014 | D1_logistic8 | 0.354117 | [0.354117, 0.354117] | 0.000000 | 0.389388 | 0.152531 | 0.192041 | 2.176 |
| 2014 | D2_boost8 | 0.339307 | [0.334111, 0.339314] | 0.003002 | 0.366010 | 0.143312 | 0.193538 | 4.903 |
| 2014 | D3_forest8 | 0.343433 | [0.342786, 0.344247] | 0.000732 | 0.368421 | 0.144318 | 0.191353 | 1.100 |
| 2014 | D4_boost14 | 0.335318 | [0.333641, 0.338982] | 0.002732 | 0.372163 | 0.145659 | 0.193640 | 4.819 |
| 2015 | D1_logistic8 | 0.454224 | [0.454224, 0.454224] | 0.000000 | 0.522090 | 0.150761 | 0.230279 | 1.088 |
| 2015 | D2_boost8 | 0.441869 | [0.441317, 0.444042] | 0.001441 | 0.518676 | 0.149902 | 0.229954 | 5.445 |
| 2015 | D3_forest8 | 0.452510 | [0.442941, 0.460615] | 0.008847 | 0.530161 | 0.153091 | 0.235314 | 1.120 |
| 2015 | D4_boost14 | 0.442704 | [0.442038, 0.443178] | 0.000573 | 0.514675 | 0.148430 | 0.232320 | 5.646 |
| 2016 | D1_logistic8 | 0.407838 | [0.407838, 0.407838] | 0.000000 | 0.447530 | 0.150487 | 0.211652 | 1.107 |
| 2016 | D2_boost8 | 0.393829 | [0.392714, 0.395802] | 0.001564 | 0.439542 | 0.147741 | 0.214391 | 5.727 |
| 2016 | D3_forest8 | 0.388559 | [0.386793, 0.394437] | 0.004002 | 0.439951 | 0.147879 | 0.209522 | 1.378 |
| 2016 | D4_boost14 | 0.392181 | [0.391238, 0.393110] | 0.000936 | 0.433592 | 0.145682 | 0.214110 | 5.512 |

Seeds 1234, 2026 and 3407 vary the stochastic learners. Logistic has no seed parameter; its repeated fits assess numerical and refit stability. Ensemble probabilities are rounded to twelve decimals to stabilise ties. Each member must cover identical cutoff names. Fit seconds exclude scoring/evaluation and model export; total application timings include those operations. These timings start from prepared data and are not the coursework raw-pipeline benchmark.

## Selection before 2016

| Eligible strategy | 2014 weekly AP | 2015 weekly AP | Early mean AP | Early mean alert recall |
|---|---:|---:|---:|---:|
| D1_logistic8_seed1234 | 0.354117 | 0.454224 | 0.404170 | 0.151646 |
| D1_logistic8_mean3 | 0.354117 | 0.454224 | 0.404170 | 0.151646 |
| D2_boost8_seed1234 | 0.334111 | 0.441317 | 0.387714 | 0.145853 |
| D2_boost8_mean3 | 0.341481 | 0.443054 | 0.392268 | 0.147010 |
| D3_forest8_seed1234 | 0.344247 | 0.442941 | 0.393594 | 0.150109 |
| D3_forest8_mean3 | 0.348625 | 0.457948 | 0.403287 | 0.150123 |
| D4_boost14_seed1234 | 0.338982 | 0.443178 | 0.391080 | 0.147983 |
| D4_boost14_mean3 | 0.340357 | 0.444632 | 0.392494 | 0.148173 |

Only the predesignated seed-1234 single model and the equal three-seed ensemble of each configuration were eligible for selection. Seeds 2026 and 3407 were not individually eligible for a lucky-seed choice.

## Readiness checks and time-block uncertainty

| Check | Result |
|---|---|
| ap_beats_strongest_heuristic | not established |
| recall_matches_or_beats_heuristic | not established |
| brier_no_worse_than_global | not established |
| positive_paired_ap_interval | not established |
| folds_beating_strongest_heuristic_ap | 0 |
| ready_for_bounded_tuning | not established |

| Early-selected strategy minus baseline | AP difference | Conditional 95% interval | Weeks |
|---|---:|---|---:|
| D1_logistic8_mean3 minus global_frequency | +0.106893 | [+0.073682, +0.141732] | 49 |
| D1_logistic8_mean3 minus historical_sigma | -0.001542 | [-0.012185, +0.009394] | 49 |

The strongest observed 2016 heuristic is historical_sigma. Intervals use circular eight-week blocks and 2,000 resamples. They describe conditional comparisons on an already-exposed period and do not correct for all previous searches. Seeds do not add new market observations. No new 2017 evaluation was performed.

## Reproduction and artifacts

- Original frozen pilot model probability error: 0; alert changes: 0.
- Refit seed-1234 logistic maximum probability difference versus the original pilot: 2.220446049250313e-16. This is distinct from loading and reproducing a saved model.
- Twelve 2016 complete pipelines, four ensemble rules and all cutoff prediction references are retained. Fresh Spark reload checks cover every pipeline and ensemble.

[Development aggregates](../evidence/accuracy-benchmark/development.json), [frozen early selection](../evidence/accuracy-benchmark/early-selection.json), [fresh reload](../evidence/accuracy-benchmark/reload.json), [runtime](../evidence/accuracy-benchmark/runtime.json), [verification](../evidence/accuracy-benchmark/verification.json), [cleanup](../evidence/accuracy-benchmark/cleanup.json), [artifact manifest](../evidence/accuracy-benchmark/artifact-manifest.json), and [executed notebook](../notebooks/Accuracy_Benchmark_Executed.ipynb). Complete weekly results and per-fold snapshots remain under the recorded S3 run prefix.

**Scope:** this finished the requested model-accuracy benchmark. The full raw-data MapReduce/Hive/Spark benchmark, repeated resource comparison and workload-growth experiment were run later in the combined pipeline (`docs/combined-pipeline.md`). No default prototype was changed and no hyperparameter tuning was started.


## Interpretation

Repeating the fits reproduced the pilot result; it did not improve the best risk ranking. Logistic alert precision is 44.75% and event recall is 15.05%, compared with 44.94% and 15.12% for historical_sigma. None of the fitted 2016 candidates or ensembles exceeds historical_sigma on the registered primary metric. The AP-difference interval includes zero, so this does not establish an ML advantage or prove that the methods are equivalent.

The selected model identifies a higher-risk shortlist than an unprioritised list, but the simple historical-risk rule does so at least as well on these observations. Ordinary alert-decision accuracy is 68.86%; the no-event control reaches 69.92% by missing every event. Neither number establishes a profitable trading strategy. Additional tuning solely to obtain a favourable number on the same exposed years would weaken the evidence.


## Execution closure

- CI passed 73 checks. Independent aggregate verification recomputed selection, seed statistics, cohort and confusion counts, and verified the selection timestamp precedes all 2016 fits.
- Both Spark applications succeeded: `application_1793669320657_0001`, `application_1793669320657_0002`. All sixteen saved predictor/ensemble reload checks had zero probability error and zero alert changes; the executed notebook has three code cells and no errors.
- HDFS was healthy with replication 2. All 594 exported files (18179041 logical bytes) were reconciled with the complete S3 manifest.
- Cluster `j-0341762161EEJ628V10I` terminated at 2026-11-03T01:42:03.436000+00:00. All three instances were terminated and all seven captured EBS volumes were absent at 2026-11-03T01:42:32.187454+00:00. Saved S3 evidence and models remain available.
