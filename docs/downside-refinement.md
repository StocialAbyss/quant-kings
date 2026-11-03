# Downside logistic refinement

Registered 3 November 2026 before fitting. User authorised further work after the controlled benchmark found no ML advantage. This is a bounded exploratory feature experiment, not automatic tuning or promotion of the deployed/default prototype. Branch `daryl` only; main remains unchanged.

## Protocol

Reuse the exact frozen downside prepared table, 20-session / 5% closing-price loss target, chronological maturity purge, full forecast cohorts and 10% review budget. No external data or new 2017 evaluation. All years are already exposed development data; freezing choices within this run does not restore an independent holdout.

Keep logistic settings unchanged: scaled inputs, ridge 0.01, 100 iterations, tolerance 1e-8, no class reweighting or threshold optimisation. Compare original eight inputs with a training-fitted probability control using only log historical sigma. The control distinguishes probability calibration from improvements in stock ordering. Inspect its learned slope; positive slope preserves the historical-sigma ordering.

Test these features in this fixed order, adding exactly one to the current accepted input set:

| Stage | Added feature | Definition | Motivation |
|---|---|---|---|
| R1 | log_sigma_20 | ln(max(sigma_20, 1e-8)) | Allow a nonlinear response to historical risk |
| R2 | downside_sigma_ratio_20 | downside_deviation_20 / max(sigma_20, 1e-8) | Distinguish downside magnitude relative to dispersion; ratio is not a probability and may exceed one |
| R3 | trend_risk_interaction_20 | raw_move_20 × ln(max(sigma_20, 1e-8)) | Let the trend effect vary with historical risk |

Each stage fits train-through-2013/evaluate-2014 and train-through-2014/evaluate-2015. Accept only if mean weekly AP improves by at least 0.002, mean alert recall falls by no more than 0.002, mean weekly Brier does not worsen, and neither year's AP declines by more than 0.005. These are practical exploration gates, not statistical significance tests. Rejected features are removed before the next stage. Persist every decision and added feature before continuing.

After the three decisions, freeze the accepted feature set before any 2016 model evaluation. Fit only the selected candidate, original eight-feature model and risk-only probability control on train-through-2015/evaluate-2016; collapse duplicate selected/original fits. Maximum thirteen fits (ten early, two or three late). Do not evaluate rejected feature candidates on 2016 or choose a winner using 2016.

Report exact weekly/pooled AP, ROC-AUC, fixed-budget precision/recall, Brier, balanced and ordinary alert-decision accuracy, probability bins, training coefficients and paired eight-week-block intervals. Compare against the same five existing rules and the risk-only probability control. A conditional advantage requires higher AP and at least equal recall versus the strongest risk comparator, no worse Brier than global frequency, and a positive lower AP-difference interval bound. No profit claim follows from these checks.

## Execution and persistence

All stock-level work runs in distributed Spark on the reference EMR 7.10.0 configuration: one primary and two core m5.xlarge, 30 GiB roots, 200 GiB gp3 per core, HDFS replication 2 and two 2-core/6 GiB executors. Use saved prepared inputs. Automatically terminate compute; retain S3 evidence. This does not complete the full raw MapReduce/Hive/Spark or workload/resource benchmark.

Derived features are saved inside each full Spark pipeline using SQLTransformer, so fresh reloads accept the same raw prepared inputs. Verify every final model's probabilities and alerts in a new Spark application, original-model reproduction, input inventories, notebook execution, HDFS health, and resource cleanup. SQLTransformer implementation follows [Apache Spark documentation](https://spark.apache.org/docs/3.5.6/api/scala/org/apache/spark/ml/feature/SQLTransformer.html).

Status: executed; see results below.

## Executed refinement

- Run `refinement-20261103-v1`; source `1e27a1dc8f642af8475e7288d0e39e54d474814f`.
- Started 2026-11-03T03:34:40.566745+00:00; completed 2026-11-03T03:36:50.736741+00:00.
- 12 fits, unchanged cohorts/target/review budget; selected **R0_original8**.
- Feature selection frozen at 2026-11-03T03:36:23.022707+00:00 before all 2016 fits. No default model change.

## Sequential feature log

| Stage / added feature | Compared with | Early mean AP change | Early mean recall change | Early mean Brier change | Kept? |
|---|---|---:|---:|---:|---|
| R1_log_sigma / log_sigma_20 | R0_original8 | -0.001968 | -0.000664 | +0.000118 | no |
| R2_downside_asymmetry / downside_sigma_ratio_20 | R0_original8 | -0.001939 | -0.000669 | -0.000028 | no |
| R3_trend_risk / trend_risk_interaction_20 | R0_original8 | -0.001286 | -0.000887 | +0.000102 | no |

Every rejected feature was removed before the next candidate. Full checks and actual input lists are recorded in the decision evidence. The transforms add no new observations: they let a linear classifier express nonlinear relationships and interactions in the existing inputs. These early-year differences are development comparisons, not independent discoveries.

## Every evaluated strategy

| Year | Strategy | Weekly AP | Pooled AP | Alert precision | Event recall | Weekly ROC-AUC | Brier | Alert-decision accuracy |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 2014 | B1_log_sigma_only | 0.355642 | 0.273072 | 0.398458 | 0.155883 | 0.644233 | 0.193185 | 0.721007 |
| 2014 | R0_original8 | 0.354117 | 0.298228 | 0.389388 | 0.152531 | 0.633245 | 0.192041 | 0.719144 |
| 2014 | R1_log_sigma | 0.354036 | 0.298926 | 0.387249 | 0.151693 | 0.631776 | 0.191942 | 0.718711 |
| 2014 | R2_downside_asymmetry | 0.354533 | 0.300081 | 0.390672 | 0.153034 | 0.631061 | 0.191979 | 0.719404 |
| 2014 | R3_trend_risk | 0.354742 | 0.300022 | 0.387677 | 0.151861 | 0.630811 | 0.192093 | 0.718797 |
| 2014 | global_frequency | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.192002 | 0.741541 |
| 2014 | historical_sigma | 0.355642 | 0.273072 | 0.398458 | 0.155883 | 0.644233 | n/a | 0.721007 |
| 2014 | history_frequency | 0.329488 | 0.289083 | 0.349336 | 0.136607 | 0.602527 | 0.218374 | 0.711086 |
| 2014 | never_event | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.258056 | 0.741541 |
| 2014 | recent_loss | 0.307212 | 0.261435 | 0.327335 | 0.128059 | 0.514307 | n/a | 0.706624 |
| 2015 | B1_log_sigma_only | 0.459810 | 0.451529 | 0.519745 | 0.150147 | 0.619638 | 0.233893 | 0.654698 |
| 2015 | R0_original8 | 0.454224 | 0.430706 | 0.522090 | 0.150761 | 0.600689 | 0.230279 | 0.655169 |
| 2015 | R1_log_sigma | 0.450369 | 0.430759 | 0.520170 | 0.150270 | 0.594780 | 0.230613 | 0.654784 |
| 2015 | R2_downside_asymmetry | 0.449930 | 0.430026 | 0.515499 | 0.148921 | 0.593929 | 0.230284 | 0.653841 |
| 2015 | R3_trend_risk | 0.451026 | 0.429242 | 0.518047 | 0.149657 | 0.597092 | 0.230432 | 0.654355 |
| 2015 | global_frequency | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.238174 | 0.650713 |
| 2015 | historical_sigma | 0.459810 | 0.451529 | 0.519745 | 0.150147 | 0.619638 | n/a | 0.654698 |
| 2015 | history_frequency | 0.456229 | 0.439940 | 0.524416 | 0.151497 | 0.601955 | 0.251139 | 0.655641 |
| 2015 | never_event | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.349285 | 0.650713 |
| 2015 | recent_loss | 0.392349 | 0.390878 | 0.443076 | 0.127944 | 0.509580 | n/a | 0.639230 |
| 2016 | B1_log_sigma_only | 0.409380 | 0.349769 | 0.449388 | 0.151174 | 0.625030 | 0.208281 | 0.688956 |
| 2016 | R0_original8 | 0.407838 | 0.350865 | 0.447530 | 0.150487 | 0.619171 | 0.211652 | 0.688584 |
| 2016 | global_frequency | 0.300945 | 0.300801 | n/a | 0.000000 | 0.500000 | 0.210581 | 0.699199 |
| 2016 | historical_sigma | 0.409380 | 0.349769 | 0.449388 | 0.151174 | 0.625030 | n/a | 0.688956 |
| 2016 | history_frequency | 0.375170 | 0.331814 | 0.404820 | 0.136070 | 0.599118 | 0.253165 | 0.679952 |
| 2016 | never_event | 0.300945 | 0.300801 | n/a | 0.000000 | 0.500000 | 0.300945 | 0.699199 |
| 2016 | recent_loss | 0.333714 | 0.363536 | 0.355801 | 0.119594 | 0.506521 | n/a | 0.670040 |

All 2016 comparisons use 24,212 realised rows / 7,283 loss events across 49 evaluable weeks. Alerts were chosen from 26,220 cutoff forecasts before outcome availability filtering. Global and never-event controls issue no alerts. Rejected candidate models were not evaluated on 2016.

## Paired later-period differences

| Selected strategy minus | Weekly AP difference | Conditional 95% interval |
|---|---:|---|
| B1_log_sigma_only | -0.001542 | [-0.012185, +0.009394] |
| global_frequency | +0.106893 | [+0.073682, +0.141732] |
| historical_sigma | -0.001542 | [-0.012185, +0.009394] |
| history_frequency | +0.032669 | [+0.016401, +0.052352] |
| recent_loss | +0.074124 | [+0.044650, +0.107627] |

Circular eight-week blocks, 2,000 resamples. These conditional intervals do not account for the full history of searches on the exposed market years. No new 2017 or external validation was used.

## Assessment

| Check | Result |
|---|---|
| selected | R0_original8 |
| strongest_comparator | historical_sigma |
| beats_comparator_ap | False |
| recall_matches_comparator | False |
| brier_no_worse_than_global | False |
| positive_ap_interval | False |
| passes_all_checks | False |

Risk-only probability-control log-sigma coefficient (scaled): 0.25529238033856805. A positive coefficient preserves sigma ordering; a better Brier then reflects the fitted probability mapping rather than a new ranking signal.

The selected input list is `raw_move_5, raw_move_20, sigma_20, downside_deviation_20, drawdown_60, log_relative_volume_20, daily_range, history_event_frequency_60`. The default prototype remains the original model. Passing an exploration gate is not permission to claim profitability or independent generalisation. Ordinary accuracy is secondary: never predicting an event gives about 69.92% accuracy while missing every event.

The risk-only probability model has a 2016 Brier of 0.208281, compared with 0.211652 for the original and 0.210581 for the global-frequency control. Separate later-period probability-error changes from changes in stock ordering over historical_sigma. The per-year table must support any broader comparison; further expansion needs a new hypothesis rather than post-result acceptance of a rejected feature.

## Persistence and execution

- Original eight-feature refit maximum probability difference versus the prior pilot: 4.39648317751562e-14.
- Complete final pipelines include all engineered transforms, fitted scaling and classifier. The fresh Spark application reloads each from raw prepared inputs and compares probabilities and alerts.

[Development aggregates](../evidence/downside-refinement/development.json), [feature decisions](../evidence/downside-refinement/feature-decisions.json), [early selection](../evidence/downside-refinement/early-selection.json), [fresh reload](../evidence/downside-refinement/reload.json), [runtime](../evidence/downside-refinement/runtime.json), [verification](../evidence/downside-refinement/verification.json), [cleanup](../evidence/downside-refinement/cleanup.json), [manifest](../evidence/downside-refinement/artifact-manifest.json), and [executed notebook](../notebooks/Downside_Refinement_Executed.ipynb). Full weekly evidence and prediction/model files remain under the recorded S3 run prefixes.

This model-development run does not complete the raw-data Hadoop Streaming/Hive/Spark runtime benchmark, repeated resource comparison or workload-growth experiment.


## Verified closure

- Source CI passed 77 checks; feature decisions, fit chronology, cohort/confusion counts and saved artifact inventory independently verified.
- Both YARN applications succeeded. All 2 final pipelines reproduced probabilities and alerts exactly; executed notebook has three code cells without errors.
- HDFS healthy, replication 2; 134 exported files / 5632092 logical bytes reconciled to S3.
- Cluster `j-02675042IZGBRO3NM4ML` terminated at 2026-11-03T03:39:08.291000+00:00. All captured instances and volumes removed; checked 2026-11-03T03:40:38.379509+00:00.


The risk-only control has worse Brier than the original in both earlier years. Its favourable 2016 probability error therefore does not establish general superiority.
