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

Status: implemented; execution pending.
