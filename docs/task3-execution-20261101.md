# Task 3: training, held-out evaluation and saved-model reproduction

Executed **1 November 2026**, on **daryl**. Task 3's Spark ML implementation, model selection, held-out evaluation, normalized research weights and fresh-session saved-model checks completed. Main and its README were unchanged. The result does **not** establish useful trading performance: the GDELT augmentation reduced held-out ranking quality in this fixed experiment, and the selected forests did not beat the simple ranking baselines.

## Fixed design and data boundary

The [evaluation plan](task3-evaluation-plan.md) and config/task3-plan.json were committed before any Task 3 test evaluation. Executed core source: `df9385351b5a2e043da9c78dd0ead23ba5377d3d`. Run: `task3-20261101-v2`; cluster: `j-02837611CLW2NNRYMH3H`, Sydney.

All inputs came from the completed Task 2 corpus-derived tables. No external prices, corporate-action adjustment factors, macro series or news were added. The input inventory pinned eight prepared objects by key, size and ETag, totalling 12,064,909 bytes; every application verified it.

Study A uses price/volume history. Study B compares matched price-only and context-plus-interaction inputs on exactly the same stock/week rows and labels. A and B have different coverage, so their scores cannot isolate a news effect. The target remains next-anchor open/current-anchor open log ratio minus the eligible-stock basket mean; outcomes have variable session counts and are source-price diagnostics, not total returns. Stock features end before the cutoff, GDELT retains the documented two-calendar-day availability proxy, and training/validation targets cannot cross their split boundaries.

| Table | Train rows/weeks | Validation rows/weeks | Test rows/weeks |
|---|---:|---:|---:|
| Study A | 66,082 / 137 | 25,720 / 52 | 25,531 / 51 |
| Study B | 9,782 / 20 | 25,720 / 52 | 12,980 / 26 |

Identifiers, dates, labels, future-price fields, basket diagnostics and review flags were excluded from predictor whitelists. Missing/nonfinite prepared predictors would fail the run rather than silently drop observations. No learned imputation was needed.

## Training and validation selection

Each fitted Spark ML PipelineModel contains VectorAssembler, a StandardScaler learned only from training, and the regressor. The frozen grid comprised ridge penalties 0.01/0.1 and forests with depth 3/5, 40 trees, minimum 50 observations per leaf, sqrt feature subsets and 0.8 row subsampling. Seed was 1234. Across three arms this produced twelve fits; training did not read test row data.

Primary selection used mean within-week Spearman on 2016 validation, with average ranks for ties. Every week receives equal weight. Ties use lower mean weekly MAE, then candidate ID. Each family winner was saved, followed by one overall winner per arm; there was no train-plus-validation refit.

| Arm | Overall winner frozen before test | Validation mean weekly Spearman |
|---|---|---:|
| a_price | a_price__forest_d5 | -0.01426 |
| b_price | b_price__forest_d3 | 0.00801 |
| b_context | b_context__forest_d5 | 0.02040 |

Selection and all six complete checkpoint directories were persisted by **01:44:39.121 UTC (09:44:39 Singapore time)**, before the separate test application started. Weak/negative validation scores, particularly Study A, already limited confidence in learned rankings. [Selection evidence](../evidence/task3/selection-20261101.json) includes all experiments, exact scaler parameters, coefficients/importances, model settings and locations.

The simple baselines are zero relative performance, momentum score relative_move_60_skip_5/11, and reversal score -relative_move_5. Their heuristic scaling is not learned calibration; MAE/RMSE comparisons retain this limitation. Constant zero scores have undefined Spearman, reported honestly.

## Held-out 2017 results

The separate test application evaluated only frozen family winners and the declared baselines. Overall selections were retained even when another family or baseline scored better on test. Error values below are in relative log source-price-ratio units.

| Arm | Model/baseline | Overall preselected? | Mean weekly Spearman | Pooled MAE | Pooled RMSE |
|---|---|---|---:|---:|---:|
| a_price | zero | — | undefined | 0.019976 | 0.029499 |
| a_price | momentum | — | 0.02377 | 0.021097 | 0.030663 |
| a_price | reversal | — | 0.01695 | 0.029361 | 0.042208 |
| a_price | a_price__ridge_001 | — | 0.02476 | 0.019971 | 0.029490 |
| a_price | a_price__forest_d5 | Yes | 0.01761 | 0.019977 | 0.029492 |
| b_price | zero | — | undefined | 0.019092 | 0.028016 |
| b_price | momentum | — | 0.05057 | 0.020055 | 0.029057 |
| b_price | reversal | — | 0.05520 | 0.027296 | 0.039104 |
| b_price | b_price__ridge_010 | — | 0.05263 | 0.019075 | 0.027997 |
| b_price | b_price__forest_d3 | Yes | 0.03031 | 0.019088 | 0.028017 |
| b_context | zero | — | undefined | 0.019092 | 0.028016 |
| b_context | momentum | — | 0.05057 | 0.020055 | 0.029057 |
| b_context | reversal | — | 0.05520 | 0.027296 | 0.039104 |
| b_context | b_context__ridge_010 | — | 0.02428 | 0.019087 | 0.028000 |
| b_context | b_context__forest_d5 | Yes | -0.01901 | 0.019250 | 0.028174 |

The longer-sample Study A selected forest scored 0.01761 against momentum's 0.02377. The matched Study B price-only forest scored 0.03031, below both momentum (0.05057) and reversal (0.05520). Thus these selected forests did not demonstrate ranking improvement over the simple baselines on the held-out sample. Zero-prediction error is also competitive; small error differences do not establish practical value.

In the primary matched linear comparison, event context/interactions changed mean weekly Spearman from **0.05263 to 0.02428**. The secondary forest comparison changed it from **0.03031 to -0.01901**. Both model families therefore performed worse with this event augmentation in the evaluated period. The linear pair used the same selected ridge penalty (0.1); forest depths differed because each arm used the same validation tuning budget, rather than a fixed common depth.

| Paired context-minus-price difference | Mean difference | Exploratory 95% block-bootstrap interval | Paired weeks |
|---|---:|---|---:|
| linear | -0.02834 | [-0.04557, -0.00807] | 26 |
| forest | -0.04932 | [-0.07817, -0.02123] | 26 |

Intervals use the prespecified circular moving-block bootstrap: four-week blocks, 2,000 replicates, seed 1234. Both are below zero in this experiment. They are conditional, exploratory intervals; they do not account for the full training/model-selection process or establish that broad news context is universally unhelpful. Only twenty event training weeks and twenty-six event test weeks were available.

Do not switch models or tune new interactions using these test results. The fixed experiment has consumed its holdout. [Evaluation evidence](../evidence/task3/evaluation-20261101.json) preserves all weekly metrics and sample sizes.

![Held-out ranking comparison](figures/task3-heldout-ranking.svg)

## Price flags and research weights

All seven Task 2 overnight flags remain in primary data, without external adjustment or automatic deletion. The prespecified diagnostic excluded whole outcome weeks crossing these dates. All flags occurred in 2013-2015, so it excluded **zero 2017 test weeks** and yielded unchanged test metrics. This is not evidence of robustness to corporate-action effects in training; their potential influence remains a limitation. No sensitivity refit was selected after observing test results.

For each arm's validation-selected overall model, the output gives equal positive weights to ceil(10% of eligible stocks) ranked highest by prediction and zero elsewhere. Score ties use stock-name order only for deterministic output, not as a predictor. All 51 Study A and 26 weeks in each Study B arm passed the positive-count and sum-to-one checks. These are normalized research-priority weights, not an optimized or demonstrated profitable portfolio.

## Reproduction and actual execution

Three distinct YARN Spark applications succeeded:

| Stage | Application |
|---|---|
| Train/validation selection | application_1793497047030_0001 |
| Frozen held-out evaluation | application_1793497047030_0002 |
| Fresh-session model reload | application_1793497047030_0003 |

The third application loaded all six complete pipelines from S3 without fitting. It matched prediction key multisets and reproduced predictions with **maximum absolute difference 0.0 for every checkpoint**, versus the declared tolerance 1e-10 + 1e-8 * abs(reference). Missing/incompatible models would fail visibly. [Reload evidence](../evidence/task3/reload-verification-20261101.json) records every model and row count.

The genuinely executed [Task 3 notebook](../notebooks/Task3_Models_Executed.ipynb) has four executed code cells and no cell errors. Complete logs are retained in S3; cells show bounded log tails. This is an executed Task 3 notebook, not the final combined Tasks 2-4 submission notebook.

The first attempt stopped at a missing NumPy import before any fit or test read; its notebook/logs and cancelled dependent step are preserved under task3-20261101-v1. NumPy 1.26.4 was then installed and verified on all three nodes. The fresh v2 run reused the unchanged modelling plan. Installer warnings concerned pre-existing unused pandas/matplotlib dependencies; financial tables stayed in Spark and no pandas processing was used. The [rerun guide](task3-runbook.md) and all-node bootstrap specify the required dependency.

## Runtime, resources and saved artifacts

The actual cluster followed EMR 7.10.0, one primary/two core m5.xlarge, no task/autoscaling, 30 GiB roots, one 200 GiB gp3 core data volume each at 3,000 IOPS/125 MiB/s, HDFS replication 2, and two two-core/6 GiB Spark executors. As in Task 2, actual inspection also found the primary's two default 32 GiB gp2 scratch volumes.

| Stage | Measured seconds |
|---|---:|
| Training/validation/checkpoint persistence | 93.53 |
| Held-out evaluation/output persistence | 81.71 |
| Fresh-session reload verification | 62.12 |
| Executed notebook wall time | 251.88 |

Elapsed script times include initialization; YARN reports provide authoritative application start/finish times. The original reload record's started_utc is populated near the end of verification, so use its YARN Start-Time for the boundary. Notebook execution ran **09:43:01–09:47:13 Singapore time**. Download/startup/dependency repair are separate. This is a single Task 3 execution, not the required median-of-three full raw-to-final-output benchmark.

Five-second host memory sampling recorded notebook-window peaks of **7.81 GiB primary**, **4.59 GiB core** and **4.80 GiB core**, with 50/50/51 samples. These include OS/services/monitoring and are lower-bound sampled peaks, not executor heaps. The same-cluster sample objects retain the first-attempt run ID; the summary filters them to the successful notebook interval.

HDFS fsck was healthy, with no missing/corrupt blocks. All **144 output files / 5,207,175 logical bytes** matched S3 names/sizes, representing 10,414,350 HDFS bytes at replication 2. [Artifact manifest](../evidence/task3/artifact-manifest-20261101.json) locates all six model directories, validation/test predictions and research-weight tables. Models and row-level outputs are private S3 artifacts, not raw datasets committed to Git.

Bucket: `quant-kings-corpus-043472819396-ap-southeast-2-an`.

- Models: `outputs/task3/task3-20261101-v2/training/models/`.
- Test predictions and weights: `outputs/task3/task3-20261101-v2/evaluation/`.
- Original execution records/notebook/logs: `evidence/task3/task3-20261101-v2/`.
- Launch, dependency retry and shutdown: `metadata/task3/`.

Compute termination was requested only after artifacts, reload checks, runtime evidence and final memory samples were saved. The cluster reached TERMINATED at **01:51:35.542 UTC (09:51:35 Singapore time)**. All three instances were terminated and all seven attached volumes were gone on verification. The completed run record preserves this state. Main remains unchanged.

Task 4 business analytics, the combined final notebook/fresh-session submission rerun, median-of-three end-to-end comparison, final report and team ZIP were completed later for the downside watchlist (`docs/combined-pipeline.md`); this Task 3 record does not cover them.
