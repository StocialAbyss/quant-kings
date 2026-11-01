# Task 3: evaluation plan frozen before modelling

This plan is committed before any Task 3 test evaluation. It uses only the existing Task 2 price/GDELT corpus. Machine-readable definitions are in config/task3-plan.json; code on daryl does not change main.

## Question and samples

Predict the next weekly source-opening-price log ratio relative to the eligible-stock basket, using the Task 2 cutoff and variable-session weekly anchors. This is neither total return nor proof of historical investability. Keep Task 2's missing-outcome and split-boundary exclusions. Study A uses the longer price-only sample; Study B compares price-only versus context plus explicit interactions on identical keys, labels and training periods. Do not attribute A-versus-B differences to news.

The three arms are a_price, b_price and b_context. Features are whitelisted; dates, stock names, future prices, target/basket diagnostics and extreme-history flags cannot enter predictors. Context timing remains the conservative DATEADDED-plus-two-calendar-day assumption. SEC/Wikinews are not new predictors. All seven large overnight flags remain in the primary data. As a descriptive sensitivity, exclude whole outcome weeks crossing any flagged date; do not refit or select from this result.

## Training and selection

For every arm fit a complete Spark ML Pipeline: VectorAssembler, StandardScaler with mean/std learned only on 2013-2015 training, and either ridge linear regression or a small random forest. Prepared features are complete; unexpected missing/nonfinite values fail rather than silently drop or impute observations.

Compare two ridge penalties (0.01 and 0.1) and two forest depths (3 and 5), with 40 trees, at least 50 observations per leaf, sqrt feature subsampling, 0.8 row subsampling and seed 1234. This is 12 fits in total. Shared model families have matching tuning budgets in Study B. Standardization is disabled inside linear regression because the pipeline scaler already performs it.

Use the equal-weighted mean of within-week Spearman correlations on 2016 validation to select one winner per family per arm, then the overall winner per arm. Ties use lower mean weekly MAE, then lexical candidate ID. All candidate models must have a defined ranking metric in every eligible week. Constant-score baselines have undefined Spearman, not an invented zero correlation. Also report pooled MAE/RMSE and mean weekly MAE/RMSE. No random temporal shuffling or train-plus-validation refitting is allowed.

Baselines on identical rows: zero relative performance; momentum score relative_move_60_skip_5/11; reversal score -relative_move_5. Momentum's fixed factor approximates a nominal five-session fraction of the 55-session historical signal; it is a heuristic score, not a learned calibration, and actual outcome lengths vary. Scaling leaves its rankings unchanged. Error comparisons must retain this limitation.

## Frozen test and outputs

The training application reads only train/validation partition paths. It saves both family winners as complete PipelineModels, their validation predictions, training scaler parameters and the selection record to S3. Only a later, separate Spark application may read the 2017 test partitions. Evaluate both frozen family winners and all baselines, but retain the validation-selected overall winner even if another candidate scores better on test.

Primary event comparison: paired test-week Spearman difference between b_context linear and b_price linear. Forest comparison is secondary. Report the mean difference and a 95% circular moving-block percentile bootstrap interval, block length four weeks, 2,000 replicates, seed 1234. Collect only these small weekly aggregates. The 26 event test weeks and 20 event training weeks limit inference; an interval including zero is inconclusive, not proof of no effect. These exploratory intervals do not correct for the entire model-selection process or multiple analyses.

For each arm's preselected overall model, assign equal positive research weights to ceil(10% of eligible stocks) with the highest prediction, zero elsewhere. Break score ties by stock name ascending solely for deterministic output. Weights sum to one per week. These are research priorities, not economic profit estimates.

A third fresh Spark application reloads the saved S3 PipelineModels without fit, predicts on the same test keys and compares against stored predictions. Require absolute difference <= 1e-10 + 1e-8 * abs(reference), identical key multisets and zero missing/nonfinite predictions. Missing/incompatible checkpoints fail visibly. Save application IDs, timings and dated verification.

## Resource and submission limits

Use EMR 7.10.0 with one primary/two core m5.xlarge, 30 GiB roots, 200 GiB gp3 per core, HDFS replication 2, two Spark executors with two cores/6 GiB and no dynamic allocation/task nodes/autoscaling. Read the 12 MB prepared inputs directly from S3; preserve HDFS-written model/output artifacts through direct SDK uploads without S3 DeleteObject permission. Retain resource samples and terminate compute after evidence is safe.

This Task 3 run is not the required median-of-three raw-to-output performance/scalability comparison. The final combined notebook, Task 4 analytics and complete-project benchmark remain separate submission work.

Implementation references: [Spark ML pipelines and persistence](https://spark.apache.org/docs/3.5.6/ml-pipeline.html), [regression algorithms](https://spark.apache.org/docs/3.5.6/ml-classification-regression.html). EMR's actual bundled version is recorded at execution; 3.5.6 documentation/CI is a compatible development reference, not a replacement Spark installation on EMR.

AI assistance: workflow design, code and synthetic tests were drafted with ChatGPT/Codex; executed checks and reviewed results must be recorded as evidence. Team review and agreed contributions remain required.
