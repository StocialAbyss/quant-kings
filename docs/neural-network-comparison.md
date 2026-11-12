# Exploratory neural-network comparison

Registered 12 November 2026 before fitting, following lecturer feedback. Based on the latest `mowli` work imported into `daryl`. Preserve the completed combined pipeline and previously recorded model results. Main stays unchanged.

## Fixed design

Use Spark ML MultilayerPerceptronClassifier on the eight original corpus-derived price features. Compare layers [8,8,2] and [8,16,2], each with seeds 1234, 2026 and 3407. Train on complete 2013-2015 outcomes only: 64,528 rows, 18,497 events, last outcome before 1 January 2016. Keep the existing 20-session/5% loss definition and forecast cohorts. No external data, class reweighting, oversampling or threshold search.

Fit training-only VectorAssembler/StandardScaler and save the complete model pipeline. Fix L-BFGS, maximum 100 iterations, tolerance 1e-6 and block size 128. Record objective, actual iterations, weight count, fit time and any iteration-cap hits. Capped fits remain in this bounded-budget comparison, flagged without a convergence claim; do not add epochs after seeing 2017. Fit one matched eight-feature ridge logistic control (0.01, maximum 200 iterations). Exactly seven new fits; the frozen one-feature risk benchmark is loaded without refitting.

Score every seed on 2016. For each architecture use the equal mean of its three probabilities, rounded to 12 decimals. Verify identical complete stock/date keys for every member; reject missing or duplicate member keys. Select the architecture ensemble by validation mean weekly exact AP, then lower Brier, higher recall and ID. Never select a lucky seed. Save the selection before this experiment reads 2017 rows.

Assess only the selected architecture's three fixed seed models and their ensemble on 2017, alongside matched logistic, frozen risk-only, historical event frequency, historical sigma and constant controls. Report primary 10% comparisons; show 15% for the selected ensemble, risk-only and historical frequency as a secondary operating point. Alert selection precedes future-outcome filtering. Save research watchlist weights, not investment allocations.

Report weekly/pooled AP, AUC, precision, recall, alert-decision accuracy, Brier, seed variation and training time. Paired circular eight-week-block intervals use 2,000 resamples against risk-only, historical frequency and the logistic control. Record point differences and intervals; a favourable number alone does not establish a stable advantage. Default/submission model is not automatically changed.

## Evidence boundary

The project has already assessed 2017. Adding a new model family after that exposure is exploratory, even with validation-only architecture selection. Preserve the prior frozen assessment and label this follow-up separately. Do not describe 2017 as a newly untouched holdout or tune using its neural results. Random seeds are not independent market observations.

Use saved prepared inputs and the reference EMR configuration: one primary/two core m5.xlarge, 30 GiB roots, one 200 GiB gp3 per core at 3,000 IOPS/125 MiB/s, HDFS replication 2, two executors with two cores/6 GiB and no autoscaling. One automatically terminating cluster; no raw restaging or full-project benchmark rerun. This study's time does not replace the completed assessed runtime comparison.

Verify exact input inventories, reproduce the frozen risk forecasts, save every fitted pipeline and prediction reference, and reload every model/ensemble in a fresh Spark application. Retain genuine notebook, YARN, HDFS and complete paginated export evidence privately. Publish aggregate scores, settings and checks without private infrastructure identifiers. Confirm compute and data-volume removal after completion.

The reusable runner takes the public [plan](../config/neural-network-plan.json) plus a separate private runtime file. [downside_neural.py](../scripts/recovery/downside_neural.py) defines architectures and selection; [run_downside_neural.py](../scripts/recovery/run_downside_neural.py) performs the distributed experiment.

Status: implemented; execution pending.
