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

Status: completed; results and verification below.


## Executed results — 12 November 2026

Exactly seven new fits completed: six MLPs and one matched logistic control. The three-seed **E8** architecture was selected from 2016 validation results before this run read the 2017 frame. The original frozen risk-only model was reproduced without refitting. No default model was changed.

The neural ensemble improves on risk-only in the exposed 2017 period: AP rises from 0.3130 to 0.3419, and 1,021 rather than 891 loss events are found among 2,423 realised alerts. Its AP gain over historical frequency is only 0.0032, with a conditional interval spanning zero. The matched logistic control has the strongest 2017 point AP in this comparison (0.3497). In 2016, risk-only outperforms both neural ensembles and the logistic control. These results support adding a documented neural-network comparison; they do not justify promoting it as a consistently superior model or claiming improved portfolio returns.

### Validation: 2016

| Model | Weekly AP | Weekly AUC | Precision | Recall | Alert accuracy | Brier |
|---|---:|---:|---:|---:|---:|---:|
| Frozen risk-only | 0.4094 | 0.6250 | 44.94% | 15.12% | 68.90% | 0.2083 |
| Historical loss frequency | 0.3752 | 0.5991 | 40.48% | 13.61% | 68.00% | 0.2532 |
| Matched logistic (8 features) | 0.4078 | 0.6192 | 44.75% | 15.05% | 68.86% | 0.2117 |
| MLP 8 neurons (3-seed mean) | 0.3923 | 0.6053 | 43.81% | 14.72% | 68.67% | 0.2137 |
| MLP 16 neurons (3-seed mean) | 0.3890 | 0.5978 | 43.14% | 14.50% | 68.53% | 0.2150 |

24,212 realised stock-week outcomes, 7,283 events and 49 evaluated weeks. There were 26,220 cutoff forecasts; alert selection used all cutoff-eligible names before filtering outcomes.

### Exploratory assessment: 2017

| Model | Weekly AP | Weekly AUC | Precision | Recall | Alert accuracy | Brier |
|---|---:|---:|---:|---:|---:|---:|
| Frozen risk-only | 0.3130 | 0.6387 | 36.77% | 17.77% | 76.45% | 0.1643 |
| Historical loss frequency | 0.3388 | 0.6385 | 41.97% | 20.28% | 77.50% | 0.1760 |
| Matched logistic (8 features) | 0.3497 | 0.6587 | 42.76% | 20.66% | 77.66% | 0.1614 |
| N8_s1234 | 0.3349 | 0.6385 | 41.02% | 19.82% | 77.31% | 0.1630 |
| N8_s2026 | 0.3406 | 0.6412 | 41.89% | 20.24% | 77.48% | 0.1628 |
| N8_s3407 | 0.3388 | 0.6380 | 41.56% | 20.08% | 77.42% | 0.1630 |
| MLP 8 neurons (3-seed mean) | 0.3419 | 0.6427 | 42.14% | 20.36% | 77.53% | 0.1626 |
| Constant training frequency | 0.2088 | 0.5000 | N/A | 0.00% | 79.12% | 0.1713 |
| Never-event control | 0.2088 | 0.5000 | N/A | 0.00% | 79.12% | 0.2088 |

24,019 realised stock-week outcomes, 5,015 events and 48 evaluated weeks, from 26,035 cutoff forecasts. AP and AUC are equal-weighted weekly means. Precision, recall and alert-decision accuracy use pooled confusion counts at the fixed 10% alert budget. Brier is a weekly mean probability error; lower is better. The constant controls issue no alerts.

Ordinary accuracy rewards the majority non-event class: the never-event control has zero recall. It is included to show why accuracy alone cannot establish a useful risk watchlist. Historical sigma is only a ranking score, so it has no probability Brier score.

### Optional 15% watchlist

| Model | Weekly AP | Weekly AUC | Precision | Recall | Alert accuracy | Brier |
|---|---:|---:|---:|---:|---:|---:|
| Frozen risk-only | 0.3130 | 0.6387 | 35.14% | 25.38% | 74.64% | 0.1643 |
| Historical loss frequency | 0.3388 | 0.6385 | 37.12% | 26.82% | 75.24% | 0.1760 |
| MLP 8 neurons (3-seed mean) | 0.3419 | 0.6427 | 37.81% | 27.32% | 75.44% | 0.1626 |

This increases the alert budget; it does not change AP/AUC or retrain the model. It is an operational trade-off between more losses found and more false alerts.

### Training and seed sensitivity

| Fit | 2016 weekly AP | Fit seconds | Iterations / cap | Cap reached | Weight count |
|---|---:|---:|---:|---|---:|
| LR8 | 0.4078 | 3.94 | 19 / 200 | No | 8 |
| N8_s1234 | 0.3903 | 7.64 | 100 / 100 | Yes | 90 |
| N8_s2026 | 0.3901 | 5.45 | 100 / 100 | Yes | 90 |
| N8_s3407 | 0.3904 | 5.22 | 100 / 100 | Yes | 90 |
| N16_s1234 | 0.3886 | 5.53 | 100 / 100 | Yes | 178 |
| N16_s2026 | 0.3868 | 5.65 | 100 / 100 | Yes | 178 |
| N16_s3407 | 0.3867 | 5.33 | 100 / 100 | Yes | 178 |

| Architecture | Seed AP mean (2016) | Seed AP range | Seed AP sample SD |
|---|---:|---:|---:|
| 8 neurons | 0.3902 | 0.3901–0.3904 | 0.0002 |
| 16 neurons | 0.3874 | 0.3867–0.3886 | 0.0011 |

Selected-architecture 2017 seed AP: mean 0.3381, range 0.3349–0.3406, sample SD 0.0029. These three fits share the same market observations. Their variation measures initialisation sensitivity, not three independent market experiments. Ensemble AP is calculated from averaged probabilities and need not equal mean individual-model AP.

Iteration-cap hits remain in the registered bounded-budget comparison and are not labelled converged. No additional training was added after inspecting 2017. Weight counts refer to classifier parameters; the complete saved pipelines also retain the fitted training scaler.

### Paired comparison intervals

| Ensemble minus baseline | Weekly AP difference | Conditional 95% block interval | Weekly precision difference | Weekly recall difference | Brier difference |
|---|---:|---|---:|---:|---:|
| Frozen risk-only | +0.0289 | [+0.0146, +0.0426] | +0.0536 | +0.0276 | -0.0017 |
| Historical loss frequency | +0.0032 | [-0.0099, +0.0140] | +0.0015 | -0.0011 | -0.0134 |
| Matched logistic (8 features) | -0.0077 | [-0.0177, +0.0019] | -0.0062 | -0.0030 | +0.0012 |
| Constant training frequency | +0.1332 | [+0.1163, +0.1487] | N/A | +0.2054 | -0.0087 |

Eight-week circular blocks, 2,000 resamples, fixed seed 1234, paired over 48 realised weeks. Positive AP/precision/recall and negative Brier differences favour the neural ensemble. These intervals are conditional diagnostics following earlier model search and test exposure; they are not independent confirmation. The JSON retains intervals for every displayed metric.

### Verification and handoff

Development application: 4.04 minutes. Fresh reload application: 2.16 minutes. These figures describe this additional experiment and do not replace the completed full-project runtime benchmark.

All 20 saved prediction-reference checks passed in a fresh Spark application, covering all eight model pipelines and both architecture ensembles. Forecast keys, probabilities (tolerance 1e-10) and 10%/15% alert decisions matched. Both YARN applications succeeded, HDFS was healthy with replication 2, and all 282 output objects (10,647,942 logical bytes) reconciled with HDFS and the complete S3 export inventory.

The genuine four-cell notebook completed all three code cells without errors. Its original outputs and full operational records remain private. The [reusable notebook](../notebooks/Downside_Neural_Comparison.ipynb) has outputs cleared for publication and needs the separate private runtime file. Model weights and complete pipelines are saved alongside the private run evidence.

[Aggregate metrics and checks](../evidence/neural-network/summary.json) include every seed, all controls, paired intervals, fit timings and reload checks. [Execution checks](../evidence/neural-network/checks.json) record CI and cloud cleanup. To continue, keep this protocol and result intact, agree a new validation-only experiment before fitting, and treat further 2017 comparisons as exploratory.

The 218 independent aggregate checks passed. The experiment cluster terminated normally, all three tracked EC2 instances terminated, and none of the seven tracked EBS volumes remained. Full execution and resource records remain in the private run evidence.

### Re-execution setup

Use a fresh reference EMR session and the existing [bootstrap](../scripts/pipeline/bootstrap.sh). In one working directory, place the public plan renamed `neural-network-plan.json`, the separately supplied `private-runtime.json`, the three neural runners, and these helper modules from `scripts/recovery`: `neural_io.py`, `downside_neural.py`, `downside_features.py`, `downside_metrics.py`, `downside_refinement.py`, `run_downside.py`, `review_io.py` and `metrics.py`. The private runtime must supply `region`, `bucket`, `prepared_prefix`, `test_frame_prefix`, `risk_model_uri`, `risk_references` and exact `input_sets`; use the saved private prelaunch record rather than inventing paths or rebuilding a different cohort.

Register the isolated kernel with `/opt/qk-nb/bin/python -m ipykernel install --user --name python3`. Run `execute_downside_neural.py` with that Python, supplying `--plan`, `--runtime`, a new `--run-id` and the exact `--source-commit`. Then run `collect_downside_neural.py` with the same arguments. The execute runner generates and genuinely executes the notebook; opening the reusable notebook in the flattened working directory is an alternative. Do not rerun under the completed run ID. Reproduce the registered settings and verify exports before terminating the cluster; agree a new experiment first if changing the design.

