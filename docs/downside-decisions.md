# Alert budgets and conditional reduced-input boosting

Registered before execution on 3 November 2026. The user authorised testing the recommendations sequentially and proceeding to shallow boosting if alert-budget adjustment does not meet the research guardrails. Work on `daryl`; main and the current default stay unchanged. Reuse only the frozen corpus-derived prepared table and exact saved risk-only scores. All years are exposed development data; no restored holdout, new 2017 evaluation, portfolio rerun or claim of live profitability.

## Stage 1: change the operating point without retraining

Compare top 5%, 10%, 15% and 20% of cutoff-eligible stocks, selecting alerts before filtering unavailable future outcomes. Keep the 20-session/5% loss label, original universe, maturity purges and forecast rows. Rank by frozen risk score descending, then ticker. No model fit is needed. Exact AP, AUC and probability error must remain unchanged across alert budgets; precision, recall, F2, ordinary accuracy, false alerts, cutoff alerts and unavailable outcomes are reported separately. F2 is descriptive and is not used for selection.

Against the existing 10% budget, require mean early recall gain >=0.02, no recall decline in either 2014 or 2015, and no year's precision loss >0.02. These are declared research guardrails; analyst capacity, review costs and prevented-loss utility have not been established. Among passing alternatives choose highest mean early recall, then precision, then ID; otherwise retain 10%. Freeze before reporting 2016 curves. Confirm the selected alternative on 2016 using recall gain >=0.02 and precision loss <=0.02. Do not select the most favourable 2016 budget. A success is an operating trade-off, never an AP improvement or proof of business value.

If no early alternative passes or the frozen alternative fails 2016 confirmation, continue to Stage 2. Otherwise stop after threshold reporting. Record this branch decision before fitting any tree.

## Follow-up registered before any tree fitting

The first run (`decisions-20261103-v1`) completed Stage 1 and stopped as registered: the 15% budget passed both earlier years and 2016 confirmation. AP remained unchanged. The user asked to continue if the predictive score did not improve, so a second sequential run (`decisions-20261103-v2`) is authorised to execute the already-declared tree grid despite this operating-point success. This amendment is fixed before the first tree fit. The first run and its original branch decision, notebook and cleanup are preserved. The follow-up repeats the frozen threshold curves as a reproduction check; it is not independent market evidence. Each run uses one automatically terminating reference cluster, with no overlap or retained EC2/EBS resources.

## Stage 2: small nonlinear model on the two screened inputs

Use only log_sigma_20 and history_event_frequency_60. Past event-frequency windows include only complete outcomes matured before the forecast cutoff. The previous tree experiments used eight/fourteen inputs; this test examines reduced-input nonlinearities. Fit complete Spark pipelines with training-fitted transforms/scaling and GBTClassifier. Grid: maxDepth 1/2, stepSize 0.03/0.1, maxIter 30/60: eight configurations. Fix minInstancesPerNode 50, maxBins 32, subsamplingRate 1 and seed 1234. No seed search or new inputs.

Fit every configuration on the two chronological early folds (16 fits). Against frozen risk-only at the same 10% alert budget, require mean AP gain >=0.002, neither early year's AP declines beyond 1e-12, mean recall loss <=0.002 and mean Brier no worse. Choose passing configurations by early mean AP rounded to 12 decimals, then lower mean Brier, higher recall and ID. If none passes, choose the best early configuration once for diagnostic 2016 assessment, explicitly ineligible for promotion. Freeze the choice and all gates before its sole 2016 fit. At most 17 fits.

For a successful tree result require early eligibility, the same numerical criteria in 2016, and a positive lower bound on the paired AP difference versus risk-only using 2,000 circular eight-week-block resamples. These remain conditional intervals after historical exposure and prior searches. Evaluate rejected tree configurations only on early years. The risk-only model is loaded from its existing pipeline, never refitted. Report all scores and retain every early result, training count, maturity boundary, fit time, tree count and feature importance.

## Evidence and resources

Before execution pass source checks and verify exact key/size/ETag input inventories. Retain separate threshold and tree selections with timestamps. Reproduce the risk pipeline against its original saved 2016 reference; then reload every final predictor and its alert budget in a fresh Spark application, requiring complete key coverage, probability error <=1e-10 and identical alerts. Save the executed notebook, YARN statuses, HDFS health/replication, complete paginated artifact manifest and exact S3 evidence versions. Large computed JSON remains in S3; publish concise results and provenance in GitHub.

Use one automatically terminating EMR 7.10.0 reference cluster: one primary/two core m5.xlarge; 30 GiB roots; each core one 200 GiB gp3 data volume (3,000 IOPS/125 MiB/s); HDFS replication 2; two Spark executors with two cores/6 GiB each. No task nodes/autoscaling, raw restaging or extra cluster. Capture all instances/volumes and verify deletion. This experiment does not fulfil the separate full raw-pipeline/repeated resource benchmark or final combined coursework notebook.

## Executed outcomes

Run `decisions-20261103-v2`; source `7ccadab2da739eb3b26318638bd342b425768188`. All 104 source tests passed before launch. The existing risk pipeline reproduced its frozen 2016 reference. No 2017 evaluation, default promotion or portfolio-policy rerun.

### Alert-budget experiment

All budgets use the same risk-only scores and cutoff universe. AP, AUC and Brier are unchanged; changes in accuracy are changes in the alert decision rather than improved forecasts. Precision and recall are pooled over complete outcome rows. Alerts are chosen before outcome filtering.

| Year | Budget | Precision | Recall | Accuracy | F2 | Evaluated false alerts | Cutoff alerts |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2014 | 5% | 0.410970 | 0.081629 | 0.732400 | 0.097209 | 698 | 1285 |
| 2014 | 10% | 0.398458 | 0.155883 | 0.721007 | 0.177494 | 1404 | 2533 |
| 2014 | 15% | 0.380023 | 0.221924 | 0.705324 | 0.242065 | 2160 | 3781 |
| 2014 | 20% | 0.362597 | 0.281763 | 0.686349 | 0.294912 | 2955 | 5032 |
| 2015 | 5% | 0.523770 | 0.077036 | 0.653156 | 0.092880 | 571 | 1300 |
| 2015 | 10% | 0.519745 | 0.150147 | 0.654698 | 0.175042 | 1131 | 2559 |
| 2015 | 15% | 0.501563 | 0.216511 | 0.651185 | 0.244277 | 1754 | 3820 |
| 2015 | 20% | 0.488164 | 0.280790 | 0.645957 | 0.306861 | 2400 | 5093 |
| 2016 | 5% | 0.455510 | 0.076617 | 0.694697 | 0.091906 | 667 | 1325 |
| 2016 | 10% | 0.449388 | 0.151174 | 0.688956 | 0.174308 | 1349 | 2650 |
| 2016 | 15% | 0.430057 | 0.215708 | 0.678094 | 0.239591 | 2082 | 3954 |
| 2016 | 20% | 0.414062 | 0.276534 | 0.664670 | 0.296211 | 2850 | 5267 |

Frozen early-selected budget: **P15**. Operating-point confirmation passed: **True**.

| Budget | Mean early recall change | 2014 precision change | 2015 precision change | Passed early guardrails |
| --- | --- | --- | --- | --- |
| P05 | -0.073682 | 0.012513 | 0.004025 | False |
| P15 | 0.066202 | -0.018435 | -0.018182 | True |
| P20 | 0.128261 | -0.035861 | -0.031581 | False |

The frozen alternative met the declared precision/recall guardrails in 2016. This is a useful operating trade-off under those assumed constraints; no ranking improvement, prevented-loss benefit or economically optimal threshold has been demonstrated. The first registered run stopped here. Because AP remained unchanged, the user-authorised predictive-score follow-up then ran the original tree grid under the amendment above.

### Reduced-input shallow boosting

Only log risk and matured historical event frequency were used. Sixteen early fits covered depth 1/2, step size 0.03/0.1 and 30/60 trees. One frozen early-selected configuration received a 2016 fit.

| Depth | Step size | Trees | 2014 AP | 2015 AP | Mean Brier | Passed early gate |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 0.03 | 30 | 0.332878 | 0.438924 | 0.210727 | False |
| 1 | 0.03 | 60 | 0.335529 | 0.450194 | 0.210658 | False |
| 1 | 0.1 | 30 | 0.339099 | 0.450540 | 0.210749 | False |
| 1 | 0.1 | 60 | 0.343850 | 0.455638 | 0.210859 | False |
| 2 | 0.03 | 30 | 0.340828 | 0.453518 | 0.209774 | False |
| 2 | 0.03 | 60 | 0.342205 | 0.457231 | 0.210116 | False |
| 2 | 0.1 | 30 | 0.339252 | 0.457136 | 0.210353 | False |
| 2 | 0.1 | 60 | 0.338046 | 0.456930 | 0.210352 | False |

Early-selected: **G_d1_s10_n60**, early eligible: **False**. Final success checks passed: **False**. No tree configuration passed the early gate; the sole 2016 tree fit is explicitly diagnostic and ineligible for promotion. The choice was frozen before its 2016 fit, with complete-label maturity purges retained.

Across-period ranking comparison:

| Year | Risk-only AP | Selected tree AP | Difference |
| --- | --- | --- | --- |
| 2014 | 0.355642 | 0.343850 | -0.011792 |
| 2015 | 0.459810 | 0.455638 | -0.004172 |
| 2016 | 0.409380 | 0.391408 | -0.017972 |

Paired 2016 tree-minus-risk differences use circular eight-week blocks and 2,000 resamples. These are conditional intervals after prior historical exposure and search.

| Metric | Mean weekly difference | 95% lower | 95% upper |
| --- | --- | --- | --- |
| average_precision | -0.017972 | -0.035008 | -0.003432 |
| precision | -0.013703 | -0.035105 | 0.009216 |
| recall | -0.006111 | -0.015085 | 0.004040 |
| brier | 0.004148 | -0.000284 | 0.011419 |

### Final 2016 forecast comparison at the same 10% budget

| Model | Weekly AP | Weekly AUC | Precision | Recall | Accuracy | Brier |
| --- | --- | --- | --- | --- | --- | --- |
| P10 | 0.409380 | 0.625030 | 0.449388 | 0.151174 | 0.688956 | 0.208281 |
| G_d1_s10_n60 | 0.391408 | 0.613022 | 0.435458 | 0.146368 | 0.686147 | 0.212429 |

Ordinary accuracy is secondary: the no-event control previously achieved 69.92% while catching no events. Neither changing review capacity nor improving AP alone proves portfolio returns. No new economic-policy test was performed.

### Verification and resource closure

The independent aggregate audit passed: branch decision, early-only selections, every gate, threshold ranking invariance and nested alerts, confusion counts/F2, grid coverage, chronological fit boundaries and export reconciliation. Both YARN applications succeeded; HDFS was healthy with replication 2. All 2 final predictors reproduced after fresh reload with probability error <=1e-10 and identical alerts, including the recorded alert budget. The three notebook code cells executed without errors.

The follow-up reference EMR cluster terminated after successful completion; all three captured EC2 instances are terminated and all seven captured EBS volumes are absent. The first threshold run also terminated and removed its three instances/seven volumes before follow-up provisioning: six instances and fourteen volumes removed across the two sequential runs. Main and the current default are unchanged.

See [compact results](../evidence/downside-decisions/summary.json), [verification](../evidence/downside-decisions/aggregate-checks.json), [evidence index](../evidence/downside-decisions/README.md) and [reusable notebook](../notebooks/Downside_Decisions.ipynb). Full weekly aggregates, every fit and prediction references are archived in S3. The raw-data resource benchmark and the combined coursework notebook were completed later (`docs/combined-pipeline.md`).

The privately retained first threshold-only notebook and [first-run aggregate results](../evidence/downside-decisions/threshold-v1/summary.json) preserve its successful operating-point stop. Both runs reproduced the same curves; the independent audit verified that their clusters did not overlap.

The published notebook is a reusable copy with execution outputs removed. Unmodified executed originals, full runtime logs, launch/resource records and exact storage locations are retained privately. Public result files contain no AWS account/resource identifiers or storage addresses.
