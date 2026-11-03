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

Status: implemented; execution pending.
