# Quant Kings: Stock Downside-Risk Alerts

**Active direction on daryl:** predict a defined post-entry downside event and prioritise stocks for risk review. The user authorised this pilot pivot on 2 November 2026. The earlier continuation/reversal project is preserved in the [archived guideline](projectguideline-continuation-archive-20261102.md) and [archived evaluations](evaluations-continuation-archive-20261102.md). Main and its README remain unchanged.

**Pilot status:** executed with 9 fits. Selected D1_logistic8 using 2014/2015. The registered 2016 credible-advantage checks were not all met. See [evaluations](evaluations.md) before interpreting the prototype as useful probability forecasts.

## Business problem and objective

A research team reviewing prospective stock positions needs a systematic way to identify names with elevated post-entry loss risk before a weekly entry or rebalance decision. Predict the probability that at least one closing price over twenty consecutive observed sessions is 5% or more below the entry-session opening reference price. Rank stocks for a limited top-10% research-review list and assess whether the model improves risk detection over simple history-based rules.

This is a closing-price **loss from entry**, not peak-to-trough drawdown or overall price variability. It does not capture an overnight loss from the previous holding mark to the entry-session open. The opening reference is a hypothetical future label value, not a predictor or a guaranteed executable fill.

The output supports research prioritisation. It does not establish prevented portfolio losses, profitable trading, an optimal hedge or optimal investment weights.

## Data boundary and timing

All inputs and outcomes come from the existing Task 1 corpus. All four required sources remain acquired, inventoried and preserved: supplied stock OHLCV, GDELT Events, the official 311 SEC filings and Wikinews history dumps. The initial downside model uses OHLCV only; the professor's Q&A permits dataset subsets aligned with the objective. No new data, external sector labels or unsupported ticker/issuer joins are introduced.

Use the existing weekly anchors: 00:00 UTC on the first observed session in the Friday-Thursday bucket, with features ending at the prior completed session. Use the observed panel calendar; do not claim a verified exchange calendar.

- Positive label: any of the twenty future closing prices, including the entry session's close, is <= 95% of the entry-session opening price.
- Negative label: all twenty consecutive sessions are available and none crosses the threshold.
- Unavailable label: missing entry, genuine session gap, incomplete twenty-session path or a horizon crossing the evaluation-year boundary. Never impute unavailable paths as safe.
- Require the full horizon to mature for every training label, including cases where a loss happened earlier. Purge horizons that cross the training boundary.
- Historical event-frequency features contain only fully matured past windows available by the history date. Window overlap does not create independent observations.
- Fit learned scaling and models on training data only. Retain flat past price moves; old continuation-specific exclusions do not define downside eligibility.

Source-price adjustment/dividend limitations remain. Inspect extreme daily source-price changes and report label-quality sensitivity without screening forecasts using future information. The fixed survivor snapshot omits firms absent from that supplied universe; risk findings do not generalise automatically to all historical stocks.

## Pilot models and evaluation

The [registered pilot](docs/downside-pivot.md) compares four fixed candidates: eight-feature logistic regression, eight-feature boosted trees, eight-feature random forest, and fourteen-feature boosted trees. No class weighting or oversampling in the initial probability pilot. Maximum ten fits, enforced in code.

Select the candidate and primary heuristic using 2014 and 2015 chronological development folds, then evaluate the selected model and predefined logistic reference on 2016. The already-exposed 2016 period is conditional development evidence. No new 2017 evaluation is performed during the pilot; a different target does not restore an independent holdout.

Compare with training-only global event frequency, never-event classification, matured stock-specific event frequency, historical price-variability ranking and recent-loss ranking.

Primary metric: **mean weekly non-interpolated average precision**, with valid-event-week counts. Also report pooled AP, ROC-AUC, precision and recall at the fixed risk-review budget, precision lift, balanced accuracy, confusion counts, Brier and calibration. Ordinary accuracy is secondary; the majority baseline can have high accuracy while missing every loss event. Do not compare new-target accuracy with the earlier return-direction task.

Form top ceil(10% x cutoff-eligible names) alerts before future-outcome filtering. Record unavailable alert outcomes. Use paired eight-week block intervals to reflect the overlapping horizon. A credible pilot advantage requires AP above the strongest 2016 heuristic, at least matching alert recall, Brier no worse than global frequency and a positive lower AP-difference interval. Report mixed or negative results honestly.

Save historical risk probabilities, cutoff-selected alerts and normalized **research-attention weights**. These allocate analyst attention, not investment capital. Use [evaluations.md](evaluations.md) for results and the [pilot specification](docs/downside-pivot.md) for complete definitions.

## Completion status after the pivot

| Component | Status and scope |
|---|---|
| Task 1 corpus | Completed and preserved; all four sources retained |
| Original raw cleaning | Actual Hadoop Streaming, HDFS, Hive on Tez and PySpark execution retained from Task 2 |
| New downside preparation | Implemented in Spark; pilot execution and evidence recorded separately |
| Downside models | Fixed development comparison and fresh-session prediction checks in the pilot; final submission evaluation remains to be frozen and reported |
| Earlier Tasks 3-4 | Historical continuation/reversal work, preserved rather than relabelled as downside results |
| Risk-specific analytics | New business questions, analyses and report interpretation remain to be completed |
| Final reproducibility | Combined fresh-session notebook and submission package remain pending |
| Full-project benchmark | Raw-to-new-output timing, repeated resource comparison and growth experiment remain pending |

## Required next deliverables

1. Review the downside pilot with the team and freeze the selected target, feature set, model, alert policy and evaluation protocol before further model search.
2. Complete risk-specific Task 4 analyses: event prevalence and regimes; alert precision/recall and misses; probability calibration and limitations. Use evidence rather than claims of live portfolio benefit.
3. Assemble one combined notebook and helper bundle for the new direction, including actual Streaming, Hive and Spark steps, complete model checkpoints and watchlist generation.
4. Rerun in a fresh EMR session and retain saved-model reproduction evidence without retraining. Any required 2017 evaluation must be disclosed as a reused-period test and must not drive new selection.
5. Complete development/full input-growth and resource comparisons using identical inputs/output checks within each configuration comparison, median of three repetitions, stage and total time, actual rows/bytes, memory and trade-offs.
6. Write the report using the brief's required sections, within the 3,000-word main-text limit, with labelled data flow, limitations, AI assistance and agreed team contributions.
7. Inspect the team ZIP with report.pdf, exported .ipynb, complete model checkpoints, helpers and setup/rerun instructions; exclude raw corpora and credentials.

For the assessed 60-minute run, time staged raw inputs through MapReduce, actual Hive, new features/labels, training and final outputs. Downloading, cluster startup and S3-to-HDFS staging are excluded and recorded separately. A separately measured pilot does not establish this full-project requirement.

## Cloud resource constraints

Reference configuration: EMR 7.10.0; one primary and two core m5.xlarge nodes; no task nodes or autoscaling; 30 GiB roots; one 200 GiB gp3 data volume per core, 3,000 IOPS and 125 MiB/s; HDFS replication 2; two executors with two cores and 6 GiB heap each. Preserve results before terminating compute and verify storage cleanup. Document actual EMR-provisioned scratch storage.

Use the authorised paid AWS account within the allowed project budget. Reuse saved immutable inputs for development; do not repeat corpus downloads. Keep model searches bounded. All financial preparation, learning and evaluation remain distributed Spark; local processing is limited to small aggregate reporting.

## Earlier work

The [corpus audit](docs/task1-corpus.md), [Task 2 execution](docs/task2-execution-20261031.md), earlier task notebooks, frozen models, benchmark candidates and experiment evidence remain available. The [continuation/reversal archive](projectguideline-continuation-archive-20261102.md) records their exact scope and limitations. They are not rewritten as successful downside results.


## Model accuracy benchmark - 3 November 2026

The user chose model accuracy first. The [fixed-model/seed benchmark](docs/accuracy-benchmark.md) is executed from the saved downside prepared table, with 36 fits and unchanged target, features, cohorts and alert budget. It does not fulfil the raw-to-output runtime/resource benchmark. The strategy chosen on 2014/2015 was D1_logistic8_mean3; tuning readiness was not established. Default prototype and main remain unchanged. See [evaluations](evaluations.md).


## Sequential downside refinement - 3 November 2026

Authorised bounded continuation of the downside model, using three one-at-a-time causal features. See the [registered protocol and executed results](docs/downside-refinement.md) and [evaluation log](evaluations.md). Selected R0_original8 on early-fold acceptance; default prototype unchanged. This is exploratory evidence on exposed years and does not complete the full raw-data benchmark.


## Downside training-history windows - 3 November 2026

Completed the authorised [annual-origin 6/12/24-month training-window comparison](docs/downside-windows.md), with fixed eight-feature logistic inputs and annual refit frequency. Early-selected W0_expanding8; default prototype and main unchanged. See [evaluations](evaluations.md). Exposed years remain development evidence. Monthly retraining was not tested; the full raw-data/runtime/resource benchmark remains pending.


## Final context, monthly updates and business policy - 3 November 2026

Completed the authorised [market-context, monthly-expanding and fixed portfolio-policy experiment](docs/downside-actions.md). Selected A0_original8 using 2014/2015 gates before 2016 fits; no choice used portfolio returns. Default model and main unchanged. The earlier bounded study ended here; the user subsequently authorised the risk-first experiment below. Full raw-pipeline/repeated resource benchmark, final combined notebook and remaining report/submission work are separate pending deliverables. See [evaluations](evaluations.md).

## Risk-first screening and regularisation - 3 November 2026

The user reopened model experimentation and authorised the [risk-first predictor-screening/regularisation study](docs/downside-sparse.md). Completed 70 actual fits, preserving the downside target, corpus, chronological maturity guards and alert budget. Early-selected `T_screened_l1000_a00`; review the [evaluation log](evaluations.md) for 2016 ranking and probability-error comparisons. The default model and main remain unchanged. These are exposed-year development results; no portfolio rerun or new 2017 evaluation. All study EC2/EBS resources were removed. This supersedes the earlier stopping recommendation for this authorised study. The full coursework benchmark and final combined notebook remain pending.

## Alert thresholds and reduced-input shallow boosting - 3 November 2026

Completed the authorised [threshold-policy and conditional shallow-tree study](docs/downside-decisions.md). Preserve the frozen downside target, corpus, maturity guards and forecast cohorts. Alert budgets are operating choices, not AP improvements. See [evaluations](evaluations.md) for both outcomes and every success check. The current default and main remain unchanged; all study instances/volumes were removed. No new 2017 test or portfolio-policy rerun. The full raw-data coursework benchmark and final combined notebook remain separate pending work.

Outcome: the 15% review budget passed the declared operating guardrails, while AP stayed unchanged and ordinary accuracy fell. The separately registered shallow-tree follow-up failed its early and 2016 ranking checks. Retain risk-only as the comparison baseline; the 15% budget is an optional wider research watchlist if review capacity permits. No production/default configuration was changed.
