# Quant Kings: When Do Stock Trends Continue or Reverse?

**Status:** Proposed direction for team discussion; not an approved implementation change.
**Prepared:** 31 October 2026 (Singapore).
**Branch:** daryl.
**Execution:** Task 2 remains paused. No new AWS jobs or resources are required to review this proposal.

## Proposed problem statement

A financial research team reviewing roughly 500 supplied US stock series needs a systematic way to prioritise its weekly research. Recent winners may continue outperforming or reverse, while recent losers may recover or keep falling. Simple momentum or reversal rules assume these patterns behave consistently across different conditions. This project will investigate whether combinations of recent relative price movements, unusual trading volume and lagged event context can predict a stock's price performance relative to a defined basket from the supplied dataset over the following week.

The intended output is a reproducible weekly prediction and ranking, accompanied by evidence of when the signals are useful, when they fail and whether event information adds value.

## Central research question

Can recent price movements, unusual trading volume and lagged event information predict a stock's performance relative to the supplied stock basket over the following week?

## Why this direction

The proposed distinction is conditional signal behaviour: when does a trend persist and when does it reverse? The focus is relative stock performance and ranking rather than forecasting volatility.

The inspiration from Jim Simons is disciplined statistical research: define a small set of hypotheses, combine complementary signals and test whether their apparent value survives unseen data. This proposal is our interpretation of publicly discussed methods, not a claim about Renaissance Technologies' proprietary models or what Simons would personally choose.

Public background: [Jim Simons's TED interview](https://www.ted.com/talks/jim_simons_the_mathematician_who_cracked_wall_street) and [Using Mathematics to Make Money, interview abstract](https://papers.ssrn.com/sol3/papers.cfm?abstract_id=4668072). These are methodological references, not additional model-input datasets.

## Hypotheses to test

| Signal | Question | Example inputs available before prediction |
|---|---|---|
| Relative momentum/reversal | Do recent winners keep outperforming, or do recent losers recover? | Stock price movement minus basket movement over past 5/20 sessions |
| Unusual volume | Does unusual activity change the subsequent behaviour of a price move? | Volume relative to that stock's trailing history; change in relative volume |
| Event context | Does market event context change when price/volume signals are useful? | Lagged GDELT event activity, category shares and aggregate tone where justified |

These are hypotheses, not findings. A sharp decline on high volume is an example observation to study; a later recovery must not be assumed.

Global event features are shared across stocks. They can condition the interpretation of stock-specific price/volume features, but do not independently identify which stock received particular news.

## Proposed prediction task

Use a manageable Spark ML regression model to predict a stock's next-week source-price change relative to a specified basket from the supplied snapshot, then rank eligible stocks by predicted relative change.

Conceptually:

target(stock, week) = next-week source-price change(stock) - next-week source-price change(reference basket).

The final formula is intentionally pending team agreement. Specify simple or log price ratios, the price field, prediction cutoff, exact horizon, eligible universe, basket construction and missing outcomes before building labels. The basket is derived from supplied stock prices; it is not an external index and must not be described as the S&P 500. Its selection/weighting rule must be fixed using information available by the prediction cutoff. Never select a basket based on future winners or silently drop missing future observations to create a favourable benchmark.

A Friday-before-open forecast with an opening-price outcome is one brief-compatible option. A five-consecutive-session outcome and a Friday-to-Friday calendar outcome need explicit holiday rules; they are not automatically interchangeable. Features must be available before the initial prediction cutoff.

## Objectives and outputs

1. Build analysis-ready price/volume and supported event-context tables from the completed corpus.
2. Compare simple momentum and reversal rules with a small predictive model.
3. Produce predictions and stock/date-keyed weekly rankings.
4. Test the incremental contribution of event features on identical samples.
5. Analyse performance across time, unusual-volume groups and past-movement groups without tuning on test findings.
6. Translate rankings into a predefined normalized research-weight rule, as required by the brief.
7. Save the complete Spark ML PipelineModel and demonstrate prediction reproduction in a fresh session.

The proposed initial model set is linear regression and a small random forest regressor. This is a shortlist, not a commitment to a large tuning search or a specialized ranking library.

## Evaluation proposal

- Training: 2013-2015; validation: 2016; final held-out test: 2017.
- Require the entire training/validation outcome to finish within its own split.
- Fit learned preprocessing only on training data and freeze choices before test evaluation.
- Compare baseline and model outputs on exactly matching eligible observations.
- Candidate primary ranking metric: per-week Spearman rank correlation, summarized across weeks with sample sizes and uncertainty.
- Supporting regression metrics: MAE and RMSE on the same relative-change target.
- Additional descriptive diagnostic: future source-price-change difference between fixed top/bottom predicted groups. This is not a realized trading-profit claim.
- Choose group sizes, baseline definitions, weighting rules, metrics and model-selection criteria before inspecting test results.
- Treat weeks as shared time observations: hundreds of stocks carrying the same event signal are not hundreds of independent event histories.

## Two controlled studies

**Study A: price/volume signals.** Use eligible observations across the full required chronological splits. Compare momentum, reversal and the selected model.

**Study B: incremental event context.** Train a fresh price-only model and an event-augmented model on identical eligible anchors within actual GDELT overlap. Use the same validation/test observations and comparable tuning budgets. The supplied GDELT archives span July 2015-June 2017; availability lag, feature warm-up and weekly anchoring reduce the usable coverage further. The limited number of independent training/test weeks constrains conclusions. Do not credit events for differences caused by different training histories.

An honest finding that event context adds little value remains a valid result.

## Dataset roles and existing work

| Source | Proposed role |
|---|---|
| Stock OHLCV | Core inputs, historical relative-movement/volume features, future labels and internal basket |
| GDELT | Optional controlled extension providing lagged broad event context |
| SEC | Completed audited corpus; optional extension only with supported issuer/ticker links and acceptance timing |
| Wikinews | Completed audited corpus; optional extension only with historical revision timing and supported relevance |

Task 1 is complete and reusable. Its 1,045-file selected corpus, official 311-filing inventory, audits and evidence are unaffected by this proposal. We do not need to reacquire the corpus. Source coverage, missing values and lack of universal company mappings remain constraints.

The snapshot does not establish adjusted economic returns, a historical investable universe, transaction costs or realistic execution. Report source-price/model diagnostics and the resulting research weights; do not present them as demonstrated live trading profitability.

## Fit to the brief and compute constraints

Task 3 permits weekly price-change regression and requires a clear target, baseline, chronological evaluation, output weights and saved-model reproduction.

Required engine roles remain:
- Hadoop Streaming: meaningful source parsing and audit/category summaries.
- HDFS: distinct raw, rejected, cleaned, feature and output locations.
- Actual Hive on Tez: table registration and SQL quality/temporal transformations.
- PySpark: distributed stock cleaning, basket/feature/label construction, integration and splits.
- Spark ML: model training, evaluation and saved pipelines.

Retain the professor reference: EMR 7.10.0; one primary and two core m5.xlarge nodes; no task nodes/autoscaling; 30 GiB roots; 200 GiB gp3 per core at 3,000 IOPS / 125 MiB/s; HDFS replication 2; two Spark executors with two cores and 6 GiB heap each.

Record download/startup/staging separately. The 60-minute processing interval covers MapReduce, Hive, feature preparation, training and outputs. Preserve the required workload/resource comparisons and median-of-three timings. No runtime feasibility result is claimed at proposal stage.

## Decisions for the team

| Decision | Proposed starting point | Still to agree |
|---|---|---|
| Main question | Conditional momentum/reversal and relative stock ranking | Adopt this direction or revise scope |
| Target | Next-week stock change minus internal-basket change | Ratio type, price field, basket eligibility and aggregation |
| Forecast timing | Weekly; Friday-before-open is one option | Cutoff, holiday rule, missing-session handling and horizon |
| Models | Linear regression plus small random forest | Final shortlist and fixed tuning budget |
| Event study | Separate matched-sample GDELT extension | Event definitions, availability lag and feasibility |
| Evaluation | Weekly rank correlation plus MAE/RMSE | Primary selection metric and uncertainty reporting |
| Output weights | Fixed rule based on predicted ranking | Group size, normalization, caps and missing predictions |
| Work allocation | Divide pipeline, modelling, analytics and evidence | Member ownership and integration schedule |

After discussion, record the accepted decisions and update config/project.json, scope documents and helper code together before resuming Task 2. For now config/project.json remains the historical volatility-design reference and is not the specification for this proposed target.

AI assisted drafting of this proposal. It contains no new measured model results.
