# Quant Kings: When Do Stock Trends Continue or Reverse?

INF2006 group project.

**Status:** Tasks 1-4 implementation has been executed on daryl. Task 4's three business analyses, 14 result tables and executed notebook completed on 1 November 2026; see [the Task 4 findings](docs/task4-execution-20261101.md). Models/weights stayed fixed and all Task 2/3 output objects were unchanged. Compute is terminated. The combined submission rerun, repeated full-project benchmark, final report and team ZIP remain pending.
**Authority:** The revised guidance here incorporates the subsequent feedback discussion. Where it differs from the [initial proposal](docs/project-direction-proposal-20261031.md), use this updated guideline for discussion. Final implementation choices still require team agreement.

## Completion and remaining project requirements

The individual task runs are complete on `daryl`. The project-level verification and submission work below remains open.

| Task | Completed work | Evidence |
|---|---|---|
| Task 1 - corpus | All four sources acquired, inventoried and audited; originals retained in S3 | [Corpus and quality audit](docs/task1-corpus.md) |
| Task 2 - pipeline | Hadoop Streaming, actual Hive on Tez and PySpark preparation; chronological splits and leakage checks | [Task 2 execution](docs/task2-execution-20261031.md) |
| Task 3 - models | Twelve candidates, six complete saved pipelines, frozen test evaluation, normalized research weights and exact fresh-session prediction reproduction | [Task 3 execution](docs/task3-execution-20261101.md) |
| Task 4 - analytics | Three business questions, 14 result tables, four figures and a genuinely executed notebook; models and weights unchanged | [Task 4 execution](docs/task4-execution-20261101.md) |

All **36 tests and final CI checks passed** for the Task 4 update. The EMR cluster was terminated and its attached volumes removed after evidence was saved. `main` and its README remain unchanged.

Remaining project-level work:

- [ ] Assemble one combined pipeline/training/analytics notebook with the required helper files and saved-model locations.
- [ ] Rerun the combined notebook in a fresh EMR session and retain dated evidence of saved-model prediction reproduction without retraining.
- [ ] Complete the development/full workload and resource comparison using genuine input growth, matching inputs/output checks within each configuration comparison, and the **median of three repetitions**. Record stage and end-to-end time, actual rows/bytes, memory, configuration and trade-offs.
- [ ] Write the final report using the required headings and appendices, within the **3,000-word main-text limit**, including limitations, AI assistance and agreed team contributions.
- [ ] Build and inspect the team ZIP containing `report.pdf`, the actual exported `.ipynb`, complete model checkpoints and all referenced helpers/assets. Verify relative paths and have a teammate follow the rerun guide.

For the assessed **60-minute run**, time staged raw inputs through MapReduce, Hive, features, training and final outputs. Exclude downloading, cluster startup and S3-to-HDFS staging; record staging separately. The separately measured task runs do not establish the combined runtime or the required repeated benchmark.

Use the professor's reference configuration and justify any comparison: EMR 7.10.0; one primary and two core m5.xlarge nodes; no task nodes/autoscaling; 30 GiB roots; one 200 GiB gp3 data volume per core at 3,000 IOPS/125 MiB/s; HDFS replication 2; two executors with two cores/6 GiB each. Preserve outputs before terminating compute.

## Continuation/reversal follow-up completed: model evaluation

The user's price continuation/reversal objective was retained. A fixed nine-variant classifier/rank-regression comparison was executed on three forward folds (27 fits), with six baseline rules. [evaluations.md](evaluations.md) records every candidate's classification accuracy, balanced accuracy, AUC, F1, Brier, weekly Spearman and shortlist diagnostics, alongside the original Task 3 results.

The strongest 2016 baseline, 20-session reversal, beat every learned candidate on validation ranking quality. The validation-selected boosted classifier scored 50.21% accuracy, 50.12% balanced accuracy and 0.01000 weekly Spearman on a **reused-period exploratory 2017 re-test**. Momentum's point scores were higher in that period. Individual alternative models' attractive 2017 figures were not used to change the frozen selection. No stable advantage or better portfolio returns has been established.

All nine complete pipelines reproduced 2016 reference forecasts exactly in a fresh Spark application. The reference EMR configuration was used; both applications succeeded; the successful cluster and its seven volumes were verified gone at 13:32:21 Singapore time on 1 November 2026. The repaired model source passed 44 CI tests. Earlier dependency-bootstrap failures are recorded honestly. Original Task 2 audit and Task 3/4 outputs were unchanged. This follow-up preserves the original fixed-experiment findings and does not replace the remaining full-project submission/benchmark work. See the [executed notebook](notebooks/Continuation_Models_Executed.ipynb) and [rerun guide](docs/continuation-review-runbook.md).

## 2 November: direct-target and enhanced-feature experiment completed

The [bounded improvement plan](docs/model-improvement-plan-20261102.md) was executed on daryl: twelve new fits, four earlier-fold control refits, two saved 2016 control reloads, and six baseline comparisons. New classifiers predicted relative outperformance directly, with a controlled enhanced 20-feature block and full/20%-selective evaluation. **No new 2017 evaluation was performed.**

The best new 2016 ranking candidate, N2_boost_direct, scored 49.46% accuracy and -0.00434 weekly Spearman, versus reversal20 at 51.03% and 0.03593 on the same 25,720 labelled observations. No consistent improvement over the baseline was established. A separate cutoff-selected source-price/drift/fee diagnostic used 49 common priced weeks: reversal20 retained +7.68 bp/week excess at the assumed 25 bp one-way cost; all four new models were negative relative to the basket at the 10/25 bp assumptions. These are conditional source-price/first-order fee diagnostics, not verified economic profits or a complete investment backtest.

All four new pipelines reloaded within 2.23e-16 with identical selective choices; the two saved controls reproduced exactly. All three Spark applications succeeded and 51 tests passed. The cluster and seven attached volumes were verified gone at 15:08:51 Singapore time on 2 November 2026. [evaluations.md](evaluations.md) contains the full results, caveats and original studies. See the [executed notebook](notebooks/Improvement_Development_Executed.ipynb), [runbook](docs/improvement-runbook.md) and [evidence](evidence/improvement/). The original frozen Task 3 experiment and remaining project submission/benchmark obligations remain unchanged.

## Business problem and research questions

A financial research team reviewing roughly 500 supplied stock series needs a systematic way to prioritise weekly research. Recent winners may continue outperforming or reverse, while recent losers may recover or keep falling. We will investigate which combinations of historical price movements and unusual volume help distinguish these outcomes, and whether lagged event context changes the usefulness of those signals.

**Core question:** Can historical price and volume signals predict next-week stock performance relative to a basket derived from the supplied stock snapshot?

**Event-extension question:** Does lagged news-event context change whether recent stock-price movements continue or reverse, improving within-week stock rankings?

The proposed outputs are weekly relative-performance predictions, rankings, predefined normalized research weights, and an explanation of where the signals succeed or fail. This is research on source-price ratios, not evidence of live trading profitability.

The Simons-inspired element is disciplined discovery and validation of small statistical signals. We do not claim to reproduce proprietary Renaissance Technologies methods or know which strategy Jim Simons would personally select.

## Data boundary: use the existing Task 1 corpus only

All predictive inputs, labels and empirical model analyses must come from the professor-supplied datasets already included in the completed corpus, at their recorded source versions.

| Corpus source | Permitted project role |
|---|---|
| Stock OHLCV | Core features, future source-price labels and internal basket |
| GDELT Events | Lagged broad event context and interactions with stock-specific features |
| Official 311 SEC filings | Optional features only with defensible issuer/ticker relationships and historical acceptance timing |
| Wikinews history dumps | Optional features only with supported relevance and historical revision timing |

Later modelling does not have to use all four sources. All four remain documented Task 1 corpus assets.

Derived features are permitted: historical price ratios, relative momentum, unusual volume, aggregated tone/event counts, an internal basket, and interaction features. Derivation does not introduce an external dataset. Use only values available by the prediction cutoff, and fit learned transformations on training data.

External papers and documentation can support methods, source interpretation and quality verification. They are references, not extra predictive inputs. For example, an official Apple announcement can help check the interpretation of a split; it does not authorize adding external price histories, corporate-action factors or dividend series to the model.

Live news, macroeconomic series, external index prices, replacement price histories and other new analytical data require separate lecturer approval and a documented scope/provenance update. Do not quietly supplement the corpus. The internal basket must not be labelled an external index or assumed to reproduce the S&P 500.

## Proposed target and basket

Use a next-week stock log source-price ratio minus a common weekly basket benchmark:

- stock ratio = log(endpoint source price / starting source price);
- basket benchmark = equal-weighted mean of eligible stocks' log ratios over that same outcome;
- relative target = stock ratio minus basket benchmark.

The basket is a centering benchmark. A mean of log ratios is not the log return of an equal-weighted investment portfolio.

Eligibility must use information available at the prediction cutoff. Define the handling of missing outcomes and minimum benchmark coverage before modelling; preserve missing labels and report exclusions rather than silently selecting stocks with convenient future observations. Use matching benchmark/sample rules across compared models.

Subtracting the same basket value from all realized outcomes in a week preserves their ordering, so realized target ranks do not depend on that common subtraction. However, redefining training targets can change the fitted model; this does not guarantee identical rankings from separately trained models. The benchmark also affects error magnitudes and interpretation.

The implemented forecast cutoff is 00:00 UTC on the first observed panel session in each Friday-through-Thursday bucket. The outcome uses that session's open to the next bucket's anchor open; features use the preceding completed session. Holiday anchors can shift and the interval is not a fixed five-session horizon. Require 60 consecutive valid prior sessions; no future filling. Basket outcomes require at least 95% coverage of the history-eligible cohort and 100 stocks. The calendar derives from observed panel dates. See the pipeline specification for the exact implemented rules.

## Make the GDELT mechanism explicit

GDELT features are market-wide: all stocks receive the same context value in a given week. A shared additive term cannot directly distinguish stocks.

For an additive linear score:

```text
prediction(i, w) = intercept + beta * stock_features(i, w) + gamma * news_context(w)
prediction(i, w) - prediction(j, w) = beta * (stock_features(i, w) - stock_features(j, w))
```

Holding stock-feature coefficients fixed, the news term cancels and cannot change within-week rankings or Spearman correlation. Separately refitting models can change beta, so exact equality across every independently fitted pair of models is not guaranteed. Such coefficient changes do not by themselves establish the intended news-conditioning mechanism.

The event study must therefore model interactions explicitly. Predefine a small set, for example:

| Interaction | Hypothesis |
|---|---|
| Recent relative price movement x lagged tone | Does event tone change whether a recent move persists or reverses? |
| Longer-lookback relative movement x event intensity | Does event activity change the usefulness of the longer historical signal? |
| Unusual volume x lagged tone | Does the meaning of unusual trading activity depend on event context? |

In a linear model, interactions allow stock-feature slopes to vary with weekly context. A random forest can learn interactions, but reliable discovery is not guaranteed, especially with few independent weeks.

Broad event context is not company-specific news. Do not infer a stock/company event link that the corpus does not support.

## Features and controlled experiments

Start with historical price-movement windows of **5, 20 and 60 trading sessions**, plus a small set of stock-relative volume features. Consider one longer-lookback feature excluding the most recent few sessions to separate longer movement from immediate reversal. Fix its precise definition before test evaluation.

These are candidate predictors, not guarantees that one horizon represents momentum and another reversal. Require complete relevant history and preserve genuine session gaps. A 60-session lookback needs approximately three months of prior sessions; record actual warm-up exclusions by stock and split. Price history before GDELT's start can support price-feature warm-up, so do not automatically impose a second 60-session GDELT warm-up.

**Study A: core price/volume research.** Use eligible training (2013-2015), validation (2016) and test (2017) observations. Compare simple momentum and reversal baselines with a manageable model set: linear regression and a small random forest.

**Study B: event context as a modifier.** On identical eligible anchors within GDELT coverage, compare:
1. A fresh price/volume-only linear model.
2. The corresponding linear model with lagged context main effects and the predefined stock-feature/context interactions.
3. If the experiment budget allows, matched price-only and context-augmented random forests as a secondary comparison.

Keep shared feature definitions, labels, split keys and comparable tuning budgets. Do not compare Study A's longer training history directly with Study B and attribute the difference to events. An additive-news-only linear model can illustrate the cancellation mechanism; it is not the main test of event usefulness.

GDELT covers July 2015-June 2017. Establish conservative publication/availability timing rather than treating event occurrence dates as availability. Count actual eligible weeks after lag, event-feature warm-up and quality exclusions. Missing or corrupt archives are missing coverage, not zero activity.

## Evaluation plan and statistical power

Write and freeze the evaluation plan before modelling and before inspecting test results.

- Candidate primary ranking metric: within-week Spearman correlation, averaged across eligible weeks with weekly sample sizes.
- Supporting regression metrics: MAE and RMSE on matching relative targets.
- Compare Study B using paired weekly metric differences on exactly matching observations.
- Report unique weeks as well as stock rows. Hundreds of stocks sharing the same context are not hundreds of independent news histories.
- Assess uncertainty at the time/week level, accounting for temporal dependence, for example with a justified week-block bootstrap. Few weeks also limit the reliability of uncertainty estimates.
- Measured eligible weeks: Study A has 137 train / 52 validation / 51 test weeks; Study B has only 20 train / 52 validation / 26 test weeks. Shared market context and temporal dependence limit statistical power.
- Do not assume a universal expected rank correlation such as 0.01-0.03 or an uncertainty level based only on the number of weeks. Estimate uncertainty from actual results and explain the limited power.
- An estimate not distinguishable from zero is a valid, potentially inconclusive result; it does not prove the absence of an effect.
- Fit preprocessing on training data only. Select features/settings on validation, freeze, then evaluate the test set once for the declared comparisons.
- Keep a training/validation target only if its full outcome is known inside that split.
- Predefine rank-group sizes and the conversion from predictions to normalized research weights. Report missing predictions and any caps.

Treat top/bottom predicted-group source-price differences as descriptive diagnostics, not demonstrated investment profits. Avoid a broad search across many interactions or test-selected subgroups.

## Price quality, corporate actions and limitations

**Extreme moves:** Task 2 flags absolute overnight simple moves greater than 40%, measured as open(t) / close(t-1) - 1 across consecutive observed market sessions. This is a review trigger, not automatic evidence of a split or an instruction to delete/adjust a row. Also inspect large close-to-close moves, source gaps and the actual target interval. Smaller splits and genuine market moves require separate judgement.

**Apple spot check, 31 October 2026:** A bounded read-only inspection of the existing S3 CSV found:

| Observation | Source value |
|---|---:|
| AAPL open, 8 February 2013 | 67.7142 |
| AAPL close, 6 June 2014 | 92.2242 |
| AAPL open, 9 June 2014 | 92.70 |
| June 6 close to June 9 open change | approximately +0.516% |

The official [Apple split announcement](https://www.apple.com/sg/newsroom/2014/04/23Apple-Expands-Capital-Return-Program-to-Over-130-Billion/) identifies 9 June 2014 as the start of split-adjusted trading. The source values are consistent with adjustment across this event, without an artificial seven-for-one collapse. This is one spot check, not verification of every series or the complete adjustment convention. No raw data was modified and no new model-input source was introduced.

**Dividends:** The project does not add a cash-dividend series or construct total returns. Report source-price ratios and avoid claiming a verified total-return adjustment convention.

**Snapshot-selection/survivorship risk:** The supplied 505-series snapshot is not established as a point-in-time investable universe and may omit delisted/failed companies. Do not assert that every series survived to 2018 without verification. Relative targets and basket subtraction do not remove this selection problem.

## Team decisions and implementation status

The Task 3 design was frozen before test evaluation in [the evaluation plan](docs/task3-evaluation-plan.md). It was executed without test-based model changes. Before final submission, review:

- The implemented Studies A/B, timing assumptions, feature whitelist and source-price limitations.
- The frozen comparisons and their limitations: GDELT augmentation reduced held-out ranking quality; the chosen forests did not beat simple ranking baselines. Do not retune on the consumed 2017 test set.
- The generated top-decile normalized research weights, member responsibilities, Task 4 questions and final integration plan.

Task 2's executable choices are recorded in config/project.json and the pipeline specification. Any team revision must be versioned and the affected preparation rerun before modelling; do not silently change existing outputs.

The [initial proposal](docs/project-direction-proposal-20261031.md) remains a dated record. The user authorized Task 2 on daryl; [the pipeline specification](docs/task2-pipeline.md) and `config/project.json` now record the executable target, timing, eligibility and feature definitions. Actual execution evidence is retained separately. The subsequent Task 3/4 sections record the completed model training, held-out results and analytics; the dated proposal remains historical.

## Task 3 completed: models and held-out results

Twelve candidates were trained using 2013-2015 only, selected on 2016, and frozen before separate 2017 evaluation. The overall winners were forests: Study A depth 5, Study B price-only depth 3 and Study B context depth 5. Both linear/forest family winners were saved as six complete PipelineModels with training-only scalers. All six reloaded in a fresh Spark application with maximum prediction difference 0.0. All research-weight checks passed, and the actual Task 3 notebook contains four executed code cells without errors.

The primary matched linear comparison decreased mean weekly Spearman from **0.05263 to 0.02428** after adding event context/interactions; the paired difference was **-0.02834**, with exploratory four-week block-bootstrap interval **[-0.04557, -0.00807]**. The forest event comparison also deteriorated. These are fixed-experiment results, not a claim that news is universally useless or evidence of investment profits. The overall forests did not beat the simple ranking baselines. Keep the preselected models; do not switch based on test scores.

[Task 3 execution report](docs/task3-execution-20261101.md) | [Saved artifacts](evidence/task3/artifact-manifest-20261101.json) | [Rerun guide](docs/task3-runbook.md) | [Executed notebook](notebooks/Task3_Models_Executed.ipynb)

[Task 4 business analytics](docs/task4-execution-20261101.md) are now completed. The final combined notebook/fresh-session submission rerun, repeated full-project benchmark, final report and team ZIP are still pending. The first Task 3 attempt failed on missing NumPy before any fitting/test read; the successful rerun and repair are recorded honestly. Compute terminated at **09:51:35 Singapore time, 1 November 2026**.

## Task 4 completed: business analytics

Three fixed-model questions were analysed with PySpark and five named Spark SQL queries, producing 14 aggregate tables and four figures. No model was retrained, reselected or replaced. Overall Task 3 metrics were reproduced within 1e-10, the saved augmented linear score reconstructed within 1.73e-18, and all original prepared/model-output objects retained their names/sizes/ETags.

- In Study A, momentum's mean weekly Spearman was 0.04953 in low relative volume and 0.00009 in high relative volume. The grouping uses training tertiles of each stock's own historical volume ratio, not raw-volume comparisons.
- In Study B, the linear news comparison was positive in the medium-intensity subgroup (+0.01846 over eight weeks), but negative overall and in the other intensity groups. Tone groups had only 2/2/22 weeks. These are descriptive hypotheses, not a new news-gating or model-selection rule.
- Study A forest MAE was 0.02550 in high lagged range versus 0.01621 in low range, with small/mixed improvements over zero. The selected context forest remained worse than zero in both covered quarters and every range group.

Figures and conclusions retain sample sizes, weighting sensitivity, limited news histories and source-price limitations. They do not establish causality or investment profitability. [Task 4 report](docs/task4-execution-20261101.md) | [Query evidence](evidence/task4/analysis-20261101.json) | [Executed notebook](notebooks/Task4_Analytics_Executed.ipynb) | [Rerun guide](docs/task4-runbook.md).

Task 4 took 112.78 seconds for the analytics script and 126.09 seconds for the executed notebook. The cluster was verified terminated at 11:47:16 Singapore time on 1 November 2026. The final combined notebook, required median-of-three end-to-end/resource comparison, final report and team ZIP remain unfinished project-level requirements.

## Task 1 completed: four-source corpus

The official corpus was staged and audited on EMR on **30 October 2026**: **1,045 files / 13,080,675,994 bytes**, with originals preserved unchanged in S3.

| Source | Verified inventory |
|---|---|
| Prices | 1 CSV; 619,040 bars / 505 stocks; 605,887 candidate usable in-scope bars after 23 quality flags |
| GDELT | 731 ZIPs; 144,207,180 rows / 58 fields; 689 core-field flags; zero duplicate event IDs |
| SEC | Official 311 submissions / 303 inventory issuers; 156 10-K and 155 10-Q; all final checks passed |
| Wikinews | 2 history dumps; 265,900 pages / 1,954,230 revisions; 90,053 namespace-0 revisions dated 2013-2017 |

HDFS SHA-256 matched 1,044 acquisition receipts. The price CSV hash is a measured baseline without an original acquisition receipt. Final fsck was healthy. Read the [quality audit](docs/task1-quality-audit-20261030.md) for limitations and superseded checks.

- [Task 1 status and corpus locations](docs/task1-corpus.md)
- [Reproduction and recovery](docs/task1-runbook.md)
- [Verified summaries, manifest and job records](evidence/task1/)
- [Professor reference configuration](config/emr-task1-reference.json)

The cluster auto-terminated after 1,800 idle seconds. HDFS was ephemeral; S3 inputs and evidence persist. **Task 2 preparation is completed on daryl.** Actual execution outcomes are recorded in [the Task 2 report](docs/task2-execution-20261031.md) and evidence/task2/. Task 2 compute terminated at 09:18:06 UTC on 31 October 2026. Task 2 prepared the inputs; model training and saved-model reproduction were completed subsequently in Task 3. The assessed full processing benchmark remains pending.

## Structure
| Path | Purpose |
|---|---|
| scripts/ | Distributed inspection and subsequent processing |
| sql/ | Hive tables and queries |
| notebooks/ | Development notes and actual final EMR notebook export |
| config/ | Shared settings without credentials |
| docs/ | Setup, scope and data definitions |
| data/ | Acquisition instructions; bulk data excluded from Git |
| evidence/ | Small verified run records and aggregated results |
| tests/ | Synthetic checks, not project-data evidence |

## Member branches
| Member | Branch |
|---|---|
| Daryl | daryl |
| Russell | russell |
| Mowli | mowli |
| Derrick | derrick |

Clone the repository, then switch to your branch before editing:
~~~bash
git clone https://github.com/StocialAbyss/quant-kings.git
cd quant-kings
git switch daryl
~~~
Replace daryl with your assigned branch. For a fresh clone, git switch finds the matching remote branch.

Before work, save/commit your changes, fetch and merge the latest main into your own branch:
~~~bash
git fetch origin
git merge origin/main
~~~
Commit selected files and push to your branch, then open a pull request with base main and your branch as the compare branch:
~~~bash
git add scripts/inspect_stocks.py
git commit -m "Describe the actual change"
git push -u origin daryl
~~~
The commands are examples; stage the files you actually changed. Have a teammate review and resolve conflicts before merging. Avoid force-pushing shared history. If a member branch is reused after a PR, prefer a normal merge commit rather than squash/rebase, or synchronise it carefully before starting the next PR.

Branches organise work; they do not restrict who can push. Teammates must separately accept collaborator invitations. No invitations or branch-protection rules are created by this starter.

Agree on schemas and keys before dividing tasks. Avoid simultaneous edits to one notebook; keep reusable processing in scripts. Record actual contributions and AI assistance as work progresses.

## Architecture and runtime
The executed pipeline used HDFS for raw/prepared data, Hadoop Streaming for event parsing/audits, actual Hive on Tez for SQL transformations, PySpark for features and analytics, and Spark ML for complete model pipelines. Task 4 used PySpark/Spark SQL on the frozen outputs. The full combined rerun and benchmark remain pending.

Use the lecturer-issued EMR settings and bundled Spark installation. Record actual EMR/Python/Spark versions. Local checks do not replace assessed EMR execution. The synthetic CI job uses Spark 3.5.6, Python 3.11 and Java 17 on Linux.

Keep raw data, row-level audits, PEM files and credentials out of Git. Preserve model checkpoints separately for final submission.

## Implementation reference
https://spark.apache.org/docs/3.5.6/sql-data-sources-csv.html


## Sequential feature engineering — F001

Add one scalar predictor per experiment to a declared frozen reference set. Refit the reference and augmented model with identical cohorts, temporal folds, seed, ordering and hyperparameters; retain failed tests in the dated [feature experiment log](docs/feature-experiments.md). F001 (`positive_day_fraction_20`) is executed with 20 versus 21 inputs across logistic regression and boosted trees. Later features remain queued and are not stacked into F001. Use matched controls rather than historical model numbers. Save complete pipelines, reproduce their predictions and record compute cleanup. Repeated validation is exploratory development; 2017 is already consumed and is not re-evaluated. The final full-project benchmark and combined submission notebook remain outstanding.


## Independent feature batch — F002-F006

Five additional features were tested one at a time (20 reference inputs versus 21 candidate inputs), using two fixed model families and three chronological folds. The dated [feature log](docs/feature-experiments.md) and [evaluation results](evaluations.md) retain all successes and failures. Tuning requires stronger 2016 balanced accuracy and ranking than reversal20 plus balanced-accuracy improvement against the matched control in at least two folds. Repeated validation is exploratory; 2017 is not evaluated again. Default features are not silently changed. Full-project benchmarking and the final combined notebook remain separate outstanding deliverables.


## Independent feature batch - F002-F006

Five additional features were tested one at a time (20 reference inputs versus 21 candidate inputs), using two fixed model families and three chronological folds. The dated [feature log](docs/feature-experiments.md) and [evaluation results](evaluations.md) retain all successes and failures. Tuning requires stronger 2016 balanced accuracy and ranking than reversal20 plus balanced-accuracy improvement against the matched control in at least two folds. Repeated validation is exploratory; 2017 is not evaluated again. Default features are not silently changed. No candidate passed the declared gate in this batch; no hyperparameter tuning was run and the default feature set stays unchanged. Full-project benchmarking and the final combined notebook remain separate outstanding deliverables.


## Five sequential model approaches

The registered [five-approach protocol](docs/sequential-approaches.md) is executed, including explicit stopping decisions and training diagnostics. Selection uses 2014/2015; the already-exposed 2016 period supplies conditional comparisons and 2017 is not re-evaluated. Financial processing remains distributed Spark. A5 uses a frozen PipelineModel plus cross-sectional rank-blend rule; it is not a calibrated probability forecast. Earlier experiments and default model choices remain preserved. See [evaluations](evaluations.md) for the result. The final combined notebook, full-project benchmark and submission report remain separate outstanding tasks.
