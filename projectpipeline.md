> **Superseded handoff notes (written before the combined pipeline existed).** The current entry point is [SUBMISSION.md](SUBMISSION.md), and the current run guide is [docs/combined-pipeline.md](docs/combined-pipeline.md). Statements below that no combined notebook exists are out of date.

# Quant Kings: project pipeline

This is the end-to-end map for a new reader: how the corpus was collected, how distributed preparation produced model inputs, and how we evaluated the agreed downside-risk benchmark. See [projectguideline.md](projectguideline.md) for the short project decisions and [evaluations.md](evaluations.md) for the experiment ledger.

**Current choice:** risk-only logistic regression is the benchmark. Keep a 10% watchlist for like-for-like model comparisons; a 15% watchlist is an optional operating point for greater event coverage. This is a research-screening project. It has not demonstrated improved investment returns or a production trading system.


For handoff, read the checklist below, then jump to [next work in order](projectpipeline.md#next-work-in-order). The intervening sections explain the completed flow and its checks.

## Handoff: start here

The corpus, distributed preparation and downside experiments are completed and saved. **Your next task is to integrate and reproduce the agreed risk-only workflow, then finish its full-project benchmark and submission.** You do not need to recollect the corpus or repeat every model search.

1. Start from the current `main` branch and create your own integration branch. The team README is preserved; this document and the guideline are the project handoff entry points.
2. Read the short [guideline](projectguideline.md), this pipeline, then the latest section of [evaluations.md](evaluations.md). Older task notebooks and `config/project.json` include the previous continuation/reversal design; they are not the current downside specification.
3. Obtain the private handoff items below before launching compute. Public documentation is not a complete credential or input-location bundle.
4. First reproduce the saved benchmark on the saved prepared table. Then build the combined raw-to-output notebook and run the assessed resource/runtime comparison.

```bash
git clone https://github.com/StocialAbyss/quant-kings.git
cd quant-kings
git switch main
git switch -c handoff-integration
```

Use your existing checkout instead of cloning again if one is already available. The branch name above is an example for new integration work; it is not an existing completed deliverable.

### Private items the project owner must hand over

| Item | Why it is needed |
| --- | --- |
| Approved AWS access and private input plans | Locate the recorded corpus and outputs and run the project with the intended permissions |
| Selected raw manifest, hashes and exact object versions | Restore the same 1,045 originals rather than wildcarding extra/old files |
| Cleaned prices, cutoff audit and prepared downside table locations | Reuse completed preparation and reproduce the current model cohort |
| Saved risk-only pipeline and probability/alert references | Check the benchmark before changing or retraining anything |
| Unmodified executed notebooks, full logs and resource records | Review actual execution and retain submission evidence |

These are access/configuration handoff requirements, not missing corpus acquisition. Get them through the project's private access arrangements; keep credentials and detailed account/resource identifiers out of GitHub. The experiment plans/source versions must agree with the saved artifacts; do not invent replacement paths.

### File map for the next person

| Start with | What it is for |
| --- | --- |
| [projectguideline.md](projectguideline.md) | Current agreed objective, benchmark, optional watchlist and remaining work |
| [evaluations.md](evaluations.md) | Results and rejected approaches; the latest agreement takes precedence over old selections |
| [scripts/task2/run_pipeline.py](scripts/task2/run_pipeline.py) | Existing staging, Streaming, Hive and Spark preparation orchestration |
| [scripts/recovery/downside_features.py](scripts/recovery/downside_features.py) | Current downside labels, history and maturity rules |
| [scripts/recovery/downside_sparse.py](scripts/recovery/downside_sparse.py) | Risk-only pipeline settings, including the 200-iteration cap |
| [scripts/recovery/downside_metrics.py](scripts/recovery/downside_metrics.py) | Alert selection, exact AP/AUC and evaluation summaries |
| [scripts/recovery/run_downside_decisions.py](scripts/recovery/run_downside_decisions.py) | Latest threshold comparison, model scoring and fresh-reload checks |
| [notebooks/Downside_Decisions.ipynb](notebooks/Downside_Decisions.ipynb) | Reusable experiment example; published outputs removed, executed original private |
| [notebooks/Task2_Corpus_Pipeline.ipynb](notebooks/Task2_Corpus_Pipeline.ipynb) | Earlier preparation rerun template, not the finished combined downside notebook |
| [the continuation archive](projectguideline-continuation-archive-20261102.md) | Historical context, not the active target/model instructions |

There is currently **no single finished launcher/notebook that runs the whole agreed downside project from raw inputs**. The historical executors rerun their own experiments; do not assume that running every old executor is the intended final pipeline.

## Flow at a glance

```mermaid
flowchart TD
    A["Task 1: four-source corpus"] --> B["Verify manifest and stage selected originals in HDFS"]
    B --> C["Hadoop Streaming: parse and aggregate GDELT"]
    C --> D["Hive on Tez: event tables, rolling features and audits"]
    B --> E["PySpark: clean prices and build cutoff audit"]
    B --> F["SEC and Wikinews: preserved corpus assets"]
    D --> G["Earlier price/context studies: preserved"]
    E --> G
    E --> H["PySpark: downside labels and historical features"]
    H --> I["Fit or reload risk-only logistic pipeline"]
    I --> J["Evaluate scores and form 10% / optional 15% watchlists"]
```

The active model follows the price branch. GDELT processing satisfies a real corpus-processing role and supported earlier context experiments; GDELT, SEC and Wikinews are not inputs to the current one-feature benchmark. The professor's Q&A permits choosing a dataset subset that fits the objective.

## 1. Create and verify the corpus — Task 1

Use the datasets supplied in the brief and the lecturer's exact SEC inventory. Preserve originals and their provenance before building features.

| Corpus source | What was acquired | Role in the current project |
| --- | --- | --- |
| Stock prices | One supplied OHLCV CSV; 619,040 original rows | Source of active predictors and downside outcomes |
| GDELT 1.0 Events | 731 daily ZIPs, July 2015-June 2017 | Distributed event processing and earlier context experiments |
| SEC filings | 311 complete submissions from the official 303-issuer inventory: 156 annual and 155 quarterly reports | Preserved source collection; no unsupported ticker mapping is assumed |
| Wikinews | Two October 2026 XML history dump parts | Preserved and XML-validated; no current predictive features |

The selected corpus contains **1,045 originals / 13,080,675,994 bytes**. The manifest records selected files, byte sizes and acquisition hashes. Names and sizes matched the staged files; 1,044 hashes matched acquisition receipts. The price CSV matched its recorded baseline hash, which is not a publisher-authenticity claim.

Checks included complete ZIP reads, price-row checks, SEC submission/header checks, full Wikinews XML parses and HDFS health. Use the official SEC collection, not the superseded seeded sample or every object found under an old storage prefix.

Persistent originals and outputs are held in project object storage. HDFS belongs to a temporary cluster and must be restored on a fresh session. The completed audit is documented in [Task 1 corpus](docs/task1-corpus.md); its dated statements about later tasks describe that historical checkpoint.

## 2. Stage inputs and perform distributed preparation — Task 2

Restore only manifest-selected originals to HDFS and verify their names, sizes and recorded hashes. Keep raw, accepted, rejected, audit and prepared outputs separate. Downloading and staging are recorded separately from processing time.

| Engine | Actual work completed | Main output |
| --- | --- | --- |
| Hadoop Streaming | Mapper reads GDELT archive members; reducer aggregates valid category partials | Daily summaries, rejected records and archive audit totals |
| Hive on Tez | Registers event outputs, reconciles counts, writes structured/ORC tables and rolling event context | Queryable event, rejection, audit and feature tables |
| PySpark | Validates prices, preserves rejection reasons, builds the observed session calendar and weekly cutoff audit | Cleaned price table and history/eligibility audit |

**Price cleaning runs in Spark, not in the Streaming mapper.** Hive execution was actual Hive on Tez; Spark SQL alone was not substituted for the Hive requirement.

Price preparation accepted **605,887 of 605,910 in-scope rows**, rejecting 23 and recording 13,130 rows outside scope. GDELT processing accepted **144,206,491 of 144,207,180 rows**, retaining 689 rejected records with provenance. Compressed archive members are streamed rather than materialising the entire expanded event corpus in HDFS.

The original preparation also produced Study A price/volume and Study B matched price/context tables for continuation/reversal research. Hive used 35 archive days for recent-seven/prior-28-day context. Those tables and their old return targets remain historical outputs. **The downside task reuses cleaned prices and cutoff/history audit fields, then builds its own labels; it does not reuse the old continuation labels.**

Implementation: [pipeline runner](scripts/task2/run_pipeline.py), [Streaming mapper/reducer](scripts/task2/gdelt_stream.py), [Hive SQL](sql/02_task2_events.sql), and [Spark preparation](scripts/task2/prepare_features.py). See [Task 2 execution](docs/task2-execution-20261031.md) for the measured historical run.

## 3. Define a forecast row and its downside outcome

One row represents one eligible stock at one weekly forecast cutoff. The anchor is the first observed panel session in each Friday-Thursday bucket; a holiday can shift it. The cutoff is 00:00 UTC on that anchor date, and predictors end at the preceding completed session. The observed panel supplies the calendar; it is not a separately verified exchange calendar.

For an entry-session opening reference of 100:

- **Positive:** at least one of the next 20 session closes, including the entry session's close, is 95 or lower. A later recovery does not erase this event.
- **Negative:** all 20 consecutive sessions are observed and every close stays above 95.
- **Unavailable:** the required entry/path is missing, contains a genuine session gap, or crosses the evaluation-year boundary. Do not label it as safe.

The entry open defines the future outcome; it is not a predictor or a guaranteed executable fill. The target measures a closing-price loss from entry, not an intraday low, peak-to-trough drawdown or total return.

Training waits until the entire 20-session window has matured, even if a loss was observed earlier. A training label must finish strictly before its evaluation-year boundary. Historical event-frequency candidates likewise used only fully matured past windows. Overlapping stock-week windows are not independent crashes or trades.

[downside_features.py](scripts/recovery/downside_features.py) implements the new labels, historical features, eligibility joins and maturity filters. The prepared downside table has **92,803 unique forecast rows** across its retained years. We keep the same frozen eligibility cohort for fair comparisons, even when the risk-only model needs fewer inputs than earlier candidates.

## 4. Fit the risk-only benchmark — Task 3

The sole predictor is:

`log_sigma_20 = log(max(sigma_20, 1e-8))`

Here, `sigma_20` is the sample standard deviation of the most recent 20 valid daily log close-to-close changes, all known before the cutoff. Historical variability is a predictor; the outcome remains a one-sided loss event.

The complete saved Spark pipeline performs the log transformation, assembles the feature, applies training-fitted mean/std scaling, and fits binary logistic regression. The current risk-only reference uses ridge regularisation **0.01**, elastic-net parameter **0**, tolerance **1e-8** and maximum **200 iterations**. Classifier standardisation is disabled because scaling is already a pipeline stage. [downside_sparse.py](scripts/recovery/downside_sparse.py) records this specification.

All financial row preparation, model fitting and evaluation run in distributed Spark. Only compact aggregate results are processed locally for reporting. Complete saved pipelines preserve preprocessing for later scoring; a fresh-session reload does not refit the scaler or classifier.

## 5. Compare models in chronological order

| Assessment year | Training outcomes must finish before | Cutoff forecasts | Evaluated outcomes | Downside events |
| --- | --- | ---: | ---: | ---: |
| 2014 | 1 January 2014 | 25,061 | 23,083 | 5,966 |
| 2015 | 1 January 2015 | 25,342 | 23,339 | 8,152 |
| 2016 | 1 January 2016 | 26,220 | 24,212 | 7,283 |

Training expands chronologically. Comparisons use 2014/2015 to select candidates and freeze their settings before their 2016 fits. All three years had already been examined during earlier work: **2016 is development assessment, not a restored untouched test set**. The downside studies performed no new 2017 evaluation.

We compared logistic regression, random forests and boosted trees; repeated seeds/ensembles; individual feature additions; regularisation; shorter training histories; monthly refitting; and the final reduced-input tree grid. Historical selection records remain intact. The agreed benchmark is now risk-only because the alternatives did not establish a consistent improvement. Its 2016 ordering is identical to ranking by historical sigma alone; a learned probability mapping is not evidence of better stock ordering than that rule.

The [evaluation ledger](evaluations.md) holds the experiment results. The latest [threshold/tree report](docs/downside-decisions.md) records all eight shallow-tree configurations and why the selected diagnostic model was rejected.

## 6. Evaluate forecasts and choose the review budget — Task 4

| Metric | What it answers |
| --- | --- |
| Mean weekly average precision (AP), primary | Are downside-event stocks concentrated near the top of each week's ranking? |
| ROC-AUC | How well are event and non-event forecasts separated? |
| Precision | Of flagged forecasts with known outcomes, how many experienced the event? |
| Recall | Of all observed event forecasts, how many were flagged? |
| Brier score, lower is better | How close were predicted probabilities to the observed outcomes? |
| Alert-decision accuracy | How many event/non-event decisions were correct at that review budget? |

AP/AUC/Brier are averaged by week; reported precision, recall and ordinary accuracy pool confusion counts. AP is exact non-interpolated average precision with score ties handled as groups. AP 0.4094 does not mean 40.94% accuracy. A no-event classifier achieved 69.92% accuracy in 2016 while catching no events, so ordinary accuracy is secondary.

Uncertainty comparisons use paired circular eight-week blocks and 2,000 resamples. They account for some temporal dependence but remain conditional on exposed data and the wider model search.

| 2016 outcome | Risk-only, top 10% | Risk-only, optional top 15% | Selected shallow tree, top 10% |
| --- | ---: | ---: | ---: |
| Mean weekly AP | 0.4094 | 0.4094 | 0.3914 |
| Precision | 44.94% | 43.01% | 43.55% |
| Recall | 15.12% | 21.57% | 14.64% |
| Alert-decision accuracy | 68.90% | 67.81% | 68.61% |
| Brier | 0.2083 | 0.2083 | 0.2124 |

The 15% budget passed the predeclared research guardrails: mean early recall gain of at least two percentage points, no early-year recall decline and no year's precision loss above two points, followed by 2016 confirmation. It increases coverage and review workload, not predictive ranking. These guardrails are not measured analyst costs or proof of an economically optimal budget.

## 7. Produce the analyst watchlist

Score **every cutoff-eligible stock** first. Sort by risk score descending, then ticker for ties. Flag the top `ceil(fraction * eligible_stock_count)` names: use 0.10 for standard model comparisons or the optional 0.15 operating point. For 500 eligible names this means 50 or 75 alerts.

Persist stock identifier, anchor date, risk score/event probability and alert flag. Select alerts before filtering for known future outcomes; keep counts for unavailable alert outcomes. In 2016 the 15% setting issued 3,954 cutoff alerts, of which 3,653 had evaluable outcomes. Future labels belong to offline evaluation, not live watchlist generation.

The output is a research-review queue, not an instruction to sell or a portfolio allocation. An earlier price-only business-policy study did not establish improved returns; its 2015 ledger was blocked by missing execution quotes. The current 15% watchlist has not received a new portfolio-policy test.

## 8. Save, reload and verify the work

Persist immutable inputs, cleaned/prepared tables, full Spark pipelines, forecast references, selections, metrics and executed notebooks before shutting down the cluster. Preserve source versions, input inventories, count reconciliations, actual Hadoop/Hive/YARN execution evidence and HDFS health checks. Detailed operational identifiers and storage addresses remain private.

A fresh Spark application loads the saved pipelines and reproduces the forecasts and alert budgets. Require matching keys, maximum probability difference no greater than 1e-10 and identical alert flags. The latest final predictors reproduced with zero probability error and zero changed alerts; source CI passed 104 tests. Both recent study runs terminated and removed their compute/data volumes.

For navigation: [pilot executor](scripts/recovery/execute_downside.py) creates the original downside table/model experiment; [risk-first executor](scripts/recovery/execute_downside_sparse.py) records the current risk reference; [decision-study executor](scripts/recovery/execute_downside_decisions.py) evaluates budgets and the tree follow-up. These are separate historical experiments with private input plans and fresh run IDs, not one combined project launcher. [Downside_Decisions.ipynb](notebooks/Downside_Decisions.ipynb) is a reusable copy with execution outputs removed; its unmodified executed original is retained privately.

## Resources and the assessed runtime

Use the authorised paid AWS account within the allowed budget and the professor's reference configuration:

- EMR 7.10.0; one primary and two core m5.xlarge nodes; no task nodes or autoscaling.
- 30 GiB root volumes, separate from one 200 GiB gp3 data volume per core; 3,000 IOPS and 125 MiB/s.
- HDFS replication 2; about 200 GiB logical worker capacity before filesystem/shuffle headroom from 400 GiB physical data storage. Record any actual EMR scratch volumes separately.
- Two Spark executors, each two cores and 6 GiB heap; dynamic allocation disabled.

For the assessed 60-minute run, measure **staged raw inputs through Streaming, actual Hive, downside preparation, training and final outputs**. Record downloading, cluster startup and object-storage-to-HDFS staging separately, as the Q&A excludes them. Existing preparation and saved-input model timings do not prove the whole project meets the limit.

The remaining resource comparison must use identical inputs/output checks per configuration, report medians of three runs, measured memory/storage use and workload-growth trade-offs. If the full workload cannot meet the limit, identify bottlenecks and justify an enhanced resource plan.


## Next work, in order

### A. Reproduce the existing baseline before modifying the pipeline

Use the recorded environment and private input plan on EMR. For synthetic checks, follow the repository CI environment; on EMR use its bundled Spark rather than installing another Spark distribution. Check the current CI result before a full run.

Load the saved downside table and complete saved risk-only pipeline. Confirm unique stock/date keys, historical features before cutoff and the recorded cohort counts in Section 5. Reproduce its saved probabilities within 1e-10 and its alert flags exactly. Confirm the 10% reference and optional 15% results in Section 6. This is a saved-model check, not a new model-selection round or the assessed raw-data runtime.

### B. Assemble the combined notebook and helpers

Create one new combined `.ipynb` for the current direction, using the existing helpers in this order:

1. Environment/configuration checks and raw-manifest verification.
2. Restore selected originals to HDFS, recording staging separately.
3. Actual GDELT Hadoop Streaming and actual Hive on Tez processing/audits.
4. Spark price cleaning and cutoff/history audit, preserving rejection records.
5. New downside labels and past-only features; do not reuse old return labels or future-based eligibility exclusions.
6. Chronological risk-only training with training-fitted preprocessing, then standard 10% evaluation and optional 15% watchlist generation.
7. Save complete models, predictions, count reconciliations, metrics and final review outputs.
8. Fresh-session model reload, execution evidence, notebook export, persistence verification and resource cleanup.

Start integration using saved preparation outputs to check the new downside path cheaply; then verify the full raw path. Both paths must agree on the same input versions, forecast keys, labels and evaluation counts. Keep the inherited frozen cohort when using only one predictor; shortening its eligibility history would change the comparison population.

**Done when:** the combined notebook executes in a fresh EMR session without hidden laptop state, helper paths are documented, the genuine executed export is retained, complete pipeline checkpoints reload, and every table/claim maps to retained evidence. If results differ, reconcile inputs, keys, boundaries and settings before changing the model to chase the old score.

### C. Complete the assessed benchmark

Use the timing boundary and reference resources above. Compare the reference with a justified alternative using identical inputs and output checks. Run three repetitions per compared configuration, disclose cache conditions, and report median end-to-end/stage times, actual input/output sizes, memory/storage use and workload-growth behaviour. Include persistence/orchestration consistently in wall time; do not present a saved-input scoring run as raw-to-output performance.

**Done when:** the full downside workflow has measured results, repeated resource comparisons are reproducible, all required engines have execution evidence, and any failure to meet 60 minutes has documented bottlenecks and a justified resource plan.

### D. Finish the report and handoff/submission package

Explain the downside objective, corpus roles, cleaning, model choices, results and limitations using the agreed benchmark. Retain negative experiments in the evaluation ledger. State that 15% improves review coverage at lower precision/accuracy, without claiming profitable trading or independent test confirmation.

Follow the brief's report structure and word limit. Package the report, combined executed notebook, helper/setup instructions and complete model checkpoints. Document team contributions and AI assistance as required. Exclude credentials and raw corpus copies from the submission archive. Verify all files and instructions from a fresh session before handing over.

**Avoid these common handoff mistakes:** treating a template as an executed notebook; submitting old continuation/reversal results as downside results; calling a historic preparation time the full-project runtime; using future outcome availability to select alerts; or interpreting analyst-review flags as portfolio weights.

## Completion boundary

| Component | Current status |
| --- | --- |
| Four-source corpus and integrity checks | Completed |
| Actual Streaming, Hive and Spark preparation | Executed and preserved |
| Downside labels, models, evaluation and reload checks | Completed as separate development experiments |
| Agreed risk-only benchmark and optional 15% review point | Adopted as the current project direction |
| One integrated fresh-session notebook/helper bundle for this direction | Pending |
| Repeated full raw-to-output resource/runtime and growth benchmark | Pending |
| Final report and submission package | Pending |

Earlier continuation/reversal notebooks and plans are historical work, preserved in the [archived guideline](projectguideline-continuation-archive-20261102.md). They are not relabelled as downside results. The final integration must bring the completed stages together without claiming that the older target, separate pilots or existing runtimes already fulfil the new end-to-end submission.
