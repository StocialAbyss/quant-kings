# Quant Kings — INF2006 Big Data

A reproducible AWS EMR pipeline that turns 13.1 GB of raw prices, news events, filings and wiki history into a weekly downside-risk watchlist for 505 S&P 500 stocks, built with HDFS, Hadoop Streaming, Hive on Tez, PySpark and Spark ML.

Start with [SUBMISSION.md](SUBMISSION.md) for the definitive notebook, saved models and evidence, and [docs/submission-rerun.md](docs/submission-rerun.md) to rerun the project on a fresh cluster.

## What we are trying to achieve

A risk team covering about 500 large US stocks can review only a few dozen names a week. We ask which stocks are most likely to fall sharply soon, so that analysts' review time goes where it is most needed. These are model diagnostics for allocating attention, not claims of investment returns.

We set three questions:

1. **Downside watchlist (Task 3).** Can a model trained on 2013–2015 make each week's top 10% of stocks hold more future 5% drops than chance and simple rules?
2. **Peer-relative ranking (Task 3B).** Do reversal rules or learned models rank next-week relative performance better than chance?
3. **Business analytics (Task 4).** Where is the watchlist reliable against the baseline? Does unusual volume add risk beyond volatility? Is risk different in negative or busy news weeks?

## How the project works

One notebook, [notebooks/QuantKings_Combined_Pipeline.ipynb](notebooks/QuantKings_Combined_Pipeline.ipynb), runs every stage in order on a fresh EMR 7.10.0 cluster (one primary and two core `m5.xlarge` nodes), from the S3 originals to exported outputs, charts and reproduction checks.

![End-to-end data flow and technologies](docs/figures/pipeline-data-flow.png)

*End-to-end data flow. The Task 4 report now draws six charts; the diagram predates the sixth.*

## The steps we take

### 1. Build the corpus (Task 1)

We stage 1,045 original files (13,080,675,994 bytes) in S3, copy them to HDFS with replication 2, and verify every size and all 1,044 available acquisition-receipt hashes against [evidence/task1/raw-manifest.jsonl](evidence/task1/raw-manifest.jsonl). The price file has a separately documented source/reacquisition hash.

| Source | Files | Size | Raw records |
| --- | ---: | ---: | --- |
| Daily prices (`all_stocks_5yr.csv`) | 1 | 29.6 MB | 619,040 bars, 505 tickers |
| GDELT 1.0 daily events | 731 | 9.61 GB | 144,207,180 rows |
| SEC EDGAR complete submissions | 311 | 2.78 GB | 156 10-K and 155 10-Q from 303 issuers |
| English Wikinews history | 2 | 0.66 GB | 1,954,230 revisions |

The quality audit ([docs/task1-quality-audit-20261030.md](docs/task1-quality-audit-20261030.md)) leaves 605,887 usable price bars after removing 13,130 out-of-scope rows and 23 invalid ones. Prices and market-wide GDELT feed the models. SEC filings and Wikinews are staged and audited but not modelled, because no verified mapping to the tickers exists. Schemas, units and join keys are in [docs/data-dictionary.md](docs/data-dictionary.md).

### 2. Build the data pipeline (Task 2)

| Stage | Engine | Work |
| --- | --- | --- |
| Stage originals | HDFS, DistCp, Spark | Copy 1,045 files from S3 and check hashes in parallel |
| Parse GDELT | Hadoop Streaming | A Python mapper reads each ZIP; a reducer sums daily counts, tone and conflict shares, keeping rejected rows |
| Event features | Hive on Tez | External tables over the Streaming output, ORC tables, 35-day rolling features |
| Prices and labels | PySpark | Clean prices; build features, weekly labels and chronological splits; join the Hive event tables |

The splits are chronological: train on outcomes matured by 2015, validate on 2016, evaluate on 2017. An outcome that crosses a split boundary is excluded, not reassigned. Leakage controls are enforced in code and checked in every run: features end at the last completed session, GDELT counts as available two days after it was added, and scaling is fitted on training rows only.

### 3. Train and evaluate the model (Task 3)

For each stock and weekly cutoff, the model predicts whether any of the next 20 closes falls at least 5% below the entry-session open. Each week's top 10% of names by probability form the watchlist; selected names share review attention equally and the rest get none.

The frozen model, `S0_risk_only`, is a Spark ML logistic regression on log 20-session volatility. Its monotonic probability mapping preserves the raw-volatility ranking; the fitted component supplies probability estimates. Selected names receive review weight `1/k` within a week and the rest receive zero. A simple simulation shows why volatility alone carries so much of the signal: with identical zero-drift random walks, a volatile stock crosses the 5% line far more often than a calm one.

![Simulated paths: a volatile stock drops 5% far more often than a calm one](evidence/significance/monte-carlo-paths.png)

*Illustration, not a project result: 1,000 simulated paths per panel, scored with the project's target. Source: [scripts/pipeline/monte_carlo_paths.py](scripts/pipeline/monte_carlo_paths.py).*

Candidates were compared on expanding folds (2014, then 2015) under pre-registered rules, and 2016 confirmed the choice. Adding inputs never beat the one-input model in both early years, so the simplest model was frozen ([docs/downside-decisions.md](docs/downside-decisions.md)).

#### The guys who solved the market

We tried eight-input logistic models, random forests, sixteen shallow gradient-boosted trees and, later, neural networks. One input, volatility, kept winning.

> A person who thinks all the time has nothing to think about except thoughts.

<img width="1280" height="720" alt="monkey-thinking-meme-hero" src="https://github.com/user-attachments/assets/d6a00aaf-7838-46dc-88f3-346580ebca68" />

*Us, after every extra feature lost to log volatility.*

### 4. Analyse the results (Task 4)

[sql/05_task4_downside.sql](sql/05_task4_downside.sql) runs on Hive on Tez in every run and fits nothing: it reads the saved forecasts, the baseline alerts and the GDELT event features. Cut points come from 2016, and Hive's counts must equal the Spark evaluation before the run can pass.

### 5. Verify and time every run

Each run refits the model from raw data, reloads the saved `PipelineModel` in a fresh Spark application without fitting, and compares its results with the committed records. The definitive run of the submitted source, `submission-full-20261116-1` on 16 November 2026, executed all 20 code cells without error, passed every reproduction check and took 2,157 seconds of processing ([docs/submission-execution-20261116.md](docs/submission-execution-20261116.md)).

## What we found

### The watchlist beats chance, but not the best simple rule

On 2017, the frozen model reached a mean weekly average precision (AP) of **0.313**, against **0.209** for chance. Of about 50 names reviewed a week, 18.6 went on to drop, against 10.5 for random picks. But each stock's own drop history (`history_frequency`) scored **0.339**, reversing the model's lead in 2014–2016.

![Model against the drop-history baseline, 2014 to 2017](docs/figures/model-vs-baseline-2014-2017.png)

Resampling tests on the saved scores back both halves of that statement. Both rankings sit far outside 1,000 within-week label shuffles (p = 0.001), while the gap between them is not firmly established in either year (p = 0.09 for 2016, p = 0.06 for 2017).

![Resampling tests: both rankings beat chance; the gap between them is not established](evidence/significance/significance-tests.png)

We report this result rather than switch models after seeing 2017. One caveat on independence: 2017 had been inspected in earlier, abandoned project work, so it is a near-independent test, and later 2017 analyses (the neural network, recalibration) are labelled exploratory.

### The watchlist is, in effect, a volatility screen

The model's ranking equals the ranking by raw volatility; the logistic step only supplies probabilities. In 2017, 98.5% of its alerts were high-volatility names, where its precision (36.8%) barely exceeds that group's own event rate (34.1%) while the baseline reached 46.0%.

![Watchlist precision by quarter and volatility tercile](evidence/project/submission-full-20261116-1/task4/task4-q1-reliability.png)

From the same 2,423 alerts in 2017, the baseline found 126 more events (1,017 against 891).

![2017 confusion counts at the 10% alert budget](evidence/project/submission-full-20261116-1/task4/task4-q1-confusion.png)

### The ranking held in 2017, but the probability level did not

The realised event rate rose through all ten probability deciles in 2017, yet forecasts averaged 27.1% against 20.9% realised. In 2016 the two agreed (30.5% against 30.1%). 2017 was simply a calmer year.

![Calibration by probability decile, 2016 and 2017](evidence/project/submission-full-20261116-1/task4/task4-q1-calibration.png)

### Unusual volume adds risk only among volatile stocks

The highest relative-volume fifth had slightly more events than the lowest (22.6% against 20.7% in 2017), and almost all of that gap sits in high-volatility stocks. Heavy trading in a volatile stock is a modest extra warning, not an independent signal.

![Event rate by relative-volume fifth, overall and within volatility terciles](evidence/project/submission-full-20261116-1/task4/task4-q2-volume.png)

### Negative-news weeks carried more risk in 2016, and 2017 cannot confirm it

In 2016 the most negative-tone weeks had a 35.2% event rate against 23.8% in the most positive. GDELT coverage ends on 30 June 2017, leaving 26 weeks and only 2 negative ones, so 2017 cannot test this. These are associations over a few dozen weeks, not causal effects.

![Event rate by GDELT tone and event intensity](evidence/project/submission-full-20261116-1/task4/task4-q3-news.png)

### Peer-relative ranking did not hold out of sample

The pre-declared 20-session reversal rule won 2016 (information coefficient 0.026, p = 0.001) but was at chance in 2017 (0.003, p = 0.30). Details are in [docs/task3b-peer-relative.md](docs/task3b-peer-relative.md).

### Runtime grows in a straight line with GDELT input

Across 12 reference runs at four input sizes, processing takes 818 s plus 1.74 s per GDELT archive (R² 0.997). The full workload has a median of 34.8 minutes on the reference cluster; the Python Streaming parser is the bottleneck. Eight concurrent maps cut that by 9.5% on the same hardware ([evidence/cost/cost-summary.md](evidence/cost/cost-summary.md)).

![Processing time against GDELT archives parsed](docs/figures/scaling-gdelt-archives.png)

*The 12-run series and the hollow point come from the 10–11 November source versions. The 16 November run is a single verification run, not part of this benchmark.*

## Conclusions

1. **Downside watchlist:** yes against chance, not clearly against the strongest simple rule. The simplest model survived every pre-registered comparison, and a stock's own drop history carries information that volatility misses.
2. **Peer-relative ranking:** the validation-selected rule did not hold in 2017.
3. **Analytics:** the watchlist steers analysts to volatile names, which is defensible but not sufficient on its own.

## Limitations

- 2017 was excluded from fitting the frozen downside model but had been inspected in earlier project work; it is not an untouched holdout. Later neural and recalibration studies are exploratory. Per-run markers prevent accidental repeated execution, not prior research exposure.
- One validation year chose the model, and the leading simple rule changed between 2016 and 2017.
- The 505 tickers are a survivor universe, and price adjustments were checked only for reviewed jumps.
- GDELT is market-wide and ends in mid-2017; SEC filings and Wikinews are not linked to tickers.
- Overlapping 20-session outcomes make weekly results dependent; block resampling only partly addresses this.

## Reproduce and check

```bash
python3 -m unittest discover -s tests -v
python3 scripts/verify_report_numbers.py
python3 scripts/build_submission.py --check --technical-only
python3 scripts/build_submission.py --report /path/to/report.pdf --out submission/QuantKings.zip
```

The unit tests use synthetic data and local Spark; they are not EMR evidence. The number verifier recomputes 109 report figures from the evidence files. To rerun the pipeline itself on EMR, follow [docs/submission-rerun.md](docs/submission-rerun.md).

Labelled redacted copies of the 16 November stage logs, hashes of their private originals, and a derived [22-query Hive index](evidence/project/submission-full-20261116-1/hive-query-index.json) are included. Verify them with `python3 scripts/pipeline/execution_evidence.py --evidence evidence/project/submission-full-20261116-1 --check`. Collect saved evidence and matching models with `QK_BUCKET=your-bucket bash scripts/pipeline/collect_submission_evidence.sh`; the selected run defaults to the submission manifest. This collection/indexing update does not change the original execution record or require another cluster.

## Where things are

| What | Where |
| --- | --- |
| Entry point and evidence map | [SUBMISSION.md](SUBMISSION.md) |
| Editable notebook | `notebooks/QuantKings_Combined_Pipeline.ipynb` |
| Definitive executed notebook | `evidence/project/submission-full-20261116-1/` |
| Saved Spark ML models | `models/downside/S0_risk_only/`, `models/task3b/` |
| Pipeline code and Hive queries | `scripts/`, `sql/` |
| Dated run evidence | `evidence/` |
| Design notes and runbooks | `docs/` |
