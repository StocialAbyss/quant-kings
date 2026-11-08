# Downside-event prediction: corpus-only pilot

Registered 2 November 2026 at 15:01:11 UTC (23:01:11 Singapore). The user authorised this change of prediction task on `daryl`. Preserve the entire continuation/reversal history, existing corpus and cleaning pipeline. Main and its README remain unchanged.

## Business problem

A research team monitoring the supplied stock universe needs to identify holdings with elevated near-term loss risk and prioritise limited review capacity. Predict the probability that a stock's **closing price falls at least 5% below its entry-session opening price at any point over 20 consecutive observed sessions**, including the entry session.

The forecast cutoff stays 00:00 UTC at the first observed session in each existing Friday-Thursday bucket. Features end at the previous completed session. Entry-session opening price is used only to define the hypothetical future label, not as a predictor. This is an absolute source-price loss event, not relative outperformance, a peak-to-trough drawdown, intraday low, total return or overall variability forecast. Historical variability can be a predictor while the target remains one-sided loss.

Use the original cleaned OHLCV and past audit fields only. No new data or unsupported issuer/ticker joins. GDELT, SEC and Wikinews remain inventoried corpus assets; they are not automatically useful predictors of this task. Data calendar is the observed panel, not a verified exchange calendar. Price adjustment and corporate-action limitations remain applicable.

## Labels, availability and features

- Positive: at least one of the 20 closing prices is <= 95% of the entry-session opening price.
- Negative: all 20 consecutive sessions are observed and none crosses the closing-price threshold.
- Unavailable: missing entry, incomplete horizon, genuine session gap or horizon crossing the evaluation-year boundary. Never fill these labels with zero. Even an early observed loss waits for the full 20-session horizon in the uniform label-availability convention.
- Training includes only complete horizons ending strictly before the validation year. This purges overlapping future outcomes at fold boundaries. Features and alert selection never depend on future availability.
- Historical event frequency uses the latest 60 *matured* 20-session labels available by the history date, requiring at least 20. Overlapping windows are not independent observations. No in-progress future window enters the frequency feature.
- Small eight inputs: raw 5/20-session moves, 20-session historical variability, negative-change RMS, distance below the historical 60-session closing high, relative volume, daily range and matured event frequency.
- Expanded fourteen add raw 60-session move, relative 5/20-session moves, negative-day fraction, last intraday move and last overnight gap.
- Retain flat past movements; the old continuation label's flat-trend exclusion does not define downside eligibility. Drop old future-target fields before building the new task.

## Models, comparisons and predeclared selection

Four fixed candidates: logistic regression on eight inputs (ridge .01); GBT on eight inputs (depth 2, 30 iterations); random forest on eight inputs (60 trees, depth 3); GBT on fourteen inputs (depth 2, 30 iterations). StandardScaler and VectorAssembler are saved with the complete model. Seed 1234; minimum tree node 50, subsampling .8. No oversampling or class weighting in this initial probability pilot.

Fit all four on train-through-2013/evaluate-2014 and train-through-2014/evaluate-2015. Select by mean weekly average precision over those two folds, then pooled recall at the fixed alert budget, then ID. Evaluate the selected model and the predefined logistic reference on 2016; if logistic is selected, do not fit it twice. Maximum **10 fits**, enforced in code. Do not select a different model or loss threshold using 2016. No new 2017 evaluation. Prior exposure of 2016/2017 means this remains exploratory new-target development, not a restored independent holdout.

Baselines: training-only global event prevalence; never predict an event; each stock's matured historical event frequency; historical price variability ranking; recent-loss ranking. Select the main heuristic comparison using 2014/2015 AP; report the strongest observed 2016 heuristic separately as context.

## Evaluation and business output

The business output is a top-10% weekly risk-review list. Rank all cutoff-eligible names by score descending, ticker tie break, select ceil(10% x eligible names), then evaluate where complete labels are available. Count all unavailable outcomes and unavailable alert outcomes. Constant global/never-event baselines issue no alerts because they cannot differentiate stocks.

Primary metric: **mean weekly non-interpolated average precision**, with exact tie groups and the number of valid event weeks. Report pooled AP, ROC-AUC, alert precision and recall, precision lift over event prevalence, balanced accuracy at the alert budget, confusion counts, Brier score and calibration bins. Ordinary accuracy is secondary and cannot be compared with the old task's accuracy. AP is not trapezoid-interpolated PR area. No-event weeks have undefined AP and are counted explicitly. Brier is unavailable for uncalibrated heuristic ranking scores; it is reported for probabilistic forecasts and frequency baselines.

Compute paired circular eight-week block intervals (2,000 resamples, seed 1234), recognising the overlapping four-week target. Call the prototype a credible improvement only if selected-model AP beats the strongest 2016 heuristic, alert recall is at least as high, Brier is no worse than the global-frequency baseline and the paired AP interval has a positive lower bound. Always report point results and uncertainty, even if this check fails.

The selected model also produces normalized **research-attention weights** on the risk-review list, summing to one per cutoff. These allocate review attention; they are not investment portfolio weights. This pilot does not demonstrate prevented losses, an optimal portfolio or executable profits.

Flag complete target windows containing a daily close change beyond +/-40%. Report sensitivity excluding such windows on identical model comparisons, without treating this future quality flag as a permissible deployment screen. Keep the main label cohort unchanged.

## Resources and reproducibility

Use EMR 7.10.0, one primary and two core m5.xlarge, 30 GiB roots, 200 GiB gp3 per core (3,000 IOPS, 125 MiB/s), HDFS replication 2, two executors with two cores and 6 GiB heap, no task nodes or autoscaling. Reuse immutable Task 2 outputs. All financial preparation and model evaluation run in distributed Spark. This pilot is separate from the required complete raw-to-output benchmark.

Save the new labelled feature table, models, cutoff probability/alert references and historical research watchlist under a new S3/HDFS namespace. Preserve the executed notebook. In a fresh Spark application, reload complete pipelines and verify all probabilities and selected alerts. Verify immutable inputs and terminate compute after evidence collection.

Status: executed on daryl; see current evaluations and evidence. New-target final evaluation, risk-specific Task 4 analyses, combined notebook, repeated full-project benchmark and submission report remain pending.

## Executed pilot result

Selected D1_logistic8 using 2014/2015. The 2016 weekly AP is 0.407838, versus 0.409380 for historical_sigma. Alert precision 44.75%, event recall 15.05%. Registered credible-advantage assessment: not established. See [all evaluations](../evaluations.md). Earlier work is preserved in [the prior guideline](../projectguideline-continuation-archive-20261102.md) and [prior evaluations](../evaluations-continuation-archive-20261102.md).

## Execution and reproducibility closure

- [69 checks passed](https://github.com/StocialAbyss/quant-kings/actions/runs/41470169357), including exact loss paths, incomplete horizons, session gaps, causal maturation, boundary purging, tie-aware AP/AUC, alert availability and early-fold-only selection.
- Four candidates were fitted on the two early folds. Logistic regression with eight inputs was selected and fitted once for 2016: nine total fits, with no redundant reference fit. Selected model: `D1_logistic8`.
- Development application `application_1793633238376_0001` succeeded in 219.48 seconds; fresh reload application `application_1793633238376_0002` succeeded in 53.13 seconds. The notebook has three executed code cells and no error output.
- The complete selected PipelineModel reproduced every 2016 cutoff probability exactly in a fresh Spark application; no alert selections changed. Research-attention weights sum to one across each of 53 cutoff weeks, with maximum numerical error 6.67e-16.
- HDFS was healthy with replication 2: 11,236,246 logical bytes and 22,472,492 replicated bytes across 65 exported output files. Prepared labels/features, the selected model, probability/alert references and the historical risk-watchlist are saved under the new downside output namespace.
- Cluster `j-0297343OVNJOLJRUVQJ` terminated at 2026-11-02T15:34:55.223Z (23:34:55 Singapore). All three EC2 instances and all seven recorded EBS volumes were removed. The issued reference configuration and actual storage are recorded in [launch](../evidence/downside/launch.json), [resources](../evidence/downside/resources.json) and [cleanup](../evidence/downside/cleanup.json).
- Input inventories remained unchanged in both applications. The original corpus, raw cleaning outputs, earlier experiments and main were preserved. This pilot runtime does not establish the required full-project benchmark.
- [Active task specification](../config/downside-pilot.json), [source assets](../evidence/downside/source-assets.json), [verification](../evidence/downside/verification.json), [artifact manifest](../evidence/downside/artifact-manifest.json), [notebook status](../evidence/downside/notebook-status.json) and [executed notebook](../notebooks/Downside_Pilot_Executed.ipynb).
- Reproduce with a fresh run ID and the immutable launch assets, `execute_downside.py`, then `collect_downside.py`. The inherited `improvement-plan.json` supplies input inventories and source locations; actual target, predictors, fixed models and metric rules are frozen in `downside_features.py`, `downside_metrics.py` and `run_downside.py`. Old candidate fields in that input plan are not executed by this pilot.
- Metric reference: [non-interpolated average precision](https://scikit-learn.org/stable/modules/generated/sklearn.metrics.average_precision_score.html). Model API reference: [Spark classification](https://spark.apache.org/docs/3.5.6/ml-classification-regression.html). No external empirical dataset was added.
