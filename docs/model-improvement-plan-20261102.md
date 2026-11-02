# Improving continuation/reversal forecasts: research and bounded next experiment

**Execution update, 2 November 2026:** The four proposed variants have now been implemented and executed. They did not establish improvement over the reversal20 baseline. See [evaluations.md](../evaluations.md), the [executed notebook](../notebooks/Improvement_Development_Executed.ipynb) and [runbook](improvement-runbook.md). Twelve new fits, four earlier-fold control refits and two saved 2016 control reloads were recorded; a separate source-price/assumed-cost application also completed. No new 2017 evaluation was performed.

**Protocol record:** The design below was written before the experiment. No new AWS compute was launched during the research review itself; subsequent execution is recorded separately. Preserve the original results in evaluations.md. The objective remains useful price continuation/reversal forecasts and analyst stock shortlists using only the existing corpus.

## Findings from the actual implementation

The latest nine model variants share six price features. Classification adds past five-session direction and six direction interactions; every continuous input is a within-week percentile rank. This preserves ordering while discarding absolute signal sizes and much information about changing market conditions. This is an engineering observation, not proof that raw magnitudes will improve prediction.

The current classification label is whether the sign of the future basket-relative outcome agrees with the past five-session relative move. Every nonzero move is classified. Tiny outcomes and economically large moves count equally in accuracy. Scoring is normally followed by ranking the entire cohort or taking its top decile. The research has not yet established whether high-conviction forecasts are more reliable than low-conviction forecasts.

The [development diagnostic](../evidence/model-review/development-diagnostic-20261102.json) uses only the saved 2014/2015/2016 fold summaries. All nine learned candidates have negative mean weekly Spearman in all three folds. The selected boosted classifier's fold ICs are -0.00328, -0.00101 and -0.00394. The 20-session reversal baseline's are 0.01131, -0.00133 and 0.03593. Their equal-year mean ICs are -0.00275 and 0.01530 respectively. These are correlated models/folds, not 27 independent statistical tests. This points toward investigating shared information/target/generalisation problems; it does not establish the cause.

The current code already has chronological splits, train-fitted scaling, explicit news interactions, rank-target regressors and baseline comparisons. Adding these again is not a new improvement. Merely changing an accuracy threshold does not improve the underlying score ordering or AUC. Reversing a score because its validation IC is negative is not a justified new economic signal.

## Priority 1: audit the prediction and decision chain

Before fitting anything new, verify label dates and direction on named hand-worked observations; feature dates strictly before the forecast; the learner's label-1 probability; conversion from continuation probability to future-outperformance probability; and the corresponding ranking/weight direction. Existing synthetic probability-mapping tests and exact model reloads are useful but do not establish economic predictability. Compare training with forward-fold results and inspect score distributions to distinguish fitting failures, score-orientation errors and a generalisation gap. Do not assume a bug merely because performance is weak.

Review source corporate-action limitations using the existing corpus and retained flags. Do not remove large losing future outcomes or import adjustment factors to improve a score. Preserve gap/session checks and the past-eligible universe before examining future label availability.

## Priority 2: add information using existing daily OHLCV

Keep the original six raw price features and their six cross-sectional ranks. Add this fixed block of eight past-only features:

1. One-session basket-relative close-price move.
2. Ten-session basket-relative close-price move.
3. Rolling 20-session standard deviation of daily close log price ratios.
4. Five-session relative move divided by that historical scale times sqrt(5).
5. Twenty-session relative move divided by that historical scale times sqrt(20).
6. Last completed session's log(close/open).
7. Last completed session's close location within its high-low range.
8. Five-session relative move multiplied by log relative volume.

This creates a 20-feature enhanced block: six original raw values, six original ranks and eight additions. Historical variability is an input for normalising the price signal; the prediction target remains continuation/reversal and relative price performance. It is not a change to a volatility-forecasting project. Signals involving volume remain within-series proxies; do not claim share turnover or genuine market liquidity without the required data.

Define zero-range and zero-scale handling explicitly before execution, use an appropriate neutral value with reported counts, and fail on unexplained nonfinite inputs. Retain session-continuity requirements. Learned clipping/scaling uses training data only. Compute feature ranks on all history-eligible stocks before future outcomes are filtered. Report any changed cohort and compare all models and baselines on identical eligible observations.

These are hypotheses motivated by price/volume/variability interactions, not established profitable predictors in this corpus. Gu, Kelly and Xiu show that nonlinear interactions can matter in their substantially broader asset-pricing setting. Dai and coauthors find that reversal behaviour depends on volume/variability-related conditions in their data. Neither result guarantees transfer to our five-year snapshot.

## Priority 3: test a direct prediction target

Compare the present continuation label with directly predicting whether next week's relative price outcome is positive. The latter asks the learner for P(outperform), directly matching the stock-ranking question. Derive P(continue) from P(outperform) and the known past five-session direction when reporting the original continuation metrics. A direct outperform prediction for a recent loser implies reversal; for a recent winner it implies continuation.

Keep the same future price interval, eligible cohort, basket and data partitions. Do not relabel only easy large future outcomes and report the resulting accuracy as an improvement on the old task. The mapping must allow both formulations to be scored against common continuation labels and the same realised continuous ranking target.

## Fixed first comparison: four new fits per fold

| Variant | Learning target | Inputs | Learner |
| --- | --- | --- | --- |
| C1 existing control | Continuation | Existing 13 ranked/direction inputs | Logistic, regularisation 0.01 |
| C2 existing control | Continuation | Existing 13 ranked/direction inputs | GBT, depth 2, 30 iterations |
| N1 | Relative outperformance | Original six ranked inputs | Logistic, regularisation 0.01 |
| N2 | Relative outperformance | Original six ranked inputs | GBT, depth 2, 30 iterations |
| N3 | Relative outperformance | Enhanced 20-feature block | Logistic, regularisation 0.01 |
| N4 | Relative outperformance | Enhanced 20-feature block | GBT, depth 2, 30 iterations |

C1/C2 are already-recorded controls, not new performance claims. N1/N2 compare the direct-target formulation and its six ranked inputs with the controls' 13 direction/rank inputs; this is not a pure label-only ablation. N3/N4 isolate adding the enhanced block within the direct-target formulation. N3/N4 versus C1/C2 change both target and inputs, so do not attribute that contrast to features alone. Reuse recorded controls where cohort/metrics match; otherwise rerun explicitly on the common cohort. Retain the existing selected depth-3 boosted model and all six simple baselines as references. Do not add further depth/seed grids.

Use the three existing forward-year development folds, keeping outcomes within their permitted boundaries. This means twelve new planned fits, with no new 2017 access during development. Final fitting uses only 2013-2015 and validation uses 2016, matching the brief. Do not silently train on 2016/2017 outcomes under a rolling strategy and compare that with the fixed original experiment.

## Priority 4: evaluate selective recommendations

For each score, compare full coverage with one predetermined selective policy: the 20% of each week's eligible stocks having largest absolute distance of predicted P(outperform) from 0.5. This distance is model conviction, not demonstrated probability calibration. Assess calibration and selective performance before describing it as confidence.

Report coverage, number of decisions, weeks, balanced accuracy, precision/recall for both classes, Brier/AUC where defined and weekly ranking quality. Compare simple rules at the same decision coverage using their past-only signal strength. A selective 60% accuracy on a small sample is not automatically better than 51% at full coverage. Thresholding itself does not make unchanged scores rank stocks better. Keep top-decile stock-shortlist diagnostics separate from selective two-direction classification.

Do not exclude tiny FUTURE outcomes from the evaluation to make the task easier. If abstaining, the decision must use only past inputs and model scores available at prediction time.

## Priority 5: measure economic relevance honestly

Accuracy gives every correct sign equal credit. Also compare top-decile precision, average relative source-price outcome, concentration and weight changes with the same-cohort baseline. If simulating hypothetical costs, state that these are assumptions, not measured commissions/spreads. Test fixed one-way cost scenarios, e.g. 0/5/10/25 basis points per unit of gross traded stock notional; charge both buy and sell legs through absolute weight changes. Define drift, initial entry, exits and cash explicitly. Measure turnover from the path of holdings rather than just comparing static target weights.

A buy/hold band can be a separate, predeclared later test to reduce churn, evaluated with the identical rule for model and baseline. Published trading-cost work motivates checking turnover; it does not supply calibrated costs for our source snapshot.

The existing shortlist diagnostics select among observations with known future outcomes. They are not an executable portfolio simulation. A decision simulation must first select using the cutoff-eligible universe including subsequently unpriced outcomes, identify unpriced holdings, and disclose unsupported corporate actions. Do not drop unavailable future outcomes, assign them a zero gain, renormalise around them, or compound a mean relative log target into a portfolio return. Keep source-price/assumed-cost diagnostics clearly distinguished from verified investment profits, as the brief requires. The corpus does not establish dividends, complete adjustment factors or point-in-time investability.

## Later options and stopping rules

If the controlled comparison supports a stable improvement across development folds, a later prespecified hybrid could retain the strongest training/development baseline and add a shrunken learned residual, including zero residual weight. This is a different test from the rank ridge already tried, which already blends ranked signals. Do not choose a momentum/reversal gate from the previously viewed 2017 subgroups.

Recent versus expanding training windows could be a later comparison restricted to the 2013-2015 training slice. Shorter windows also lose data and may worsen results. News gating is lower priority: Study B has only 20 training weeks, broad global signals and already-negative aggregate findings. Adding SEC/Wikinews without reliable historical links and labels is not a shortcut.

Record every attempted variant and failures. Compare primary weekly IC, same-size shortlist quality and calibration with the strongest baseline, not just a weaker learned control. Report paired weekly uncertainty and the direction of results across development folds. Include the number of comparisons; ordinary conditional intervals do not correct for search. Prefer an improvement that survives the controlled feature contrast and economic-quality checks. Stop this fixed batch if improvement is absent; do not expand the search until a good result appears.

2017 was already inspected repeatedly. Any future 2017 calculation remains exploratory and cannot provide an untouched confirmation. Preserve the original Task 3 experiment and distinguish this follow-up. More trials on the same period increase overfitting risk. Do not promise a profitable system or a particular grade.

## Compute and evidence

Reuse the existing cleaned daily prices and weekly-candidate audit from S3; do not reacquire or reparse the full GDELT corpus for this price-only experiment. Keep financial-table processing in Spark on the reference EMR configuration: emr-7.10.0, one primary/two core m5.xlarge, 30 GiB roots, 200 GiB gp3 per core, replication 2, two two-core/6 GiB executors, no task nodes/autoscaling. Generate only small aggregate tables for local reporting. Pin source versions, save each complete pipeline and reference scores, reproduce after reload, and terminate compute after persistence. This follow-up does not replace the required full-project benchmark.

The fixed N1-N4 experiment has now completed without establishing a baseline advantage. The earlier evaluation records remain preserved; the 2 November section in evaluations.md adds the new results. Proposed later options below were not run.

## Primary references used for the research

- Gu, Kelly and Xiu, Empirical Asset Pricing via Machine Learning: https://www.nber.org/papers/w25398 and https://www.aqr.com/Insights/Research/Journal-Article/Empirical-Asset-Pricing-via-Machine-Learning
- Dai, Medhat, Novy-Marx and Rizova, Reversals and the Returns to Liquidity Provision: https://www.nber.org/papers/w30917
- Novy-Marx and Velikov, A Taxonomy of Anomalies and Their Trading Costs: https://www.nber.org/papers/w20721
- scikit-learn developers, Tuning the decision threshold for class prediction: https://github.com/scikit-learn/scikit-learn/blob/main/doc/modules/classification_threshold.rst
- Bailey, Borwein, Lopez de Prado and Zhu, The Probability of Backtest Overfitting: https://www.davidhbailey.com/dhbpapers/backtest-prob.pdf

These papers/documentation motivate methods; none adds empirical predictors or external financial observations to the corpus. Summaries were inspected through available primary-source search extracts; some publisher pages returned access errors.
