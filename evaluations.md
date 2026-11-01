# Continuation/reversal model evaluations

The business objective is to forecast whether recent **relative stock-price movements continue or reverse**, helping analysts prioritise stocks for portfolio review. The desired benefit is better investment decisions; model prediction scores and historical price diagnostics must be established before claiming better portfolio returns.

A continuation label is 1 when the sign of the past five-session basket-relative move agrees with the following weekly relative price outcome; reversal is 0 when the signs disagree. Exactly flat past or future moves are excluded and counted. A stock may fall in absolute price while outperforming the basket. This is the project's existing relative-performance question, not a newly tested absolute-price direction forecast.

**Completed 1 November 2026 on daryl.** Nine new model variants were fitted across three forward folds (27 fits), compared with six baselines, saved, reloaded in a fresh Spark application and evaluated. **We have not established a reliable model advantage or better portfolio returns.** The strongest 2016 baseline beat every learned candidate on validation ranking quality; every learned classifier's validation balanced accuracy was below 50%.

The frozen learned choice, `class_boost_d3`, achieved **50.21% accuracy / 50.12% balanced accuracy** on the exploratory 2017 re-test. Its weekly Spearman was **0.01000**, compared with **0.02377** for simple momentum in that period. All figures below are genuine execution results, not planned or illustrative scores.

## How models are scored

| Metric | Interpretation | Preferred direction |
| --- | --- | --- |
| Accuracy | Correct continuation/reversal decisions divided by all classified observations; pooled across weeks | Higher |
| Balanced accuracy | Mean of continuation recall and reversal recall, calculated per week then averaged equally; always choosing one class scores 50% when both occur | Higher |
| Macro F1 | Equal mean of the two class F1 scores calculated from pooled confusion counts | Higher |
| Mean weekly ROC-AUC | Average ability to rank continuation above reversal; chance/constant discrimination is 0.5 | Higher |
| Brier score | Mean squared error of continuation probabilities, averaged across weeks; only probability forecasts have this score | Lower |
| Mean weekly Spearman (IC) | Within-week correlation of predicted and realised stock ranks, then equal-week mean; 0 means no monotonic ranking relationship | Higher |
| Top-decile precision | Fraction of the selected top 10% with positive relative outcomes, averaged across weeks | Higher |
| Top-decile relative outcome | Mean relative log source-price outcome among the shortlist, averaged across weeks | Higher |
| Gross price-ratio excess | Shortlist mean arithmetic source-price change minus the same observed cohort's mean, averaged across weeks | Higher, diagnostic only |

Ranking regressors have no continuation/reversal accuracy or AUC; those cells are deliberately N/A. Spearman is a correlation, **not percentage prediction accuracy**. No invented 100-point composite is used. We compare every candidate on the same eligible weeks and stocks.

Primary selection follows the analyst-shortlist objective: highest 2016 mean weekly Spearman, then top-decile precision and deterministic ID. Separately, the best classifier is selected by 2016 balanced accuracy, then AUC. Baselines are eligible to win overall. A high classification accuracy alone does not establish a better stock shortlist or better returns.

## Original Tasks 3/4 evidence, preserved

These older models predict the numeric relative source-price outcome using raw features. The new experiment changes the objective/features and excludes exactly flat trend labels, so compare each experiment against its own same-cohort baselines.

| Original arm | Candidate | 2016 validation IC | Original 2017 IC |
| --- | --- | ---: | ---: |
| a_price | ridge_001 | -0.02701 | 0.02476 |
| a_price | ridge_010 | -0.03568 | Not evaluated |
| a_price | forest_d3 | -0.01809 | Not evaluated |
| a_price | forest_d5 | -0.01426 | 0.01761 |
| b_price | ridge_001 | -0.00900 | Not evaluated |
| b_price | ridge_010 | -0.00442 | 0.05263 |
| b_price | forest_d3 | 0.00801 | 0.03031 |
| b_price | forest_d5 | 0.00602 | Not evaluated |
| b_context | ridge_001 | -0.00642 | Not evaluated |
| b_context | ridge_010 | -0.00321 | 0.02428 |
| b_context | forest_d3 | 0.01502 | Not evaluated |
| b_context | forest_d5 | 0.02040 | -0.01901 |

Only the frozen family winners were evaluated in the original 2017 application. Original Study A selected forest depth 5 on validation, although the simple reversal baseline had a higher validation IC (0.00799 versus -0.01426). Study A's selected forest subsequently scored 0.01761 versus momentum 0.02377 and reversal 0.01695 in 2017. Original Study B context did not improve ranking overall. The original pipeline's selection among learned candidates did not require beating a baseline; this follow-up explicitly includes that comparison.

Original evidence: [selection](evidence/task3/selection-20261101.json), [evaluation](evidence/task3/evaluation-20261101.json), and [Task 4 analysis](evidence/task4/analysis-20261101.json). These remain the historical record.

## New fixed comparison

The [committed protocol](docs/continuation-comparison-plan.md) and [machine-readable plan](config/recovery-plan.json) define nine candidates: two logistic regressions, two classifier forests, two classifier boosted trees, and ridge/forest/boosted rank regressors. Six baseline rules include always continuing, always reversing, training-majority continuation, 55-session momentum, five-session reversal and 20-session reversal.

Three chronological folds train through 2013, 2014 and 2015 and validate on 2014, 2015 and 2016 respectively. Outcomes crossing the training/validation year boundary are purged. Feature percentile ranks use all history-eligible stocks before future-outcome availability is filtered. Train-fitted preprocessing is saved inside each pipeline.

**Every new 2017 result below is an exploratory re-test of an already-seen period.** Selection was frozen on 2016 before the separate re-test application. These comparisons cannot restore an untouched test set.

## Cohorts and frozen choices

| Fold | Train through | Training rows | Validation year | Validation rows |
| --- | --- | ---: | --- | ---: |
| 2014 | 2013 | 15,698 | 2014 | 24,575 |
| 2015 | 2014 | 40,755 | 2015 | 24,841 |
| 2016 | 2015 | 66,082 | 2016 | 25,720 |

The final 2016 validation contains **25,720 observations / 52 weeks**. The exploratory 2017 period contains **25,531 observations / 51 weeks**. Exactly flat past/future exclusions were zero in these cohorts. Calendar and eligibility remain those of the existing Task 2 audit; no external prices, adjustments, fundamentals or sector mappings were added.

- Best learned model for ranking, selected on 2016: **class_boost_d3**.
- Best learned classifier by 2016 balanced accuracy: **class_boost_d3**.
- Strongest 2016 ranking baseline and overall validation winner: **reversal20**.
- The six classifiers use 13 past-only inputs: six ranked price features, six direction interactions and past direction. The three rank regressors use six ranked price features.
- Forests use 40 trees, depths 3/5 for classification and depth 3 for ranking. Boosted models use 30 iterations, depths 2/3 for classification and depth 2 for ranking. Logistic regularisation is 0 or 0.01; rank ridge regularisation is 0.01. The [plan](config/recovery-plan.json) records all remaining fixed settings.

`reversal5` always predicts reversal for this binary label because its future-direction score is the negative of the same five-session past move. It can still rank reversal *strength*, so its Spearman/AUC can differ from the coarser `always_reverse` rule. The 20-session and 55-session rules also use only past observations.

## 2016 validation: classification

| Candidate/rule | Accuracy | Balanced accuracy | Macro F1 | Weekly AUC | Brier |
| --- | ---: | ---: | ---: | ---: | ---: |
| logistic_000 | 49.55% | 49.70% | 0.4896 | 0.4997 | 0.2501 |
| logistic_001 | 49.19% | 49.33% | 0.4831 | 0.4952 | 0.2501 |
| class_forest_d3 | 49.28% | 49.40% | 0.4691 | 0.4918 | 0.2501 |
| class_forest_d5 | 49.37% | 49.33% | 0.4862 | 0.4937 | 0.2502 |
| class_boost_d2 | 49.67% | 49.67% | 0.4959 | 0.4963 | 0.2503 |
| class_boost_d3 | 49.81% | 49.80% | 0.4978 | 0.4967 | 0.2506 |
| always_continue | 50.21% | 50.00% | 0.3342 | 0.5000 | 0.4979 |
| always_reverse | 49.79% | 50.00% | 0.3324 | 0.5000 | 0.5021 |
| training_majority | 49.79% | 50.00% | 0.3324 | 0.5000 | 0.2500 |
| momentum55 | 48.04% | 48.13% | 0.4803 | 0.4836 | N/A |
| reversal5 | 49.79% | 50.00% | 0.3324 | 0.5057 | N/A |
| reversal20 | 51.03% | 50.97% | 0.4988 | 0.5157 | N/A |

Accuracy/F1 are pooled across observations; balanced accuracy, AUC and Brier are means of the weekly statistics. The learned classifiers do not beat the strongest simple rule on validation classification metrics. Their probabilities are not established as calibrated trading confidence.

## 2016 validation: analyst-shortlist comparison

| Candidate/rule | Weekly Spearman | Top-10% precision | Mean relative log outcome | Gross price-ratio excess (bp/week) |
| --- | ---: | ---: | ---: | ---: |
| logistic_000 | -0.00534 | 50.58% | 0.000461 | 5.43 |
| logistic_001 | -0.01282 | 50.62% | 0.000835 | 8.31 |
| class_forest_d3 | -0.01907 | 50.27% | 0.000527 | 5.84 |
| class_forest_d5 | -0.01278 | 50.73% | 0.000294 | 3.70 |
| class_boost_d2 | -0.00706 | 50.15% | 0.000162 | 2.85 |
| class_boost_d3 | -0.00394 | 50.65% | 0.000494 | 7.32 |
| rank_ridge | -0.02499 | 50.27% | 0.000912 | 10.61 |
| rank_forest | -0.02449 | 49.65% | 0.000126 | 0.91 |
| rank_boost | -0.00522 | 49.15% | -0.000365 | -2.89 |
| always_continue | -0.00345 | 48.88% | -0.001065 | -9.39 |
| always_reverse | 0.00345 | 51.23% | 0.001673 | 18.00 |
| training_majority | 0.00345 | 51.23% | 0.001673 | 18.00 |
| momentum55 | -0.04122 | 50.19% | 0.001001 | 11.33 |
| reversal5 | 0.00799 | 51.12% | 0.001119 | 15.93 |
| reversal20 | 0.03593 | 52.81% | 0.002102 | 27.45 |

All 52 validation weeks have defined IC for every model/rule. `reversal20` has IC **0.03593** and shortlist precision **52.81%**, compared with **-0.00394** and **50.65%** for the selected boosted classifier. The learned choice therefore does not pass the validation baseline comparison.

## 2017 exploratory re-test: classification

**This period had already been inspected in the original project. The following table was not used to change settings, thresholds or selections.**

| Candidate/rule | Accuracy | Balanced accuracy | Macro F1 | Weekly AUC | Brier |
| --- | ---: | ---: | ---: | ---: | ---: |
| logistic_000 | 50.78% | 50.58% | 0.4993 | 0.5095 | 0.2499 |
| logistic_001 | 50.58% | 50.44% | 0.4956 | 0.5078 | 0.2499 |
| class_forest_d3 | 50.62% | 50.38% | 0.4819 | 0.5075 | 0.2499 |
| class_forest_d5 | 50.23% | 50.06% | 0.4945 | 0.5027 | 0.2500 |
| class_boost_d2 | 50.29% | 50.18% | 0.5021 | 0.5021 | 0.2501 |
| class_boost_d3 | 50.21% | 50.12% | 0.5017 | 0.5011 | 0.2504 |
| always_continue | 49.47% | 50.00% | 0.3310 | 0.5000 | 0.5053 |
| always_reverse | 50.53% | 50.00% | 0.3357 | 0.5000 | 0.4947 |
| training_majority | 50.53% | 50.00% | 0.3357 | 0.5000 | 0.2500 |
| momentum55 | 51.08% | 51.16% | 0.5108 | 0.5138 | N/A |
| reversal5 | 50.53% | 50.00% | 0.3357 | 0.5037 | N/A |
| reversal20 | 49.79% | 49.56% | 0.4816 | 0.4923 | N/A |

The selected boosted classifier's 50.21% accuracy is near chance. Momentum's 51.08% accuracy and 51.16% balanced accuracy exceed every learned classifier's point estimates in this period. These small differences should not be interpreted as certain future advantages.

## 2017 exploratory re-test: analyst-shortlist comparison

| Candidate/rule | Weekly Spearman | Top-10% precision | Mean relative log outcome | Gross price-ratio excess (bp/week) |
| --- | ---: | ---: | ---: | ---: |
| logistic_000 | 0.02872 | 54.60% | 0.001756 | 17.76 |
| logistic_001 | 0.02378 | 53.48% | 0.001362 | 13.56 |
| class_forest_d3 | 0.02364 | 52.78% | 0.001376 | 13.06 |
| class_forest_d5 | 0.01901 | 51.56% | 0.000907 | 9.20 |
| class_boost_d2 | 0.01034 | 52.59% | 0.001257 | 12.43 |
| class_boost_d3 | 0.01000 | 50.51% | 0.000100 | 1.38 |
| rank_ridge | 0.02906 | 53.00% | 0.001653 | 16.87 |
| rank_forest | 0.02206 | 52.29% | 0.001773 | 17.70 |
| rank_boost | 0.01802 | 53.00% | 0.001386 | 13.82 |
| always_continue | -0.01538 | 53.30% | 0.001127 | 11.09 |
| always_reverse | 0.01538 | 53.63% | 0.000880 | 9.08 |
| training_majority | 0.01538 | 53.63% | 0.000880 | 9.08 |
| momentum55 | 0.02377 | 51.21% | 0.000640 | 7.11 |
| reversal5 | 0.01695 | 52.56% | 0.000650 | 8.77 |
| reversal20 | -0.00083 | 49.76% | -0.001193 | -9.49 |

All 51 re-test weeks have defined IC. The frozen 20-session reversal baseline deteriorates to **-0.00083 IC**, showing instability across years. The frozen learned model scores **0.01000**, while momentum scores **0.02377**.

Some individual re-test results look better: `rank_ridge` scores **0.02906 IC** and `logistic_000` has **54.60%** shortlist precision. Their validation results did not select them as the winner. Promoting them because these already-seen 2017 numbers look attractive would be a new choice based on the evaluation period.

![Validation and exploratory re-test comparison](docs/figures/continuation-model-comparison.svg)

## Stability and uncertainty

The same 2016-selected learned model is compared below with each year's strongest baseline. Selecting a separate baseline for the earlier descriptive folds is an ambitious reference, not a new deployable strategy.

| Validation year | Selected model IC | Strongest baseline that year | Baseline IC | Model minus baseline |
| --- | ---: | --- | ---: | ---: |
| 2014 | -0.00328 | reversal20 | 0.01131 | -0.01459 |
| 2015 | -0.00101 | momentum55 | 0.03119 | -0.03221 |
| 2016 | -0.00394 | reversal20 | 0.03593 | -0.03988 |

For the fixed **class_boost_d3 versus reversal20** comparison:

| Period | Mean weekly IC difference | Conditional 95% interval | Balanced-accuracy difference | Conditional 95% interval |
| --- | ---: | --- | ---: | --- |
| 2016 validation | -0.03988 | [-0.08975, 0.00986] | -1.17 percentage points | [-2.97, 0.61] pp |
| 2017 exploratory re-test | 0.01083 | [-0.01767, 0.04215] | 0.56 percentage points | [-0.75, 1.75] pp |

Intervals use the prespecified circular four-week block bootstrap, 2,000 replicates and seed 1234. The aggregate reporter reproduced the EMR 2016 IC interval within 1e-12. Both periods' intervals include zero. They do not account for model-search uncertainty or make the consumed 2017 period independent. Treat them as conditional exploratory diagnostics. Exact values and weekly pairs are in [metrics](evidence/model-review/metrics-20261101.json) and [intervals](evidence/model-review/intervals-20261101.json).

## What this means for the business objective

The original continuation/reversal objective remains intact. The present evidence supports comparing a probabilistic trend forecast with simpler rules and checking which stocks it prioritises. **It does not demonstrate a dependable improvement in stock selection or portfolio returns.** Under the frozen validation rule, the simpler 20-session reversal baseline wins; its weak subsequent year also cautions against presenting that rule as a proven profit source.

The next project conclusion should reflect the measured result: the tested corpus features and bounded model grid have not established a stable predictive edge. A research comparison with that finding is defensible. A claim that analysts will earn better returns is not supported by these experiments. Any stronger confirmation needs genuinely unexamined observations permitted by the project's data boundary.

Classification accuracy answers whether continuation/reversal labels were predicted correctly. Spearman and shortlist precision answer whether the ordering was useful. An investment-performance claim additionally needs defensible price adjustments, an investable universe, execution rules and costs, none of which is established by a small accuracy improvement.

Shortlists select ceil(10% of the observed eligible cohort) per week; ticker order resolves score ties. Gross price-ratio excess is the equally weighted mean arithmetic source-price change of this shortlist minus the same observed cohort's mean. One basis point is 0.01 percentage point. These figures exclude dividends, trading costs and execution effects; they are not verified total returns, an executable backtest or an annualised investment result. Future-label availability, snapshot-selection/survivorship, unverified corporate-action adjustment and the observed-session calendar limit interpretation.

The prespecified sensitivity excluding outcome weeks with the six Task 2 flagged overnight-move dates leaves 2016/2017 unchanged because those dates fall in 2013–2015. It does not verify every corporate action. Original GDELT findings remain the separate Tasks 3/4 record; this price-only follow-up does not establish a news advantage. SEC and Wikinews remain in the corpus without invented company mappings.

## Execution and reproduction

- Fixed grid/protocol committed before computation: `41185bfea1d01c19cce8dc8e9b260e59b38e6f0b`. Executed source after setup repairs: `12212eea3daf355ce331aa863e08fcdf32d33997`.
- Run: `continuation-review-20261101-v3`; Spark **3.5.5-amzn-1** on **emr-7.10.0**.
- Development application: `application_1793510464196_0001`, **237.38 seconds**. Separate reload/re-test: `application_1793510464196_0002`, **123.91 seconds**. Both YARN applications reported **SUCCEEDED**.
- The [executed notebook](notebooks/Continuation_Models_Executed.ipynb) has **three executed code cells, no errors**, covering setup and both separate applications. Notebook elapsed time was **372.82 seconds**, excluding EMR startup and environment setup.
- **Nine complete PipelineModels** with train-fitted preprocessing were exported. Every 2016 reload had **maximum absolute score difference 0.0**. Predictions for all nine models were saved for the exploratory 2017 cohort.
- Actual resources: one primary and two core **m5.xlarge**, 30 GiB roots, 200 GiB gp3 per core at 3,000 IOPS / 125 MiB/s; primary also had EMR's two 32 GiB gp2 scratch volumes. Two executors, two cores and 6 GiB heap each; dynamic allocation disabled. No task nodes or autoscaling.
- HDFS was **HEALTHY**, average replication **2.0**, logical model/reference/prediction size **8,243,546 bytes**, physical replicated use **16,487,092 bytes**. Host peak-memory monitoring was omitted on the successful retry; YARN resource reports remain available.
- Two earlier clusters failed during dependency bootstrap **before model fitting**. Their records retain the failures and verified cleanup. The successful implementation extracts probabilities without pandas/Arrow and uses the earlier lightweight bootstrap. The repaired source passed **44 CI tests**.
- The audit's **33 objects**, original Task 3's **144 objects** and original Task 4's **115 objects** retained their names, sizes and ETags.
- The successful cluster was verified **TERMINATED at 13:32:21 Singapore time, 1 November 2026**; all three instances terminated and all seven attached volumes disappeared. Failed attempts were also cleaned up.

Full Spark-generated evidence, driver logs and notebook versions remain under:

```text
s3://quant-kings-corpus-043472819396-ap-southeast-2-an/evidence/model-review/continuation-review-20261101-v3/
s3://quant-kings-corpus-043472819396-ap-southeast-2-an/outputs/model-review/continuation-review-20261101-v3/
```

[Launch and resources](evidence/model-review/launch-20261101.json) | [Runtime evidence](evidence/model-review/runtime-20261101.json) | [Artifact manifest](evidence/model-review/artifact-manifest-20261101.json) | [Cleanup and original-object checks](evidence/model-review/cleanup-20261101.json) | [Rerun guide](docs/continuation-review-runbook.md).

This model-only follow-up does not complete the required median-of-three full-project resource comparison, final combined fresh-session notebook rerun, report or team submission ZIP.
