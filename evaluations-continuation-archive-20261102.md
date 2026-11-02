# Continuation/reversal model evaluations

The business objective is to forecast whether recent **relative stock-price movements continue or reverse**, helping analysts prioritise stocks for portfolio review. The desired benefit is better investment decisions; model prediction scores and historical price diagnostics must be established before claiming better portfolio returns.

A continuation label is 1 when the sign of the past five-session basket-relative move agrees with the following weekly relative price outcome; reversal is 0 when the signs disagree. Exactly flat past or future moves are excluded and counted. A stock may fall in absolute price while outperforming the basket. This is the project's existing relative-performance question, not a newly tested absolute-price direction forecast.

**Completed 1 November 2026 on daryl.** Nine new model variants were fitted across three forward folds (27 fits), compared with six baselines, saved, reloaded in a fresh Spark application and evaluated. **We have not established a reliable model advantage or better portfolio returns.** The strongest 2016 baseline beat every learned candidate on validation ranking quality; every learned classifier's validation balanced accuracy was below 50%.

The frozen learned choice, `class_boost_d3`, achieved **50.21% accuracy / 50.12% balanced accuracy** on the exploratory 2017 re-test. Its weekly Spearman was **0.01000**, compared with **0.02377** for simple momentum in that period. All figures below are genuine execution results, not planned or illustrative scores.

## 2 November 2026: direct targets, richer features and selective forecasts

**Executed result: this bounded improvement round did not find an advantage over the 20-session reversal baseline.** Four new variants were trained on three development folds (twelve new fits), with four earlier-fold control refits and two saved final-fold control reloads. The experiment added the planned 20-feature block, predicted relative outperformance directly and evaluated a fixed 20% selective policy. **No new 2017 evaluation was performed.**

The highest 2016 ranking score among the four new models was `N2_boost_direct`: **49.46% accuracy, 49.46% balanced accuracy and -0.00434 weekly Spearman**. The 20-session reversal rule scored **51.03%, 50.97% and 0.03593** respectively on the same 25,720 labelled stock/weeks and 52 weeks. This is a validation comparison; it does not establish future investment performance.

### What changed and how the comparison was controlled

- C1: existing continuation logistic model, regularisation 0.01. C2: existing continuation GBT, depth 2 and 30 iterations.
- N1/N2: logistic/GBT learning relative outperformance directly from the six existing ranked inputs.
- N3/N4: the same direct-target learners with six raw original values, six ranks and eight additional historical features: one-/ten-session relative moves, 20-session historical variability, five-/twenty-session moves scaled by that variability, last-session intraday movement, closing range location and a price-volume interaction.
- Historical variability remains a predictor; the project target has not changed to volatility forecasting. All features end before prediction. No new empirical data was acquired.
- Continuation probability is derived from the direct outperformance probability and past direction, so classification metrics below use the same continuation labels as the controls. All models' ranking scores represent relative-outperformance ordering.
- C1/C2 versus N1/N2 compares complete target/input formulations: the continuation controls have 13 direction/rank inputs, while the direct learners have six ranks. This is not a pure label-only causal ablation. N3 versus N1 and N4 versus N2 compare the enhanced feature block at the same direct target; the block bundles raw magnitudes and eight new features.
- Earlier-fold controls were refitted because their old checkpoints were not retained; those stochastic refits need not reproduce the old aggregate scores exactly. Both saved 2016 controls reproduced the original reference scores **exactly**, including identical observed keys.

### Full-coverage 2016 validation

| Model/rule | Accuracy | Balanced accuracy | Weekly AUC | Brier | Weekly Spearman | Top-decile precision |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| always_continue | 50.21% | 50.00% | 0.5000 | 0.4979 | -0.00345 | 48.88% |
| always_reverse | 49.79% | 50.00% | 0.5000 | 0.5021 | 0.00345 | 51.23% |
| training_majority | 49.79% | 50.00% | 0.5000 | 0.2500 | 0.00345 | 51.23% |
| momentum55 | 48.04% | 48.13% | 0.4836 | N/A | -0.04122 | 50.19% |
| reversal5 | 49.79% | 50.00% | 0.5057 | N/A | 0.00799 | 51.12% |
| reversal20 | 51.03% | 50.97% | 0.5157 | N/A | 0.03593 | 52.81% |
| C1_logistic_cont | 49.19% | 49.33% | 0.4952 | 0.2501 | -0.01282 | 50.62% |
| C2_boost_cont | 49.67% | 49.67% | 0.4963 | 0.2503 | -0.00706 | 50.15% |
| N1_logistic_direct | 49.07% | 49.24% | 0.4899 | 0.2501 | -0.02282 | 49.73% |
| N2_boost_direct | 49.46% | 49.46% | 0.4950 | 0.2504 | -0.00434 | 48.62% |
| N3_logistic_enhanced | 49.42% | 49.45% | 0.4913 | 0.2503 | -0.01609 | 49.23% |
| N4_boost_enhanced | 49.10% | 49.19% | 0.4921 | 0.2505 | -0.01127 | 50.15% |

Every model/rule has 25,720 labelled observations and 52 defined weekly IC values. Full forecast generation also includes known cutoffs whose outcomes are unavailable or cross the allowed year boundary: 26,220 forecasts were produced, with 500 not included in the labelled metrics. These 500 are **not all missing prices**. No unknown outcome was filled.

### Selective continuation/reversal decisions

The policy selects ceil(20% of each week's cutoff-eligible universe) by model conviction before future labels are inspected, with deterministic ticker ties. Price-rule baselines use absolute past signal strength; coarse probability rules have tied conviction and alphabetical tie-breaking. There were 5,267 cutoff-selected forecasts per rule, with 100-102 unevaluated outcomes, including boundary exclusions. Consequently realised coverage is close to 20% and labelled counts can differ slightly.

| Model/rule | Evaluated decisions | Accuracy | Balanced accuracy | Weekly AUC |
| --- | ---: | ---: | ---: | ---: |
| always_continue | 5,167 | 49.00% | 50.00% | 0.5000 |
| always_reverse | 5,167 | 51.00% | 50.00% | 0.5000 |
| training_majority | 5,167 | 51.00% | 50.00% | 0.5000 |
| momentum55 | 5,166 | 49.63% | 49.33% | 0.4940 |
| reversal5 | 5,166 | 50.43% | 50.00% | 0.5021 |
| reversal20 | 5,166 | 51.20% | 51.06% | 0.5154 |
| C1_logistic_cont | 5,167 | 50.42% | 50.67% | 0.5139 |
| C2_boost_cont | 5,167 | 49.55% | 49.26% | 0.4931 |
| N1_logistic_direct | 5,167 | 49.51% | 49.91% | 0.5167 |
| N2_boost_direct | 5,167 | 48.58% | 48.65% | 0.4816 |
| N3_logistic_enhanced | 5,165 | 49.08% | 49.26% | 0.4968 |
| N4_boost_enhanced | 5,166 | 49.86% | 50.23% | 0.5072 |

The new enhanced GBT's selective balanced accuracy rises to 50.23%, but the reversal20 selective baseline scores 51.06%. Neither this point estimate nor the larger percentage from a smaller sample establishes a reliable advantage. Selective accuracy has a different denominator from full accuracy. Its ranking/top-decile results concern the selected observed subset; they must not be presented as a full-universe top-10% shortlist of the same size. A higher selective AUC or precision alone does not establish a better portfolio.

### Forward-fold stability

| Model/rule | 2014 IC | 2015 IC | 2016 IC |
| --- | ---: | ---: | ---: |
| C1_logistic_cont | -0.01224 | -0.00489 | -0.01282 |
| C2_boost_cont | -0.00690 | 0.00538 | -0.00706 |
| N1_logistic_direct | -0.00748 | -0.00428 | -0.02282 |
| N2_boost_direct | 0.00198 | -0.00033 | -0.00434 |
| N3_logistic_enhanced | -0.00823 | -0.02115 | -0.01609 |
| N4_boost_enhanced | 0.00910 | -0.00538 | -0.01127 |
| reversal20 | 0.01131 | -0.00133 | 0.03593 |
| reversal5 | 0.00479 | 0.00400 | 0.00799 |
| momentum55 | -0.01345 | 0.03119 | -0.04122 |

The enriched GBT improved its 2014 point estimate, then deteriorated in 2015 and 2016. The richer logistic block improved the 2016 IC relative to the direct logistic's six ranks, but worsened the earlier folds. The fixed batch therefore did not establish a consistent feature benefit or baseline advantage.

For the selected new model N2 minus reversal20, the 2016 paired weekly IC difference was **-0.04028**, with conditional four-week block-bootstrap interval **[-0.08799, 0.01073]** (52 weeks, 2,000 replicates, seed 1234). The interval includes zero and does not account for model-search uncertainty. No further candidates, thresholds or regimes were selected from these results.

### Source-price and assumed-cost diagnostics

A separate Spark application selected an equal-weight long-only top decile from the cutoff-eligible forecast universe, then evaluated source-price changes. Prior holdings were allowed to drift before rebalancing, the initial entry was counted, and assumed one-way costs were charged on gross absolute stock notional bought plus sold. The comparison basket used the same cutoff-eligible universe and its own rebalancing costs.

The table reports **mean source-price excess over that basket in basis points per week after first-order assumed fees**. One basis point is 0.01 percentage point. Costs are hypothetical inputs, not measured commissions, spreads or market impact. Gross traded notional 1.0 means stock trades totalling 100% of pretrade capital, counting both buy and sell legs.

| Model/rule | Gross traded stock notional/week | 0 bp cost | 5 bp cost | 10 bp cost | 25 bp cost |
| --- | ---: | ---: | ---: | ---: | ---: |
| C1_logistic_cont | 1.375 | 4.66 | -2.00 | -8.66 | -28.63 |
| C2_boost_cont | 1.573 | -0.57 | -8.21 | -15.86 | -38.79 |
| N1_logistic_direct | 1.248 | 6.73 | 0.71 | -5.31 | -23.37 |
| N2_boost_direct | 1.381 | -2.72 | -9.40 | -16.09 | -36.14 |
| N3_logistic_enhanced | 1.259 | -3.81 | -9.89 | -15.96 | -34.20 |
| N4_boost_enhanced | 1.551 | 0.21 | -7.32 | -14.86 | -37.46 |
| always_continue | 1.115 | -12.53 | -17.88 | -23.24 | -39.31 |
| always_reverse | 1.120 | 20.08 | 14.70 | 9.32 | -6.81 |
| momentum55 | 0.573 | 8.04 | 5.39 | 2.75 | -5.18 |
| reversal20 | 0.950 | 30.33 | 25.80 | 21.27 | 7.68 |
| reversal5 | 1.717 | 20.37 | 12.00 | 3.64 | -21.46 |
| training_majority | 1.120 | 20.08 | 14.70 | 9.32 | -6.81 |

These figures need not match the older 52-week accepted-cohort gross diagnostic: this decile is selected before future-label filtering and the price comparison uses the strict common priced-week set.

All comparisons use **49 common fully priced weeks**, excluding 6, 13 and 20 May 2016 where at least one required price or preceding drift calculation was unknown. No missing holding/basket outcome was assigned a zero gain or silently removed from the selection universe. These are conditional priced-week diagnostics, not an all-calendar wealth path.

Reversal20 retains **7.68 bp/week** excess under the 25 bp one-way assumption. N1 retains only **0.71 bp/week** at the 5 bp assumption and turns negative at 10 bp; the selected N2 is already negative before assumed costs. All four new models are negative relative to the basket at the 10 and 25 bp assumptions. The results also show why forecast accuracy alone is insufficient and why higher turnover can erase a small gross margin.

**These are not verified investment profits.** Dividends, complete corporate-action adjustments, point-in-time investability, actual execution and costs remain unverified. The fee deduction is first-order, not a fully self-financing execution simulation. Wealth was not compounded and a trading Sharpe ratio was not calculated. The earlier 2017 reversal20 result was weak, so this conditional 2016 diagnostic does not establish a durable profitable rule. Neither the selective policy nor a favourable individual cell was promoted after viewing results.

![Development and source-price comparison](docs/figures/improvement-comparison-20261102.svg)

### Execution, reproduction and status

- Run `improvement-20261102-v1`; model source `d75686f7b70921560279cb8b5fc8f1b73a1bbd7c`; price-diagnostic source `ccbe04fe6e19d68a8e71d73d37d87ec37ce21c7d`.
- All three Spark/YARN applications **SUCCEEDED**. Development took **399.85 seconds**, fresh reload **73.40 seconds** and the separate price diagnostic **70.24 seconds**. Notebook time was **486.29 seconds** excluding startup/setup; it contains three executed code cells without errors.
- Four new complete PipelineModels were saved. Maximum fresh-reload score difference was **2.220446049250313e-16**, below the 1e-10 tolerance; selective choices were identical. Both original 2016 controls had maximum difference **0.0**.
- The enhanced block had 20 finite predictors on the full past-eligible universe; no neutral-range/neutral-scale handling was required in this dataset. Training/validation cohort counts matched the old folds exactly.
- HDFS was HEALTHY with replication 2: **3,960,819 logical bytes / 7,921,638 replicated bytes**, across 160 exported model/reference objects.
- The reference EMR configuration was retained: one primary/two core m5.xlarge, required 30/200 GiB storage, two two-core/6 GiB executors, no task nodes/autoscaling. The primary's default two 32 GiB scratch disks were recorded. YARN resource reports are retained; host peak memory was not measured in this follow-up.
- **51 CI tests passed**, including past-only feature checks, probability mapping, selection before label filtering, price drift/initial-entry calculations and missing-price propagation.
- The 33 audit objects, 33 cleaned-price objects and 165 original review development objects retained their names, sizes and ETags. Earlier experiment results remain preserved.
- Cluster `j-0305777MEI2M8GUIA3X` was verified **TERMINATED at 15:08:51 Singapore time on 2 November 2026**. All three instances terminated and all seven attached volumes disappeared.

[Development metrics](evidence/improvement/development-20261102.json) | [Source-price diagnostics](evidence/improvement/price-diagnostics-20261102.json) | [Reload checks](evidence/improvement/reload-20261102.json) | [Runtime](evidence/improvement/runtime-20261102.json) | [Launch/configuration](evidence/improvement/launch-20261102.json) | [Artifact manifest](evidence/improvement/artifact-manifest-20261102.json) | [Cleanup](evidence/improvement/cleanup-20261102.json) | [Executed notebook](notebooks/Improvement_Development_Executed.ipynb) | [Runbook](docs/improvement-runbook.md).

The fixed batch is complete. The primary Task 3 experiment remains the original frozen study; this follow-up is development research after earlier results were known. It did not create an untouched final test or prove better portfolio returns. The full-project benchmark, combined fresh-session submission notebook, report and ZIP remain pending.

---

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

The prespecified sensitivity excluding outcome weeks with the six Task 2 flagged overnight-move dates leaves 2016/2017 unchanged because those dates fall in 2013-2015. It does not verify every corporate action. Original GDELT findings remain the separate Tasks 3/4 record; this price-only follow-up does not establish a news advantage. SEC and Wikinews remain in the corpus without invented company mappings.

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


## F001: one-feature-at-a-time experiment — 2 November 2026

Tested `positive_day_fraction_20` as the sole addition to the existing 20 enhanced price features, with matched logistic and boosted-tree controls over 2014/2015/2016. Twelve fits completed. Registered 2 November 2026 at 15:41:21 Singapore; source commit `df6aa70aa526ce112608f391897413aec7ee872e`. **Tested, not retained:** slight earlier-fold accuracy gains did not carry into 2016.

| 2016 model | Accuracy before | Accuracy after | Spearman before | Spearman after |
|---|---:|---:|---:|---:|
| logistic | 49.4207% | 49.3118% | -0.016091 | -0.016742 |
| boost | 49.7201% | 49.6073% | -0.005989 | -0.004661 |

These figures use the same 25,720 labelled rows and 52 weeks. Reference trees were refitted with stable hash partitioning and sorting; compare these matched controls, not the preceding experiment's stochastic tree numbers. Definitions, registration and per-fit timestamps, every fold, calibration, shortlist precision, paired intervals and the decision are recorded in [the feature experiment log](docs/feature-experiments.md). Both 2016 IC-difference intervals include zero. No 2017 evaluation or cost-adjusted portfolio test was performed for F001.


## F002-F006: independent feature tests - 2 November 2026

Tested five more corpus-only scalar predictors separately against the same 20-feature reference. Both fixed model families were evaluated over 2014/2015/2016: 36 fits including six reference refits. Registration and per-fit timestamps, every fold, calibration, ranking, shortlist precision, paired intervals and gate decisions are retained in [the feature log](docs/feature-experiments.md).

| Added feature | Logistic 2016 accuracy | Boosted-tree 2016 accuracy | Logistic 2016 IC | Boosted-tree 2016 IC | Tuning gate |
|---|---:|---:|---:|---:|---|
| F002: path_efficiency_20 | 49.2379% | 49.5918% | -0.016032 | -0.003028 | failed |
| F003: overnight_log_move_20 | 49.5529% | 49.4557% | -0.012617 | -0.010078 | failed |
| F004: intraday_log_move_20 | 49.6190% | 49.6345% | -0.014485 | -0.001643 | failed |
| F005: range_position_60 | 49.5995% | 49.1874% | -0.017483 | -0.009996 | failed |
| F006: log_volume_persistence_5_20 | 49.2885% | 49.6734% | -0.014244 | 0.000346 | failed |

The reversal20 reference achieved 51.0342% ordinary accuracy, 50.9729% mean weekly balanced accuracy and 0.035934 mean weekly Spearman on the same 25,720 rows and 52 weeks. No 2017 evaluation or new cost-adjusted portfolio test was performed. The gate was declared before results; it requires stronger 2016 classification and ranking than reversal20 plus matched balanced-accuracy improvement in at least two folds.

**No candidate passed the tuning gate.** Default features remain unchanged and this bounded batch stopped without hyperparameter tuning. Small improvements against matched models do not yet establish a baseline-beating forecast.


## Five sequential improvement approaches - 2 November 2026

Executed the predeclared sequence of smaller feature sets, fit diagnostics, rolling windows, independent interactions and a reversal-baseline rank blend. Candidate selection used only 2014/2015 scores. 34 pipelines were fitted within the 37-fit cap; all five approaches completed.

| Stage | Selected version | 2016 accuracy | Balanced accuracy | Spearman | Gate |
|---|---|---:|---:|---:|---|
| A1 | A1_rank6_boost | 49.4401% | 49.4189% | -0.007720 | failed |
| A3 | A3_rolling24 | 49.7784% | 49.8659% | -0.010004 | failed |
| A4 | A4_trend55_intraday20 | 49.4207% | 49.4771% | -0.009242 | failed |
| A5 | A5_weight75 | 49.6462% | 49.6487% | 0.000732 | failed |

Raw reversal20 on the same 25,720 rows/52 weeks: 51.0342% accuracy, 50.9729% weekly balanced accuracy, 0.035934 IC. See [the complete sequence](docs/sequential-approaches.md) for candidate tables, training curves, intervals, rank-only blend controls, timestamps, prediction reproduction and cleanup. No 2017 evaluation or new cost-adjusted portfolio test was performed. No fine-tuning was started by this protocol.

**No candidate qualified for fine-tuning under the registered rule.** Preserve the default model and report this result.
