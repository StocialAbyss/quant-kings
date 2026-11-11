# Final downside-model experiment and decision evaluation

Registered 3 November 2026 before fitting. User authorised implementing the recommended market-context test, optional monthly updates and business-policy evaluation. Run all work on `daryl`, preserve main and the current default model. Stop after these two predeclared modelling hypotheses; no further search for a winning score.

## Model protocol

Retain the original eight-feature scaled logistic model, ridge 0.01, maxIter 100 and tolerance 1e-8. Keep the frozen corpus prepared table, 20-session/5% closing-price loss label, label-maturity guards, full forecast cohorts and 10% alert budget. No new external data, target changes, class weighting, threshold search or new 2017 evaluation. Already-exposed 2014-2016 remain development evidence.

**Context hypothesis:** add exactly one feature, `sigma_20 × basket_negative_fraction_20`. Basket breadth is the fraction of all cutoff-eligible corpus names with negative known 20-session log price movement. Compute it before filtering for available future outcomes, using only predictors whose history ends before the cutoff. It describes the corpus basket, not a verified market index. Persist enriched inputs and include multiplication inside the saved pipeline. The context-source contract requires the full eligible basket when calculating breadth.

Fit original, context candidate and the existing log-sigma-only probability control for 2014 and 2015. Compare context with original using fixed early gates: mean weekly AP gain >=0.002, mean recall loss <=0.002, mean weekly Brier no worse and no year's AP decline >0.005. Select context only if every gate passes; otherwise retain original.

**Frequency hypothesis:** on the selected feature set, compare annual fitting with monthly refitting while retaining all expanding training history. At each first-of-month origin, training anchors and complete label end dates must both be strictly earlier than that origin. Predict only that month's cutoffs. Reuse January's identical annual pipeline; record every origin, training count, latest matured label, coefficient and reuse. Test this separately from shortening training history, which was already unsuccessful. Compare monthly with the chosen annual strategy on the same 2014/2015 gates. Also score a no-alert monthly training-frequency probability control.

Freeze context and frequency choices before any 2016 fit. In 2016 fit original, log-sigma control and chosen annual feature set (collapse duplicate original/chosen); fit monthly only if it passed the early gate. Do not evaluate rejected context/frequency alternatives on 2016. At most 42 actual fits / 45 model cases; identical January cases reuse pipelines. No selection based on portfolio results. Report exact weekly/pooled AP, AUC, alert precision/recall, Brier, accuracy, reliability-bin counts and conditional 8-week-block intervals (2,000 resamples).

## Fixed business-policy protocol

Use one self-financing ledger per strategy and evaluation year, with non-overlapping weekly open-to-next-open holding intervals. This policy uses a 20-session risk forecast updated at weekly decisions; it does not treat overlapping labels as independent investments. Each ledger begins with unit wealth at that year's first eligible cutoff open, and liquidates at the last eligible cutoff open. These are within-year study intervals, not full calendar-year total returns.

At a weekly cutoff, allocate 1/N of post-cost wealth to each forecast-eligible stock. For a filtered strategy hold the top ceil(10% × N) alert allocations as zero-yield cash, without redistributing them. Compare the original ML, early-selected ML (collapse duplicate), historical-sigma filter, unfiltered basket and a **cash-matched control** that spreads the same invested fraction equally across every eligible stock. This separates stock-selection benefit from simply holding more cash.

Track actual pre-rebalance holdings after price drift. Charge proportional costs on the absolute stock purchases/sales, including initial buying and final liquidation. Solve post-fee target weights self-consistently; residual must be <=1e-12. Fix **10 basis points per one-way traded notional** as primary, with 0/5/25 bps sensitivities. These are research assumptions, not verified historical spreads/fees. Do not tune the review budget, cost scenario or policy after seeing outcomes.

Use cleaned recorded opening quotes; if a row was rejected for unrelated fields, recover a valid open only from the same frozen raw corpus CSV and require agreement on overlaps. Conflicting quotes fail. Any remaining missing/invalid required entry or exit quote **blocks the primary portfolio ledger**; do not delete stocks based on future price availability or invent execution prices. Record all such cases. Retain source-price jumps as quality flags rather than screening forecasts using future information.

Report net price-based return, weekly observed maximum drawdown (including trading costs), worst weekly interval, number of weekly losses >=5%, equity/cash exposure and turnover for every strategy/year/cost scenario. Drawdown is observed at weekly opens and cost events; intraperiod losses are not captured. No dividends, cash yield, financing, taxes, market impact or verified corporate-action accounting. Static corpus membership/survivorship and source-price limitations remain. The simulation cannot establish live tradability or realised investment profits.

## Evidence and stopping rule

Record every feature/frequency decision, monthly model schedule, all fitted checkpoints, final model reload checks and reference forecasts. A second Spark application reproduces every final 2016 predictor/month schedule from enriched raw inputs. Retain the executed notebook, YARN and HDFS checks, complete paginated S3 manifest and actual instance/volume cleanup.

Use the same EMR 7.10.0 reference configuration (one primary/two core m5.xlarge, 30 GiB roots, 200 GiB gp3 per core, replication 2, two executors × two cores/6 GiB). Use one automatically terminating cluster for this complete bounded run. No default promotion. The full raw Hadoop Streaming/Hive/Spark runtime benchmark and repeated workload/resource comparison were run later in the combined pipeline (`docs/combined-pipeline.md`).

Status: executed; see results below.

## Availability-driven policy supplement, registered before returns

The strict original open-to-open policy was blocked by six required opening-quote keys across nine stock/holding intervals in 2015. Three of those keys also have no closing quote. Preserve that blocked result and diagnosis; do not fill prices or delete those holdings.

At 2026-11-03T05:37:43Z, before any portfolio returns were computed, register one alternative for every stock/strategy: execute each active signal at the next common market session's recorded open. Liquidate at the last annual signal cutoff open without opening new positions there. The calendar comes from market-wide observed trading dates, never a stock-specific search for a favourable or available price. Audit full quote coverage before calculating returns; remaining missing quotes block the alternative as well. Preserve the original prediction target, trained models, alert budget, cost assumptions and controls. No model refits or model reselection.

Save the signal-to-execution schedule and actual execution dates. This is a separately labelled price-policy supplement driven by corpus availability, not a claim that the originally registered opening-price simulation succeeded. Keep both audits, registration, executed supplementary notebook and all runtime evidence.

The common-delay availability audit also failed (six distinct holding keys remained unpriceable); it was not used to calculate returns. Do not try more execution timings. Correct the overly broad global quote gate instead: the original protocol defines independent yearly ledgers. Run the unchanged original opening-price policy for fully quoted 2014 and 2016, and explicitly mark 2015 unavailable in the business results. Keep every original forecast stock and holding interval within each reported year, retain 2015 classification metrics, and make no pooled all-years performance claim. This yearwise audit correction is fixed before any return calculation; 2016 remains the originally specified main comparison period.

## Executed bounded experiment

- Run `actions-20261103-v1`; source `5e5cfe2f9f7302aed35e4eba1a17d5f064243142`.
- Started 2026-11-03T05:23:19.129812+00:00; completed 2026-11-03T05:27:24.530354+00:00.
- 30 actual fits / 32 model cases, including explicitly reused January fits.
- Selected **A0_original8**; annual feature choice **A0_original8**. All choices frozen at 2026-11-03T05:26:29.036266+00:00 before 2016 fitting and before portfolio evaluation.
- Default model unchanged; no independent validation or new 2017 evaluation.

## Registered early gates

| Test | Compared with | Mean AP change | Mean recall change | Mean Brier change | Accepted? |
|---|---|---:|---:|---:|---|
| A1_basket_stress | A0_original8 | -0.005888 | -0.002098 | +0.003126 | False |
| M1_monthly_expanding | A0_original8 | +0.001492 | -0.000097 | -0.001117 | False |

The context interaction adds cross-stock information known at each cutoff. Monthly fitting preserves all expanding history and uses only labels matured before the first day of each prediction month. Gate results describe exposed development data, not independent discoveries. Rejected later-period alternatives were not evaluated.

## All prediction results

| Year | Strategy / rule | Weekly AP | Pooled AP | Alert precision | Event recall | Weekly ROC-AUC | Brier | Alert-decision accuracy |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 2014 | A0_original8 | 0.354117 | 0.298228 | 0.389388 | 0.152531 | 0.633245 | 0.192041 | 0.719144 |
| 2014 | A1_basket_stress | 0.358845 | 0.317150 | 0.399829 | 0.156554 | 0.631344 | 0.190688 | 0.721267 |
| 2014 | B1_log_sigma_only | 0.355642 | 0.273072 | 0.398458 | 0.155883 | 0.644233 | 0.193185 | 0.721007 |
| 2014 | M1_monthly_expanding | 0.342327 | 0.282290 | 0.368849 | 0.144485 | 0.613480 | 0.193231 | 0.714985 |
| 2014 | global_frequency | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.192002 | 0.741541 |
| 2014 | historical_sigma | 0.355642 | 0.273072 | 0.398458 | 0.155883 | 0.644233 | n/a | 0.721007 |
| 2014 | history_frequency | 0.329488 | 0.289083 | 0.349336 | 0.136607 | 0.602527 | 0.218374 | 0.711086 |
| 2014 | monthly_frequency | 0.258056 | 0.262215 | n/a | 0.000000 | 0.500000 | 0.192338 | 0.741541 |
| 2014 | never_event | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.258056 | 0.741541 |
| 2014 | recent_loss | 0.307212 | 0.261435 | 0.327335 | 0.128059 | 0.514307 | n/a | 0.706624 |
| 2015 | A0_original8 | 0.454224 | 0.430706 | 0.522090 | 0.150761 | 0.600689 | 0.230279 | 0.655169 |
| 2015 | A1_basket_stress | 0.437719 | 0.400087 | 0.493418 | 0.142542 | 0.580361 | 0.237885 | 0.649385 |
| 2015 | B1_log_sigma_only | 0.459810 | 0.451529 | 0.519745 | 0.150147 | 0.619638 | 0.233893 | 0.654698 |
| 2015 | M1_monthly_expanding | 0.468998 | 0.436447 | 0.549278 | 0.158611 | 0.615795 | 0.226855 | 0.660654 |
| 2015 | global_frequency | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.238174 | 0.650713 |
| 2015 | historical_sigma | 0.459810 | 0.451529 | 0.519745 | 0.150147 | 0.619638 | n/a | 0.654698 |
| 2015 | history_frequency | 0.456229 | 0.439940 | 0.524416 | 0.151497 | 0.601955 | 0.251139 | 0.655641 |
| 2015 | monthly_frequency | 0.349285 | 0.357164 | n/a | 0.000000 | 0.500000 | 0.235947 | 0.650713 |
| 2015 | never_event | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.349285 | 0.650713 |
| 2015 | recent_loss | 0.392349 | 0.390878 | 0.443076 | 0.127944 | 0.509580 | n/a | 0.639230 |
| 2016 | A0_original8 | 0.407838 | 0.350865 | 0.447530 | 0.150487 | 0.619171 | 0.211652 | 0.688584 |
| 2016 | B1_log_sigma_only | 0.409380 | 0.349769 | 0.449388 | 0.151174 | 0.625030 | 0.208281 | 0.688956 |
| 2016 | global_frequency | 0.300945 | 0.300801 | n/a | 0.000000 | 0.500000 | 0.210581 | 0.699199 |
| 2016 | historical_sigma | 0.409380 | 0.349769 | 0.449388 | 0.151174 | 0.625030 | n/a | 0.688956 |
| 2016 | history_frequency | 0.375170 | 0.331814 | 0.404820 | 0.136070 | 0.599118 | 0.253165 | 0.679952 |
| 2016 | never_event | 0.300945 | 0.300801 | n/a | 0.000000 | 0.500000 | 0.300945 | 0.699199 |
| 2016 | recent_loss | 0.333714 | 0.363536 | 0.355801 | 0.119594 | 0.506521 | n/a | 0.670040 |

All 2016 classification comparisons use the same 24,212 realised rows / 7,283 events over 49 evaluable weeks, with alerts selected from all 26,220 cutoff forecasts before outcome filtering. Portfolio pricing uses all forecasts in its within-year holding intervals, including forecasts whose 20-session labels are unavailable. The classification and portfolio horizons therefore differ by design.

## Conditional paired 2016 comparisons

| Selected minus | AP difference | Conditional 95% AP interval |
|---|---:|---|
| B1_log_sigma_only | -0.001542 | [-0.012185, +0.009394] |
| global_frequency | +0.106893 | [+0.073682, +0.141732] |
| historical_sigma | -0.001542 | [-0.012185, +0.009394] |

Circular eight-week blocks, 2,000 resamples. Intervals do not correct for all earlier searches on the same market years.

## Probability reliability

| 2016 strategy | Bin | Rows | Mean predicted event probability | Observed event rate |
|---|---:|---:|---:|---:|
| A0_original8 | 1 | 382 | 0.194570 | 0.201571 |
| A0_original8 | 2 | 12311 | 0.252405 | 0.270896 |
| A0_original8 | 3 | 7546 | 0.341958 | 0.321760 |
| A0_original8 | 4 | 2639 | 0.441343 | 0.334975 |
| A0_original8 | 5 | 887 | 0.540651 | 0.386697 |
| A0_original8 | 6 | 284 | 0.643159 | 0.426056 |
| A0_original8 | 7 | 93 | 0.740922 | 0.483871 |
| A0_original8 | 8 | 52 | 0.845485 | 0.711538 |
| A0_original8 | 9 | 18 | 0.943850 | 0.722222 |
| B1_log_sigma_only | 1 | 503 | 0.185705 | 0.176938 |
| B1_log_sigma_only | 2 | 11899 | 0.260911 | 0.262459 |
| B1_log_sigma_only | 3 | 10006 | 0.338686 | 0.335799 |
| B1_log_sigma_only | 4 | 1660 | 0.432862 | 0.382530 |
| B1_log_sigma_only | 5 | 132 | 0.530343 | 0.507576 |
| B1_log_sigma_only | 6 | 12 | 0.618242 | 0.750000 |

These reliability bins assess whether predicted probabilities correspond to observed event frequencies. Sparse bins and overlapping labels limit precision; lower Brier alone does not establish calibration or profitable decisions.

## Fixed portfolio-review policy

Execution audit: **completed_original_policy_with_explicit_blocked_years**. Required holding rows: 300588; missing execution rows: 36; flagged open-price jump rows: 44. Raw-only opening quotes recovered from the same corpus: 12.

The unfiltered basket invests across all eligible names. CASH_MATCHED keeps the same cash fraction as the risk filters while spreading invested money uniformly. Filters hold flagged allocations in cash without redistributing. Pre-trade weights drift with prices; trading fees include initial purchases and final liquidation. No stock is removed using future return or label availability.


**Unavailable business period: 2015.** The original global quote gate was too broad: ledgers are independent by year. The unchanged original opening-price policy is reported for complete years 2014, 2016 only. No stock/interval was deleted within a reported year, no execution prices were filled, and no pooled all-years return is reported. All three years remain in the classification results. The common-delay availability alternative also failed and was never used to calculate returns. The yearwise gate correction was registered before any portfolio returns were inspected.


### Primary 10-bps one-way cost assumption

| Study year | Strategy | Net price return | Weekly observed max drawdown | Worst week | Weeks losing >=5% | Mean equity weight | One-way turnover sum |
|---|---|---:|---:|---:|---:|---:|---:|
| 2014 | A0_original8 | 15.49% | -5.71% | -3.79% | 0 | 89.89% | 7.493454 |
| 2014 | CASH_MATCHED | 15.71% | -5.98% | -3.89% | 0 | 89.89% | 2.681581 |
| 2014 | NO_FILTER | 17.53% | -6.64% | -4.33% | 0 | 100.00% | 2.981626 |
| 2014 | historical_sigma | 15.55% | -5.80% | -3.65% | 0 | 89.89% | 5.249434 |
| 2016 | A0_original8 | 12.06% | -7.69% | -4.27% | 0 | 89.89% | 5.304900 |
| 2016 | CASH_MATCHED | 14.29% | -8.45% | -4.83% | 0 | 89.89% | 2.902489 |
| 2016 | NO_FILTER | 15.91% | -9.39% | -5.38% | 1 | 100.00% | 3.230830 |
| 2016 | historical_sigma | 13.33% | -7.38% | -4.32% | 0 | 89.89% | 4.933338 |

### 2016 cost sensitivity; same fixed policy

| Strategy | One-way cost bps | Net price return | Weekly observed max drawdown |
|---|---:|---:|---:|
| A0_original8 | 0 | 12.66% | -7.57% |
| A0_original8 | 5 | 12.36% | -7.63% |
| A0_original8 | 10 | 12.06% | -7.69% |
| A0_original8 | 25 | 11.17% | -7.88% |
| CASH_MATCHED | 0 | 14.62% | -8.35% |
| CASH_MATCHED | 5 | 14.45% | -8.40% |
| CASH_MATCHED | 10 | 14.29% | -8.45% |
| CASH_MATCHED | 25 | 13.79% | -8.60% |
| NO_FILTER | 0 | 16.28% | -9.28% |
| NO_FILTER | 5 | 16.10% | -9.33% |
| NO_FILTER | 10 | 15.91% | -9.39% |
| NO_FILTER | 25 | 15.35% | -9.55% |
| historical_sigma | 0 | 13.89% | -7.26% |
| historical_sigma | 5 | 13.61% | -7.32% |
| historical_sigma | 10 | 13.33% | -7.38% |
| historical_sigma | 25 | 12.49% | -7.56% |

### Interpretation of the prespecified 2016 comparison

ML net price return is 12.06% with weekly observed maximum drawdown -7.69%. The historical-risk rule gives 13.33% and -7.38% respectively. The matched-cash basket gives 14.29% and -8.45%.

The simple historical-risk filter has both a higher simulated net price return and a smaller weekly observed maximum drawdown than ML in this fixed 2016 comparison. ML therefore has no demonstrated incremental benefit on those two business measures. This does not establish a universal ranking of methods or profitability.

The cash-matched control is essential: comparison with an entirely invested basket alone would mix stock selection with the effect of holding cash. Lower drawdown can come with foregone return; no policy was selected or retuned using these outcomes.


Study pricing periods: 2014: 2014-01-03 to 2014-12-26, 2016: 2016-01-04 to 2016-12-30. These are first-to-last eligible cutoff opens, not full calendar-year total returns.


The simulated results use source prices only. They exclude dividends, cash interest, financing, taxes, market impact, intraperiod drawdowns and verified corporate-action accounting. Static survivor membership and source-price jumps limit interpretation. The cost inputs are declared assumptions, not reconstructed actual spreads. Neither a positive simulated return nor a smaller weekly drawdown proves executable profits, independent skill, or model superiority.

## Persistence and stopping point

- Original 2016 refit error: 1.7430501486614958e-13; alert changes 0.
- Enriched breadth inputs, all fitted checkpoints, monthly schedules, cutoff references, full weekly metrics and policy ledgers remain in the recorded S3 run prefix.
- Stop the model search after this bounded experiment. Preserve the default prototype and report both positive and negative findings. The raw-data runtime benchmarks and the combined submission were completed later (`docs/combined-pipeline.md`).

### Replaying this component on fresh EMR

Use the recorded reference configuration and helper files from `scripts/recovery`, with `config/downside-actions-plan.json` staged in the same working folder. Install the pinned notebook dependencies recorded in launch.json. Always choose a new run ID and output prefix; the exported notebooks record the original ID and must not overwrite archived evidence. Keep the frozen input inventory and model settings unchanged. This replay covers this component only; the full raw-data submission notebook is described in `docs/combined-pipeline.md`.

Run `execute_downside_actions.py` for model development/reload, then the read-only `diagnose_action_quotes.py` and `run_action_policy_supplement.py --audit-only` availability checks. Run `execute_action_policy_supplement.py` for the original yearwise-gated policy, followed by `collect_action_policy_supplement.py` for all five application and HDFS/manifest checks. Pass the same new run ID and staged plan to every command; stage custom helper modules through Spark --py-files as shown in the notebook runners. The delayed variant is availability-audit only and is not used for returns.


[Development aggregates](../evidence/downside-actions/data-locations.json), [frozen selection](../evidence/downside-actions/early-selection.json), [business audit](../evidence/downside-actions/business-audit.json), [quote diagnosis](../evidence/downside-actions/quote-diagnosis.json), [yearwise registration](../evidence/downside-actions/policy-yearwise-registration.json), [fresh reload](../evidence/downside-actions/reload.json), [runtime](../evidence/downside-actions/runtime.json), [verification](../evidence/downside-actions/verification.json), [cleanup](../evidence/downside-actions/cleanup.json), [manifest](../evidence/downside-actions/data-locations.json), [model notebook](../notebooks/Downside_Actions_Executed.ipynb), and [original-policy yearwise notebook](../notebooks/Downside_Policy_Supplement_Executed.ipynb).


## Aggregate figures

![2016 probability reliability](figures/downside-actions-reliability.svg)

![2016 fixed-policy price outcomes](figures/downside-actions-business.svg)


## Verified closure

- Source CI passed 91 checks. Context timing, monthly maturity, reuse, gates, cohort/confusion counts and the portfolio compounding/fees/drawdown aggregates independently verified.
- All 5 YARN apps succeeded, including availability audits and the separate original-policy evaluation. 2 final predictor checks had zero probability error and zero alert changes; model and supplementary notebooks have no errors.
- HDFS healthy, replication 2; 712 files / 18044988 logical bytes reconciled to the complete paginated S3 manifest.
- Cluster `j-02997222QJWOEZICF2Z7` terminated at 2026-11-03T05:52:47.544000+00:00. All captured instances and volumes removed; checked 2026-11-03T05:57:21.638430+00:00.
