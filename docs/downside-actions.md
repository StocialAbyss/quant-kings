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

Use the same EMR 7.10.0 reference configuration (one primary/two core m5.xlarge, 30 GiB roots, 200 GiB gp3 per core, replication 2, two executors × two cores/6 GiB). Use one automatically terminating cluster for this complete bounded run. No default promotion. The full raw Hadoop Streaming/Hive/Spark runtime benchmark and repeated workload/resource comparison are separate pending submission work.

Status: implemented; execution pending.

## Availability-driven policy supplement, registered before returns

The strict original open-to-open policy was blocked by six required opening-quote keys across nine stock/holding intervals in 2015. Three of those keys also have no closing quote. Preserve that blocked result and diagnosis; do not fill prices or delete those holdings.

At 2026-11-03T05:37:43Z, before any portfolio returns were computed, register one alternative for every stock/strategy: execute each active signal at the next common market session's recorded open. Liquidate at the last annual signal cutoff open without opening new positions there. The calendar comes from market-wide observed trading dates, never a stock-specific search for a favourable or available price. Audit full quote coverage before calculating returns; remaining missing quotes block the alternative as well. Preserve the original prediction target, trained models, alert budget, cost assumptions and controls. No model refits or model reselection.

Save the signal-to-execution schedule and actual execution dates. This is a separately labelled price-policy supplement driven by corpus availability, not a claim that the originally registered opening-price simulation succeeded. Keep both audits, registration, executed supplementary notebook and all runtime evidence.

The common-delay availability audit also failed (six distinct holding keys remained unpriceable); it was not used to calculate returns. Do not try more execution timings. Correct the overly broad global quote gate instead: the original protocol defines independent yearly ledgers. Run the unchanged original opening-price policy for fully quoted 2014 and 2016, and explicitly mark 2015 unavailable in the business results. Keep every original forecast stock and holding interval within each reported year, retain 2015 classification metrics, and make no pooled all-years performance claim. This yearwise audit correction is fixed before any return calculation; 2016 remains the originally specified main comparison period.
