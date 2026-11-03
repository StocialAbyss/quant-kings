# Downside-event model evaluations

**Current direction:** a 5% closing-price loss from the hypothetical entry-session opening reference within twenty observed sessions. Forecasts support a top-10% analyst risk-review list. This is a new target; its accuracy is not comparable with the earlier return-direction task.

The complete [earlier continuation/reversal evaluations](evaluations-continuation-archive-20261102.md) are preserved. See [the registered downside specification](docs/downside-pivot.md) and [current guideline](projectguideline.md).

- Source commit: `8227f1e03b7ea5befe3e1461d1353122bec3fac7`; run `downside-20261102-v1`.
- Registered 2026-11-02T15:01:11Z; started 2026-11-02T15:29:00.502726+00:00; completed 2026-11-02T15:32:22.101058+00:00.
- Fits: 9 of at most ten. Selected candidate using 2014/2015 only: **D1_logistic8**. Preselected heuristic: **historical_sigma**.
- No new 2017 evaluation. These are exploratory new-target development results, not a restored independent holdout.

## Outcome prevalence and availability

| Evaluation year | Cutoff forecasts | Complete within-year outcomes | Loss events | Event prevalence | Unavailable horizons / boundary |
|---|---:|---:|---:|---:|---:|
| 2014 | 25061 | 23083 | 5966 | 25.85% | 1978 |
| 2015 | 25342 | 23339 | 8152 | 34.93% | 2003 |
| 2016 | 26220 | 24212 | 7283 | 30.08% | 2008 |

Each stock-cutoff pair is one outcome; overlapping positive windows are not separate independent crashes or trades. Complete negative outcomes require the full twenty-session path. Unavailable paths are not filled as safe. Entry gaps from the previous holding mark are outside this target. Past flat movements remain eligible. Stock-specific history uses only matured events available before the cutoff.

## 2016 comparison

| Model / rule | Mean weekly AP | Pooled AP | Weekly ROC-AUC | Alert precision | Event recall | Alert-decision accuracy | Balanced accuracy | Brier |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| global_frequency | 0.300945 | 0.300801 | 0.500000 | n/a | 0.000000 | 0.699199 | 0.500000 | 0.210581 |
| never_event | 0.300945 | 0.300801 | 0.500000 | n/a | 0.000000 | 0.699199 | 0.500000 | 0.300945 |
| history_frequency | 0.375170 | 0.331814 | 0.599118 | 0.404820 | 0.136070 | 0.679952 | 0.532774 | 0.253165 |
| historical_sigma | 0.409380 | 0.349769 | 0.625030 | 0.449388 | 0.151174 | 0.688956 | 0.546764 | n/a |
| recent_loss | 0.333714 | 0.363536 | 0.506521 | 0.355801 | 0.119594 | 0.670040 | 0.515470 | n/a |
| D1_logistic8 | 0.407838 | 0.350865 | 0.619171 | 0.447530 | 0.150487 | 0.688584 | 0.546827 | 0.211652 |

Mean weekly AP is exact non-interpolated average precision, with ties handled as score groups. Pooled AP is a separate all-row aggregate. ROC-AUC, Brier and balanced accuracy average weekly values; precision/recall and ordinary accuracy pool confusion counts. AP is undefined in weeks with no events; valid-week counts are retained in the evidence.

The global-frequency and never-event baselines issue no alerts and have zero event recall. Their high ordinary accuracy can simply reflect the non-event majority. Other rules and models use the same top-10% cutoff review budget. Probabilistic forecasts have Brier scores; heuristic ranking scores do not.

### Cutoff alert availability

| Rule / model | Cutoff alerts | Evaluated alerts | Unavailable alert outcomes | Valid AP weeks / evaluated weeks |
|---|---:|---:|---:|---|
| history_frequency | 2650 | 2448 | 202 | 49 / 49 |
| historical_sigma | 2650 | 2450 | 200 | 49 / 49 |
| recent_loss | 2650 | 2448 | 202 | 49 / 49 |
| D1_logistic8 | 2650 | 2449 | 201 | 49 / 49 |

## Early-fold candidate selection

| Candidate / heuristic | 2014 weekly AP | 2015 weekly AP | Mean early AP | 2014 event recall | 2015 event recall |
|---|---:|---:|---:|---:|---:|
| history_frequency | 0.329488 | 0.456229 | 0.392858 | 0.136607 | 0.151497 |
| historical_sigma | 0.355642 | 0.459810 | 0.407726 | 0.155883 | 0.150147 |
| recent_loss | 0.307212 | 0.392349 | 0.349781 | 0.128059 | 0.127944 |
| D1_logistic8 | 0.354117 | 0.454224 | 0.404170 | 0.152531 | 0.150761 |
| D2_boost8 | 0.334111 | 0.441317 | 0.387714 | 0.141804 | 0.149902 |
| D3_forest8 | 0.344247 | 0.442941 | 0.393594 | 0.148843 | 0.151374 |
| D4_boost14 | 0.338982 | 0.443178 | 0.391080 | 0.147167 | 0.148798 |

## Pilot decision and uncertainty

Strongest observed 2016 heuristic by AP, reported for context rather than candidate selection: **historical_sigma**.

| Check | Result |
|---|---|
| beats_best_2016_heuristic_ap | not established |
| matches_or_beats_heuristic_recall | not established |
| brier_no_worse_than_global | not established |
| positive_ap_interval | not established |
| credible_advantage | not established |

| Comparison | AP difference | Conditional 95% interval | Paired weeks |
|---|---:|---|---:|
| D1_logistic8 minus global_frequency | +0.106893 | [+0.073682, +0.141732] | 49 |
| D1_logistic8 minus historical_sigma | -0.001542 | [-0.012185, +0.009394] | 49 |

Intervals use eight-week circular blocks and 2,000 resamples. Overlapping horizons and prior searches limit independent inference. The pilot did not meet every registered credible-advantage check; report the component results rather than claiming a validated advantage. No fine-tuning, loss threshold search or new 2017 evaluation was performed.

## Selected-model probability calibration

| Probability bin | Observations | Mean predicted event probability | Observed event rate |
|---|---:|---:|---:|
| 0.1-0.2 | 382 | 0.194570 | 0.201571 |
| 0.2-0.3 | 12311 | 0.252405 | 0.270896 |
| 0.3-0.4 | 7546 | 0.341958 | 0.321760 |
| 0.4-0.5 | 2639 | 0.441343 | 0.334975 |
| 0.5-0.6 | 887 | 0.540651 | 0.386697 |
| 0.6-0.7 | 284 | 0.643159 | 0.426056 |
| 0.7-0.8 | 93 | 0.740922 | 0.483871 |
| 0.8-0.9 | 52 | 0.845485 | 0.711538 |
| 0.9-1.0 | 18 | 0.943850 | 0.722222 |

## Source-price quality sensitivity

The primary cohort is unchanged. The following conditional diagnostic removes complete outcome windows containing a daily close change beyond +/-40%. It uses future label-quality information and is not a permissible forecast-time screening rule.

| Rule / model | Remaining rows | Remaining events | Weekly AP | Event recall |
|---|---:|---:|---:|---:|
| global_frequency | 24207 | 7281 | 0.300919 | 0.000000 |
| never_event | 24207 | 7281 | 0.300919 | 0.000000 |
| history_frequency | 24207 | 7281 | 0.375186 | 0.136108 |
| historical_sigma | 24207 | 7281 | 0.409203 | 0.150941 |
| recent_loss | 24207 | 7281 | 0.333753 | 0.119626 |
| D1_logistic8 | 24207 | 7281 | 0.407782 | 0.150254 |

## Fit chronology and artifacts

| Year | Model | Training rows | Training events | Latest training label | Fit started UTC | Evaluation completed UTC |
|---|---|---:|---:|---|---|---|
| 2014 | D1_logistic8 | 14239 | 3344 | 2013-12-27 | 2026-11-02T15:30:45.954690+00:00 | 2026-11-02T15:30:59.337254+00:00 |
| 2015 | D1_logistic8 | 39247 | 9613 | 2014-12-26 | 2026-11-02T15:30:59.869484+00:00 | 2026-11-02T15:31:06.926480+00:00 |
| 2014 | D2_boost8 | 14239 | 3344 | 2013-12-27 | 2026-11-02T15:31:07.327304+00:00 | 2026-11-02T15:31:18.957782+00:00 |
| 2015 | D2_boost8 | 39247 | 9613 | 2014-12-26 | 2026-11-02T15:31:19.358713+00:00 | 2026-11-02T15:31:29.854364+00:00 |
| 2014 | D3_forest8 | 14239 | 3344 | 2013-12-27 | 2026-11-02T15:31:30.250264+00:00 | 2026-11-02T15:31:36.254956+00:00 |
| 2015 | D3_forest8 | 39247 | 9613 | 2014-12-26 | 2026-11-02T15:31:36.662212+00:00 | 2026-11-02T15:31:43.671347+00:00 |
| 2014 | D4_boost14 | 14239 | 3344 | 2013-12-27 | 2026-11-02T15:31:44.063794+00:00 | 2026-11-02T15:31:54.330241+00:00 |
| 2015 | D4_boost14 | 39247 | 9613 | 2014-12-26 | 2026-11-02T15:31:54.699216+00:00 | 2026-11-02T15:32:04.907376+00:00 |
| 2016 | D1_logistic8 | 64528 | 18497 | 2015-12-24 | 2026-11-02T15:32:05.383152+00:00 | 2026-11-02T15:32:13.273295+00:00 |

The historical watchlist contains probabilities, cutoff-selected alerts and normalized research-attention weights, including forecasts with unavailable future outcomes. Weights allocate review attention, not investment capital. Calibration, risk ranking and recall do not demonstrate prevented portfolio losses or executable profits.

[Development aggregates](evidence/downside/development.json), [reload](evidence/downside/reload.json), [runtime](evidence/downside/runtime.json), [verification](evidence/downside/verification.json), [cleanup](evidence/downside/cleanup.json), [registry](evidence/downside/registry.json), [manifest](evidence/downside/artifact-manifest.json), and [executed notebook](notebooks/Downside_Pilot_Executed.ipynb). Full weekly results, prepared labels/features, model checkpoints and risk-watchlist files remain under the recorded S3 prefix.


## Model accuracy benchmark - 3 November 2026

User-selected scope: model accuracy and seed stability from saved prepared inputs. Four fixed configurations were fitted at seeds 1234/2026/3407 over three chronological folds (36 fits); equal-probability three-seed ensembles were also scored without extra fits. Selection was frozen on 2014/2015 before 2016 fitting. This is not the full raw-pipeline/resource benchmark.

| 2016 strategy | Mean weekly AP | Alert precision | Event recall | Brier |
|---|---:|---:|---:|---:|
| D1_logistic8_mean3 | 0.407838 | 0.447530 | 0.150487 | 0.211652 |
| historical_sigma | 0.409380 | 0.449388 | 0.151174 | n/a |
| global_frequency | 0.300945 | n/a | 0.000000 | 0.210581 |

Readiness for limited exploratory tuning: **not established**. The default downside prototype remains unchanged. See [the complete benchmark](docs/accuracy-benchmark.md) for every seed, ensemble, early-selection decision, uncertainty interval, saved-model check and cloud cleanup. Three seeds do not create independent market data. No new 2017 evaluation or profit test was performed.


## Sequential downside refinement - 3 November 2026

Three causal feature additions were tested one at a time with acceptance rules fixed before fitting; 12 fits in total. All choices used 2014/2015 and were frozen before 2016. Already-exposed years remain development evidence.

| Stage | Added feature | Kept? |
|---|---|---|
| R1_log_sigma | log_sigma_20 | no |
| R2_downside_asymmetry | downside_sigma_ratio_20 | no |
| R3_trend_risk | trend_risk_interaction_20 | no |

| 2016 strategy | Weekly AP | Alert precision | Event recall | Brier |
|---|---:|---:|---:|---:|
| R0_original8 | 0.407838 | 0.447530 | 0.150487 | 0.211652 |
| B1_log_sigma_only | 0.409380 | 0.449388 | 0.151174 | 0.208281 |
| historical_sigma | 0.409380 | 0.449388 | 0.151174 | n/a |
| global_frequency | 0.300945 | n/a | 0.000000 | 0.210581 |

Selected **R0_original8**; conditional assessment passes all checks: **False**. Default model unchanged. See [complete experiment](docs/downside-refinement.md) for per-feature effects, uncertainty, calibration and reproduction evidence. No portfolio-profit test or new 2017 evaluation.

The risk-only control has worse Brier than the original in both earlier years. Its favourable 2016 probability error does not establish general superiority.


## Downside training-history windows - 3 November 2026

Compared recent 6/12/24 calendar months against expanding history, keeping annual refit frequency, features, labels, model settings and review budget fixed. 12 evaluated model cases used 9 actual fits; identical nested histories reused pipelines.

| Early window comparison | Mean AP difference | Mean Brier difference | Passed gates? |
|---|---:|---:|---|
| W1_recent6m | -0.018954 | 0.000963 | False |
| W2_recent12m | -0.008591 | -0.000389 | False |
| W3_recent24m | 0.000000 | 0.000000 | False |

Selected **W0_expanding8**, frozen on 2014/2015 before 2016 fitting.

| 2016 strategy | Weekly AP | Alert precision | Event recall | Brier |
|---|---:|---:|---:|---:|
| W0_expanding8 | 0.407838 | 0.447530 | 0.150487 | 0.211652 |
| B1_log_sigma_only | 0.409380 | 0.449388 | 0.151174 | 0.208281 |
| historical_sigma | 0.409380 | 0.449388 | 0.151174 | n/a |
| global_frequency | 0.300945 | n/a | 0.000000 | 0.210581 |

Conditional assessment passes all checks: **False**. Default model unchanged. See [full experiment](docs/downside-windows.md) for actual training histories, duplicate-fit reuse, gates, uncertainty and reproduction. Already-exposed years are development evidence; no new 2017 evaluation, monthly retraining or profit test.


## Final context, monthly updates and business policy - 3 November 2026

Completed the bounded [context/frequency/decision experiment](docs/downside-actions.md). 30 actual fits / 32 cases.

| Early test | AP change | Brier change | Accepted? |
|---|---:|---:|---|
| A1_basket_stress | -0.005888 | 0.003126 | False |
| M1_monthly_expanding | 0.001492 | -0.001117 | False |

Selected **A0_original8** before 2016 fits. Default unchanged. Prediction assessment passes all checks: **False**. Business audit: **completed_original_policy_with_explicit_blocked_years**. See the full report for matched-cash/risk-rule comparisons, fixed-cost sensitivity, reliability bins and execution evidence. These are exposed-year development comparisons and price-only simulations, not verified investment profits. No further model search in this bounded plan.

| Fixed 2016 policy, 10 bps one-way cost | Net price return | Weekly observed max drawdown |
|---|---:|---:|
| A0_original8 | 12.06% | -7.69% |
| CASH_MATCHED | 14.29% | -8.45% |
| NO_FILTER | 15.91% | -9.39% |
| historical_sigma | 13.33% | -7.38% |

The original policy is computable for 2014 and 2016. The 2015 business ledger is explicitly unavailable due to missing execution quotes; its classification results remain included. No stocks/intervals were deleted within reported yearly ledgers, and no pooled all-years return is claimed.

## Risk-first screening and regularisation - 3 November 2026

Completed the user-authorised [risk-first study](docs/downside-sparse.md): eight single-predictor additions followed by a nine-setting ridge/elastic-net/L1 grid per feature set. 70 actual fits / 74 cases. Selected **T_screened_l1000_a00** using only 2014/2015 gates before 2016 fitting.

| 2016 model | Weekly AP | Precision | Recall | Brier |
| --- | --- | --- | --- | --- |
| S0_risk_only | 0.409380 | 0.449388 | 0.151174 | 0.208281 |
| T_screened_l1000_a00 | 0.407549 | 0.449346 | 0.151037 | 0.208539 |
| C0_original8 | 0.407838 | 0.447530 | 0.150487 | 0.211652 |

Ranking and probability quality are separate outcomes. Already-exposed years remain development evidence; no new 2017 test, portfolio rerun or default promotion. Main unchanged. See the full report for per-predictor decisions, every grid setting, coefficients, uncertainty and verified resource cleanup.

## Alert thresholds and reduced-input shallow boosting - 3 November 2026

Completed the user-authorised [sequential experiment](docs/downside-decisions.md). Tested 5/10/15/20% alert budgets on frozen risk-only scores. Operating-point guardrails passed: **True**. AP/AUC/Brier remain unchanged when only the alert budget changes.



| 2016 risk-only review budget | Precision | Recall | Accuracy | Weekly AP |
| --- | --- | --- | --- | --- |
| 5% | 45.55% | 7.66% | 69.47% | 0.409380 |
| 10% | 44.94% | 15.12% | 68.90% | 0.409380 |
| 15% | 43.01% | 21.57% | 67.81% | 0.409380 |
| 20% | 41.41% | 27.65% | 66.47% | 0.409380 |

The 15% budget passed the assumed recall/precision guardrails in all three years, at roughly 50% more review capacity. It is an operating-point option, not better predictive accuracy, ranking or established investment benefit.

Although the operating-point gate passed, AP remained unchanged. A separately registered follow-up ran the eight-setting reduced-input GBT grid: 17 fits. Early-selected **G_d1_s10_n60**; early eligible **False**; final success checks **False**.

| 2016 at 10% budget | Weekly AP | Precision | Recall | Brier |
| --- | --- | --- | --- | --- |
| P10 | 0.409380 | 0.449388 | 0.151174 | 0.208281 |
| G_d1_s10_n60 | 0.391408 | 0.435458 | 0.146368 | 0.212429 |

All source checks and independent aggregate checks passed; saved models reproduce after fresh reload. All study EC2/EBS resources were removed. Exposed-year development evidence, no new 2017 evaluation, default promotion or portfolio rerun. Main unchanged.


## Agreed project benchmark and review policy - 3 November 2026

Adopted risk-only logistic regression (`log_sigma_20`) as the project benchmark, retaining the 10% alert budget for model comparisons. A 15% watchlist is an optional operating point when greater analyst review capacity is available. This records the current project choice; it does not rewrite earlier experiment selections or claim a production deployment. The 15% option improves recall at lower precision and accuracy; AP remains 0.409380 in the 2016 development assessment. No consistent predictive advantage over historical-risk ranking or improved investment returns has been established. See [the short guideline](projectguideline.md) and [the complete pipeline](projectpipeline.md).


## Handoff publication and repository cleanup - 3 November 2026

The current handoff, concise guideline, evaluation ledger and their versioned source/evidence are published on `main`. Start new integration work from `main`; retain the existing team README. Source and notebook navigation now distinguishes current downside work from historical experiments. The cleanup preserves reproducibility records and curated data, and ignores local credentials, caches and bulk generated files.
