# Downside training-history experiment

Registered 3 November 2026 before fitting. The user approved testing rolling training windows after three feature additions failed. Work is restricted to `daryl`; main and the default prototype remain unchanged.

## Question and fixed scope

Does restricting the training observations to recent history improve the existing eight-feature logistic downside model? Compare expanding history with the most recent 6, 12 and 24 calendar months at each annual evaluation origin. **All models are fitted once per year**; this isolates history length and does not test monthly/weekly refitting.

Features, scaled logistic settings (ridge 0.01, maxIter 100, tolerance 1e-8), prepared table, missing-horizon rules, 20-session/5% closing-price loss target and top-10% alert budget are fixed. No new sources, feature additions, threshold search, class reweighting or new 2017 evaluation. Already-exposed 2014-2016 remain development evidence.

For evaluation year Y, expanding training requires anchor_date < Y-01-01 and label_end_date < Y-01-01, with complete labels. A window additionally requires anchor_date >= Y-01-01 minus 6/12/24 calendar months. Feature histories may extend before the training-row window, but always precede the forecast. The lower bound is inclusive; the future outcome must fully mature before the annual origin.

The corpus starts in 2013 and requires feature warm-up. Some early 12/24-month windows contain the same available observations as expanding history. Record requested boundaries, actual first/last anchors, row/event counts and prior. Reuse fitted pipelines for identical nested histories with identical feature sets, explicitly logging aliases; these are not independent experiments.

## Early selection and later check

Evaluate all four history policies on train-through-2013/evaluate-2014 and train-through-2014/evaluate-2015. Compare each rolling policy with expanding: accept only if the mean weekly AP gain is at least 0.002, mean alert recall falls by at most 0.002, mean weekly Brier does not increase, and neither year's AP declines by more than 0.005. These practical gates are fixed before fitting and are not significance tests.

Select among accepted rolling policies and expanding by highest early mean weekly AP, then mean alert recall and ID. Expanding remains selected if all alternatives fail. Freeze the selected policy and complete gate results in S3 **before every 2016 fit**. Fit only selected, expanding and the existing expanding-history log-sigma-only probability control for 2016, collapsing duplicate selected/expanding cases. Rejected windows are not evaluated on 2016.

Use the same five rules plus the log-sigma-only control. Also score a constant probability equal to each rolling window's training event rate; it issues no alerts. This distinguishes improvements from adapting the class prior from improvements in stock ordering. At most thirteen evaluated model cases (ten early, two/three late) and thirteen actual fits; duplicate histories reduce actual fits.

Report exact weekly/pooled AP, ROC-AUC, alert precision/recall, Brier, balanced and ordinary alert-decision accuracy, training priors/coefficients, probability bins and paired 8-week circular-block intervals (2,000 resamples). The selected strategy's conditional assessment requires higher AP and no lower recall than the strongest risk comparator, Brier no worse than expanding global frequency or its matched-window frequency control, and a positive lower AP-difference interval bound. It is not independent validation or proof of profitable decisions.

## Execution and artifacts

Reference EMR 7.10.0 configuration: one primary/two core m5.xlarge, 30 GiB roots, one 200 GiB gp3 per core (3,000 IOPS/125 MiB/s), HDFS replication 2, two executors each two cores/6 GiB. Prepared inputs only; no raw restaging. Automatic termination after completion/failure, with actual storage capture and cleanup verification.

Save full final pipelines, all evaluated model reference predictions, fit-case/reuse log, frozen selection and window gates, weekly results, executed notebook and runtime evidence. Reproduce the original eight-feature model against the saved pilot; reload every final pipeline in a fresh Spark application and verify probabilities/alerts. No automatic model promotion. This run does not complete the coursework raw Hadoop Streaming/Hive/Spark benchmark or repeated workload/resource comparison.

Status: executed; see results below.

## Executed history-window experiment

- Run `windows-20261103-v1`; source `6d4c480626f5b474463c6844b661edb057c21060`.
- Started 2026-11-03T04:05:00.428272+00:00; completed 2026-11-03T04:07:16.166098+00:00.
- 12 evaluated model cases, 9 actual fits; 3 duplicate-history cases reused fitted pipelines.
- Selected **W0_expanding8** using early-period gates. Choice frozen at 2026-11-03T04:06:47.916076+00:00 before every 2016 fit. Default model unchanged.

## Training cases and actual available history

| Year | Policy | Requested months | Lower anchor bound | Actual first anchor | Actual last anchor | Latest matured label | Rows | Events | Prior | Reused from |
|---|---|---:|---|---|---|---|---:|---:|---:|---|
| 2014 | W0_expanding8 | expanding | source start | 2013-05-10 | 2013-11-29 | 2013-12-27 | 14239 | 3344 | 0.234848 | new fit |
| 2014 | W1_recent6m | 6 | 2013-07-01 | 2013-07-05 | 2013-11-29 | 2013-12-27 | 10465 | 2161 | 0.206498 | new fit |
| 2014 | W2_recent12m | 12 | 2013-01-01 | 2013-05-10 | 2013-11-29 | 2013-12-27 | 14239 | 3344 | 0.234848 | W0_expanding8 |
| 2014 | W3_recent24m | 24 | 2012-01-01 | 2013-05-10 | 2013-11-29 | 2013-12-27 | 14239 | 3344 | 0.234848 | W0_expanding8 |
| 2014 | B1_log_sigma_only | expanding | source start | 2013-05-10 | 2013-11-29 | 2013-12-27 | 14239 | 3344 | 0.234848 | new fit |
| 2015 | W0_expanding8 | expanding | source start | 2013-05-10 | 2014-11-28 | 2014-12-26 | 39247 | 9613 | 0.244936 | new fit |
| 2015 | W1_recent6m | 6 | 2014-07-01 | 2014-07-07 | 2014-11-28 | 2014-12-26 | 10589 | 3191 | 0.301350 | new fit |
| 2015 | W2_recent12m | 12 | 2014-01-01 | 2014-01-03 | 2014-11-28 | 2014-12-26 | 23083 | 5966 | 0.258459 | new fit |
| 2015 | W3_recent24m | 24 | 2013-01-01 | 2013-05-10 | 2014-11-28 | 2014-12-26 | 39247 | 9613 | 0.244936 | W0_expanding8 |
| 2015 | B1_log_sigma_only | expanding | source start | 2013-05-10 | 2014-11-28 | 2014-12-26 | 39247 | 9613 | 0.244936 | new fit |
| 2016 | W0_expanding8 | expanding | source start | 2013-05-10 | 2015-11-27 | 2015-12-24 | 64528 | 18497 | 0.286651 | new fit |
| 2016 | B1_log_sigma_only | expanding | source start | 2013-05-10 | 2015-11-27 | 2015-12-24 | 64528 | 18497 | 0.286651 | new fit |

The requested window can exceed available corpus history. Reused cases do not add independent evidence. All model cases in this experiment fit once at the annual origin; rolling monthly/weekly retraining was not tested. Features may use earlier known price history than the selected training-row lower bound.

## Early-period window gates versus expanding

| Window policy | Mean AP difference | Mean recall difference | Mean Brier difference | Passed all early gates? |
|---|---:|---:|---:|---|
| W1_recent6m | -0.018954 | -0.009083 | +0.000963 | False |
| W2_recent12m | -0.008591 | -0.002760 | -0.000389 | False |
| W3_recent24m | +0.000000 | +0.000000 | +0.000000 | False |

All gates were fixed before fitting. They are practical development rules rather than significance tests. The risk-only probability control was a comparator, not eligible for history-policy selection. The 24-month early histories are identical to expanding because the corpus provides less history: zero observed difference here does not show that 24 months would be inferior with a longer dataset.

## All evaluated metrics

| Year | Strategy / rule | Weekly AP | Pooled AP | Alert precision | Event recall | Weekly ROC-AUC | Brier | Alert-decision accuracy |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 2014 | B1_log_sigma_only | 0.355642 | 0.273072 | 0.398458 | 0.155883 | 0.644233 | 0.193185 | 0.721007 |
| 2014 | W0_expanding8 | 0.354117 | 0.298228 | 0.389388 | 0.152531 | 0.633245 | 0.192041 | 0.719144 |
| 2014 | W1_recent6m | 0.342017 | 0.293191 | 0.375428 | 0.147000 | 0.623047 | 0.196191 | 0.716328 |
| 2014 | W2_recent12m | 0.354117 | 0.298228 | 0.389388 | 0.152531 | 0.633245 | 0.192041 | 0.719144 |
| 2014 | W3_recent24m | 0.354117 | 0.298228 | 0.389388 | 0.152531 | 0.633245 | 0.192041 | 0.719144 |
| 2014 | global_frequency | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.192002 | 0.741541 |
| 2014 | historical_sigma | 0.355642 | 0.273072 | 0.398458 | 0.155883 | 0.644233 | n/a | 0.721007 |
| 2014 | history_frequency | 0.329488 | 0.289083 | 0.349336 | 0.136607 | 0.602527 | 0.218374 | 0.711086 |
| 2014 | never_event | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.258056 | 0.741541 |
| 2014 | recent_loss | 0.307212 | 0.261435 | 0.327335 | 0.128059 | 0.514307 | n/a | 0.706624 |
| 2014 | window_frequency_12m | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.192002 | 0.741541 |
| 2014 | window_frequency_24m | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.192002 | 0.741541 |
| 2014 | window_frequency_6m | 0.258056 | 0.258459 | n/a | 0.000000 | 0.500000 | 0.194121 | 0.741541 |
| 2015 | B1_log_sigma_only | 0.459810 | 0.451529 | 0.519745 | 0.150147 | 0.619638 | 0.233893 | 0.654698 |
| 2015 | W0_expanding8 | 0.454224 | 0.430706 | 0.522090 | 0.150761 | 0.600689 | 0.230279 | 0.655169 |
| 2015 | W1_recent6m | 0.428415 | 0.403396 | 0.477929 | 0.138126 | 0.563888 | 0.228054 | 0.646257 |
| 2015 | W2_recent12m | 0.437041 | 0.416348 | 0.502547 | 0.145240 | 0.579926 | 0.229501 | 0.651228 |
| 2015 | W3_recent24m | 0.454224 | 0.430706 | 0.522090 | 0.150761 | 0.600689 | 0.230279 | 0.655169 |
| 2015 | global_frequency | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.238174 | 0.650713 |
| 2015 | historical_sigma | 0.459810 | 0.451529 | 0.519745 | 0.150147 | 0.619638 | n/a | 0.654698 |
| 2015 | history_frequency | 0.456229 | 0.439940 | 0.524416 | 0.151497 | 0.601955 | 0.251139 | 0.655641 |
| 2015 | never_event | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.349285 | 0.650713 |
| 2015 | recent_loss | 0.392349 | 0.390878 | 0.443076 | 0.127944 | 0.509580 | n/a | 0.639230 |
| 2015 | window_frequency_12m | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.235534 | 0.650713 |
| 2015 | window_frequency_24m | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.238174 | 0.650713 |
| 2015 | window_frequency_6m | 0.349285 | 0.349287 | n/a | 0.000000 | 0.500000 | 0.229583 | 0.650713 |
| 2016 | B1_log_sigma_only | 0.409380 | 0.349769 | 0.449388 | 0.151174 | 0.625030 | 0.208281 | 0.688956 |
| 2016 | W0_expanding8 | 0.407838 | 0.350865 | 0.447530 | 0.150487 | 0.619171 | 0.211652 | 0.688584 |
| 2016 | global_frequency | 0.300945 | 0.300801 | n/a | 0.000000 | 0.500000 | 0.210581 | 0.699199 |
| 2016 | historical_sigma | 0.409380 | 0.349769 | 0.449388 | 0.151174 | 0.625030 | n/a | 0.688956 |
| 2016 | history_frequency | 0.375170 | 0.331814 | 0.404820 | 0.136070 | 0.599118 | 0.253165 | 0.679952 |
| 2016 | never_event | 0.300945 | 0.300801 | n/a | 0.000000 | 0.500000 | 0.300945 | 0.699199 |
| 2016 | recent_loss | 0.333714 | 0.363536 | 0.355801 | 0.119594 | 0.506521 | n/a | 0.670040 |

All 2016 comparisons use the identical 24,212 realised rows, 7,283 loss events and 49 evaluable weeks. Alerts are selected before future-outcome availability filtering from 26,220 forecasts over 53 cutoff weeks. Constant-frequency/no-event controls issue no differentiating alerts; window-frequency controls use training labels only.

## Conditional paired later-year differences

| Selected minus | Weekly AP difference | Conditional 95% AP interval | Mean weekly Brier difference | Conditional 95% Brier interval |
|---|---:|---|---:|---|
| B1_log_sigma_only | -0.001542 | [-0.012185, +0.009394] | +0.003371 | [-0.001474, +0.011259] |
| global_frequency | +0.106893 | [+0.073682, +0.141732] | +0.001071 | [-0.008209, +0.013992] |
| historical_sigma | -0.001542 | [-0.012185, +0.009394] | n/a | n/a |
| history_frequency | +0.032669 | [+0.016401, +0.052352] | -0.041513 | [-0.071684, -0.021998] |
| recent_loss | +0.074124 | [+0.044650, +0.107627] | n/a | n/a |

Intervals use circular eight-week blocks / 2,000 resamples. Positive AP is better; negative Brier is better. Conditional intervals on already-exposed years do not correct for the full search history or establish independent generalisation.

## Assessment

| Check | Result |
|---|---|
| selected | W0_expanding8 |
| strongest_comparator | historical_sigma |
| matched_frequency_control | global_frequency |
| beats_comparator_ap | False |
| recall_matches_comparator | False |
| brier_no_worse_than_global | False |
| brier_no_worse_than_matched_frequency | False |
| positive_ap_interval | False |
| passes_all_checks | False |

Selected 2016 weekly AP 0.407838 versus expanding 0.407838 and the strongest risk comparator 0.409380. Brier 0.211652 versus its matched-frequency control 0.210581. Ordinary accuracy alone is not a success criterion; a no-event control achieves about 69.92% accuracy while missing all events.

## Reproduction and evidence

- Original expanding eight-feature refit probability error: 4.39648317751562e-14; alert changes 0.
- Complete final pipelines, all evaluated model references, full weekly metrics and snapshots remain in the recorded S3 run prefix.

[Development aggregates](../evidence/downside-windows/development.json), [window gates](../evidence/downside-windows/window-checks.json), [frozen selection](../evidence/downside-windows/early-selection.json), [fresh reload](../evidence/downside-windows/reload.json), [runtime](../evidence/downside-windows/runtime.json), [verification](../evidence/downside-windows/verification.json), [cleanup](../evidence/downside-windows/cleanup.json), [artifact manifest](../evidence/downside-windows/artifact-manifest.json), and [executed notebook](../notebooks/Downside_Windows_Executed.ipynb).

This completes the authorised annual-origin history-length experiment. No default-model promotion, new 2017 evaluation, profit test or monthly retraining. The raw-data benchmark and workload/resource comparison were run later in the combined pipeline (`docs/combined-pipeline.md`).


## Verified closure

- Source CI passed 82 checks. Window boundaries, maturity purges, identical-history reuse, early gates/selection and aggregate cohort/confusion counts verified.
- Two YARN applications succeeded; 2 final saved pipelines reproduced probabilities and alerts exactly. Executed notebook has three code cells and no errors.
- HDFS healthy at replication 2; 134 exported files / 5632004 logical bytes reconciled to S3.
- Cluster `j-030002837GSMNYOH1QKJ` terminated at 2026-11-03T04:09:45.361000+00:00. All captured instances/volumes removed; checked 2026-11-03T04:10:48.477614+00:00.
