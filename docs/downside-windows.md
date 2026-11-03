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

Status: implemented; execution pending.
