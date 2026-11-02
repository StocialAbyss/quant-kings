# Sequential feature experiments

Each experiment adds exactly one scalar predictor to a declared frozen reference feature set. Refit both reference and augmented models on the same rows, chronological folds, partition order, seeds and hyperparameters. Do not silently retain an unsuccessful feature or stack additions. Record feature registration, implementation commit, run start/end, feature availability, model metrics, matched differences and decision. Failed experiments remain in this log.

## F001 â€” positive-day fraction over 20 sessions

- Registered: 2026-11-02T07:41:21Z (15:41:21 Singapore).
- Feature: `positive_day_fraction_20`.
- Definition: number of strictly positive close-to-close changes among the latest 20 consecutive completed panel sessions, divided by 20. Flat changes are non-positive. Requires 21 closes; missing sessions invalidate the window. This measures raw stock-price consistency, not relative outperformance consistency.
- Availability: calculate through `history_date`, strictly earlier than `anchor_date`. No future prices, labels or external data enter the feature.
- Hypothesis: two stocks with similar cumulative movement can have different paths; repeated small positive changes may carry different continuation information from an isolated jump. This is a hypothesis, not an expected accuracy guarantee.
- Reference: the previously tested 20 enhanced price features; augmented set has exactly 21. No added feature rank or interaction in this experiment.
- Models: logistic regression (ridge .01, 100 iterations); boosted trees (depth 2, 30 iterations, step .1, minimum node 50, subsampling .8); seed 1234. Hyperparameters unchanged from the preceding run.
- Folds: train through 2013/evaluate 2014; train through 2014/evaluate 2015; train through 2015/evaluate 2016. Training labels must end inside the training year. Twelve fits in total, including six matched reference refits.
- Metrics: continuation/reversal accuracy and balanced accuracy; weekly AUC, Brier score, mean within-week Spearman and top-decile precision. Learners predict relative outperformance directly, then probabilities map to continuation according to the past five-session relative direction. Use identical realised cohorts for every comparison.
- Uncertainty: paired circular four-week block intervals, 2,000 resamples, seed 1234. Conditional development evidence only; repeated experimentation adds selection uncertainty. 2017 is already consumed and is not evaluated again.
- Comparison rule: report all folds and both model families. A positive 2016 accuracy difference alone is insufficient to promote a feature; consider ranking, calibration, earlier-fold consistency and intervals. No automatic promotion after one experiment.
- Runtime: reuse immutable Task 2 outputs in S3; financial processing in distributed Spark on the issued EMR reference configuration. Save all four 2016 pipelines and check prediction reproduction in a separate Spark application. Terminate compute after evidence collection.
- Status: implementation prepared; execution pending. Results will be appended after the actual run.

## Queue â€” not added or tested

Path efficiency, overnight movement history, intraday movement history, historical range position and volume persistence. These remain separate future experiments. They are not included in F001.
