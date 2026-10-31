# Task 2: reproducible preparation on the daryl branch

Implementation started 31 October 2026 at the user's request. Main is unchanged. The completed Task 1 corpus is reused; no external analytical datasets are added. This document records implementation choices, not model results or team-wide approval of a final submission.

## Forecast specification

- The observed panel calendar comes from valid in-scope raw dates, including dates on which individual numeric bars are rejected. It is not an independently verified exchange calendar.
- Each nominal Friday starts a Friday-through-Thursday bucket. Its first observed panel session is the weekly anchor. A Friday holiday can shift the anchor to Monday; the next anchor determines the outcome endpoint. This is a weekly horizon with a recorded variable session count, not invariably five sessions.
- Prediction cutoff is 00:00 UTC on the anchor date, before US market opening. Stock features use the preceding observed panel session's completed bar. This cutoff is conservative and does not use the anchor's open as a predictor.
- Candidate universe is the supplied stock identifiers. Eligibility requires a complete 60-session history known at cutoff and a defined positive relative-volume feature. Its cross-sectional feature means are calculated before looking at future labels.
- Target: log(next-anchor open / current-anchor open) minus the equally weighted mean among eligible stocks with observed valid outcomes. This is an observed-cohort centering benchmark, not an investable index. Require at least 95% outcome coverage and 100 stocks per week. Preserve/count missing outcomes; do not silently treat the observed subset as the full intended universe.
- All training outcomes must finish in 2013-2015; validation outcomes within 2016; test outcomes within 2017. Cross-year outcomes inside the training period are permitted. Targets crossing a split boundary are excluded. The 2018 raw tail is outside declared scope.

The authoritative machine-readable settings are in `config/project.json`. No learned imputation/scaling is fitted in Task 2. Task 3 must fit these on training data only, freeze model choices on validation and use the declared feature whitelist. Identifiers, dates, targets, future price fields and label diagnostics are never model inputs.

## Source processing and engine roles

| Stage | Engine and output |
|---|---|
| Restore selected originals | HDFS/DistCp from the Task 1 1,045-file manifest; recorded separately from processing |
| Parse daily GDELT ZIPs | Actual Hadoop Streaming archive-control-file input; Python mapper reads each original ZIP and produces valid category partials, full rejected bytes and archive audit counts |
| Roll up categories | Streaming reducer sums category partials to daily counts/tone/conflict summaries |
| Register and transform events | Actual Hive on Tez: external raw JSON-line table, ORC daily/rejected/audit tables, rolling event features |
| Prepare financial data | PySpark distributed price rejection/cleaning, session guards, historical features, weekly labels, basket and chronological splits |
| Integrate context | Spark reads the actual Hive catalogue tables, creates shared context and stock-specific interaction columns, and writes matched Study B data |
| Preserve results | Direct S3 uploads of HDFS outputs, stage logs, commands, IDs, summaries and resource reports; no S3 rename/delete grant |

Only compact summaries are collected on the driver. Full price-table processing stays in Spark. SEC/Wikinews originals are restaged for corpus continuity but are not forced into predictive features without supported links/timing.

## GDELT timing and feature definitions

Use DATEADDED/archive day, not old SQLDATE events, for historical availability. The declared conservative proxy makes an archive available at 00:00 UTC two calendar days after DATEADDED. This is an assumption with an extra day of buffer; actual historical per-file publication timestamps are unavailable. It is not proof of every archive's real release time. A later verified timestamp would require a reviewed timing-rule change.

For each availability day Hive requires 35 consecutive archive days: recent 7 and preceding 28. Features are:

- `tone_7`: accepted-event-weighted mean tone in the recent seven days.
- `event_intensity`: log(recent seven-day average accepted events / preceding 28-day average).
- `conflict_share_7`: accepted-event share with QuadClass 3 or 4 during the recent seven days.

No event-specific company matching is assumed. Categories remain a documented broad market context. Rejections mean a complete archive may contain some invalid rows; retain audit counts. Missing/corrupt archive coverage is not zero activity. Current full inputs have 731 archives and 689 flagged records per Task 1, which the pipeline reconciles again.

Interactions are fixed before modelling: `relative_move_5 * tone_7`, `relative_move_60_skip_5 * event_intensity`, and `log_relative_volume_20 * tone_7`. Additive context alone cannot directly reorder a fixed linear score within a week. Study B supports matching price-only and context-plus-interaction column sets on the same rows and labels.

## Prices, gaps and rejections

Typed price checks reproduce Task 1: 619,040 raw rows, 605,910 in scope, 23 flagged in scope, 605,887 accepted; 13,130 outside scope. Reject invalid/nonfinite/nonpositive OHLC, inconsistent ranges, invalid keys, nonintegral/negative volume and all duplicate keys. Zero volume is not silently deleted; a log-relative-volume feature is unavailable if its denominator/current volume is nonpositive.

Historical log moves use 5/20/60 sessions. The skip-recent feature is log(close five sessions ago / close 60 sessions ago). Volume compares current completed-bar volume with the preceding 20 sessions; daily range is (high-low)/close. Lag-60 session IDs must differ by exactly 60, preventing row offsets from bridging missing/rejected sessions. Features are centered among history-eligible stocks before outcome availability is inspected.

Overnight absolute moves above 40% are audit flags, not automatic deletions or split corrections. Future target diagnostics must never become features. No external corporate-action/dividend adjustments are added. The snapshot's selection bias and uncertain full adjustment conventions remain limitations.

## Running

Place the five reviewed assets together on the EMR primary: `run_pipeline.py`, `gdelt_stream.py`, `prepare_features.py`, `project.json`, `02_task2_events.sql`. Use EMR 7.10.0 with the professor's reference nodes/storage, HDFS replication 2, Spark two executors/two cores/6 GiB and Hive Tez. Keep the idle timeout. Do not install another Spark distribution.

```bash
python3 run_pipeline.py --run-id stage-20261031 --stage-only
python3 run_pipeline.py --run-id dev-20261031 --archive-limit 42
python3 run_pipeline.py --run-id full-20261031 --archive-limit 731
```

Run IDs must be fresh. The development profile uses genuinely fewer GDELT originals; it retains full price preparation. Forty-two daily archives provide enough rolling history for a small actual interaction join. A successful development run is not the assessed full workload. Current execution evidence, when produced, lives at `evidence/task2/RUN_ID/` and outputs at `outputs/task2/RUN_ID/` in the existing project bucket. Every stage command and actual job/query/application ID is retained.

Raw/cleaned/rejected/prepared paths stay distinct. `audit/weekly_candidates` reconciles warm-up/gap, missing-target, split-boundary, basket-coverage and accepted statuses. `prepared/study_a` and `prepared/study_b` are partitioned by split and preserve stock/anchor keys. The Study B table contains both baseline and augmented feature columns so model comparisons use identical keys by construction.

## Checks and timing limits

Synthetic tests cover ZIP rejection byte preservation, reducer rollups, session gaps, holiday anchors, split mapping, explicit interactions and future-missing-outcome independence of past feature centering. Runtime checks reconcile full source counts, distinct keys, feature/target timing, basket centering, Hive accessibility and event coverage.

Stage commands use `/usr/bin/time -v`; driver/subprocess maximum RSS must not be mislabeled as distributed worker peak memory. Retain YARN application resource reports and declared allocations. Staging/startup/downloads are separate from processing. Processing time covers Streaming, Hive and features here; model training/final outputs must be included when the later assessed end-to-end benchmark is run. One development/full preparation run is not the required median-of-three assessment or proof that all Tasks 2-4 meet 60 minutes.

Final notebook export, learned preprocessing, models, research weights and fresh-session saved-model reproduction belong to the subsequent Task 3/submission work.

## Executed run and additional evidence

The [31 October 2026 execution report](task2-execution-20261031.md) records the successful development/full runs, retained output paths, exact split sizes, seven review flags and shutdown. Core source was pinned to bf8b08eb02b8003537d25611902b33b305060f89; S3 asset versions are in evidence/task2/source-assets-20261031.json.

`collect_runtime.py` supplements subprocess logs with EMR step logs, actual Hive query IDs, YARN CLI state and fsck. Client logging put some Hadoop IDs in step syslog rather than the original captured stdout; an empty original status ID array must not be interpreted as missing distributed execution. Optional localhost REST probes failed; step logs and CLI supplied the evidence, including all 12 application reports in S3.

`sample_memory.py` samples host memory every five seconds, including services and monitoring; sampled peaks are lower bounds and Java RSS sums can double-count shared pages. `verify_outputs.py` launches a fresh Spark application to compare S3 and HDFS table schemas, row counts and full-row xxhash64 sums. These fingerprints are diagnostics, not cryptographic proof of identical Parquet bytes. Its completed_utc field is set at check start; use the EMR step end time for completion.

For Task 3, read the persisted Parquet directories under outputs/task2/full-20261031-v1/prepared/study_a and study_b from S3. Keep only config/project.json feature whitelists as predictors; stock/date IDs, labels, future-price fields, basket diagnostics and extreme-history flags are audit columns. The notebook in notebooks/ is an unexecuted rerun template; preserve the genuinely executed combined notebook export for the final submission.
