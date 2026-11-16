# Portable-source EMR execution, 16 November 2026

Dated record of the fresh reference run of the current source, following [submission-rerun.md](submission-rerun.md). All evidence paths are under `evidence/project/submission-full-20261116-1/`.

| Item | Value |
| --- | --- |
| Run ID | `submission-full-20261116-1`, profile `full` (731 GDELT archives) |
| Source commit | `ca25abae2a8da99b142dde82e43432a82d00266b` (branch `daryl`); code bundle built with `git archive`, SHA-256 `cc196744acd364894da0c19839b88f870b821da431a0701a2276be4909b38ce7`, verified on the primary node |
| Cluster | `j-07044282SFEV8X09FLXH`, `QuantKings-Submission`, ap-southeast-2, launch request rendered by `scripts/pipeline/render_emr_config.py` |
| Configuration | EMR 7.10.0; one primary and two core `m5.xlarge`; no task nodes or autoscaling; 200 GiB gp3 per core; HDFS replication 2; Spark 2 executors x 2 cores x 6 GiB; 4 Streaming maps |
| Cluster created / ready | 2026-11-16 03:54:19 UTC / 04:03:13 UTC (about 8.9 minutes start-up, excluded) |
| Preflight | `python3 scripts/build_submission.py --check --technical-only` passed on the primary node |
| Run started / processing started / completed | 04:08:22 / 04:15:00 / 04:50:59 UTC |
| Staging and verification (excluded) | 349 s recorded for the six staging stages: 1,045 files, 13,080,675,994 bytes, 0 failed files, 1,044 receipt hashes checked (`integrity-summary.json`) |
| Processing | 2,157 s end to end (36.0 minutes); 2,146 s summed over processing stages (`run.json`, `timing`) |
| Cluster terminated | 16 November 2026, after the evidence and outputs were confirmed in S3 |

## Processing stages (seconds)

| Stage | Seconds |
| --- | ---: |
| streaming (GDELT parse) | 1,303 |
| hive_events | 32 |
| spark_features | 91 |
| downside_train | 125 |
| downside_reload | 41 |
| downside_significance | 39 |
| task3b_prepare | 97 |
| task3b_train | 91 |
| task3b_evaluate | 204 |
| hive_task3b | 48 |
| task4_analytics | 39 |
| task4_report | 7 |
| export | 28 |

Unlike the historical timing series, this source counts the significance stage as processing. This is one run, not a repeated benchmark; the 12-run series and its medians remain the timing evidence for their own source versions.

## Checks

| Check | Expected | Actual | Evidence |
| --- | --- | --- | --- |
| Executed notebook | all code cells run, no errors | 20 of 20, 0 errors | `QuantKings_Combined_Pipeline_submission-full-20261116-1.ipynb` |
| Task 2 counts | 605,887 prices and 144,206,491 events accepted; leakage checks true | as expected; Hive tables read by Spark | `preparation-summary.json` |
| Downside rebuild | cohort counts match the committed record; training 64,528 rows / 18,497 events | 92,803 earlier and 118,838 total rows match; 64,528 / 18,497 | `downside-train.json` |
| Refit equals submitted model | differences at most 1e-10 | coefficient and intercept difference 0.0; 0 of 26,220 alerts differ (2016) | `downside-train.json` |
| Recorded metrics | equal to the committed assessment | 14 of 14 compared entries equal | `downside-train.json` |
| Fresh-session reload | no fitting; error at most 1e-10 | `fit_called: false`; 0.0 error, 0 missing rows, 0 changed alerts for 2016 (26,220 rows) and 2017 (26,035 rows) | `downside-reload.json` |
| Task 3B | same selection and validation order as `combined-full-01` | reproduced, no differences | `task3b/`, `reproduction.json` |
| Task 4 | Hive counts equal Spark evaluation | equal | `task4/task4-analytics.json` |
| Overall | `passed: true` | `passed: true` | `reproduction.json` |

Scope: this portable run records `historical_row_comparison_performed: false`. It checks rebuilt cohort counts, leakage, submitted-model equivalence, recorded metrics and analytics reconciliation; per-row equality with the historical prepared table remains evidence from the dated original runs.

Resources observed: both core nodes peaked at 12,288 MB of YARN memory; each core volume peaked below 18.7 GiB used of 194.4 GiB, with at least 174.9 GiB free (`run.json`, `resources_observed`).

Local checks at `ca25aba` before the run: 201 of 201 unit tests, 109 of 109 report numbers and the technical package check passed; the GitHub Actions workflow passed on `daryl`.

This run was launched, monitored and collected with AI assistance (Claude) through the team's AWS session; the team remains responsible for verifying the record against the evidence files.

## Later evidence indexing and collection correction

Labelled redacted copies of the 19 stage logs are bundled under `logs/`; private originals remain unchanged. `logs-original-sha256.json` records original byte counts and hashes. Internal hosts/IPs, absolute paths, URIs, account numbers and application/job identifiers are removed from these copies. `hive-query-index.json` is a dated supplemental extraction of 22 explicit `Query ID = ...` values, with original and redacted hashes plus the original run-record hash. It records `execution_performed: false`.

The original run's query-ID regex expected `hive_...` while these logs use `hadoop_...`; therefore the preserved `run.json` has an empty `hive_query_ids` list. The parser is corrected for future runs. The evidence collector also now always includes its selected run and derives its default from the submission manifest. These later changes do not imply a new EMR run or alter the recorded source commit, notebook, model, metrics or timings.
