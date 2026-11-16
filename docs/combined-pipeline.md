# Combined pipeline: one fresh EMR session, raw corpus to final outputs

**Current portable setup and packaging:** use [submission-rerun.md](submission-rerun.md). Historical measurements below retain their recorded source versions. The revised runner needs its own dated EMR validation.

Created 8 November 2026. This is the project's single entry point for the assessed run and for Appendix A. It reuses the existing, tested stage code and does not reimplement it.

| Piece | Role |
| --- | --- |
| `notebooks/QuantKings_Combined_Pipeline.ipynb` | The submitted notebook. One cell per stage, with markdown explaining each. |
| `scripts/pipeline/project_stages.py` | Stage functions: timing (`/usr/bin/time -v`), logs, and S3 evidence after every stage. A sampler records, every 10 seconds, YARN memory per node and primary-host memory. It also records per-datanode DFS used, non-DFS used and remaining space from NameNode JMX, plus primary `/mnt` usage. Disk sampling was added after the timing series. |
| `scripts/pipeline/run_downside_pipeline.py` | Downside rebuild, retrain, verify and score, plus a fresh-session reload. |
| `scripts/pipeline/execute_project.py` | Runs the notebook headless on the primary node and keeps the executed copy, even on failure. |
| `scripts/pipeline/bootstrap.sh` | Bootstrap action for every node: SSM agent, boto3 and numpy 1.26.4 in the system Python; the notebook tools and matplotlib in an isolated environment, `/opt/qk-nb`. Installing them system-wide replaces Amazon Linux's python-dateutil and breaks the AWS CLI. |
| `sql/05_task4_downside.sql`, `scripts/task4/downside_report.py` | Task 4: three business questions over the run's downside outputs in Hive on Tez, then reconciliation, findings and charts. See docs/task4-downside.md. |
| `scripts/pipeline/timed_runs.sh` | The assessed timing series: 3 repeats × dev/full × reference/alternative. |
| `tests/test_combined_pipeline.py`, `tests/test_task4_downside.py` | Check the notebook's stage order, injected parameters, commands, timing split, reproduction comparisons, and the Task 4 SQL and report. |

## Stage order

| # | Stage | Engine | Counted in processing time? |
| --- | --- | --- | --- |
| 1 | Restore 1,045 selected originals, then distributed SHA-256 check (`stage_raw`) | DistCp, Spark | No (staging, per Q&A) |
| 2 | GDELT parse/aggregate (`streaming`) | Hadoop Streaming | Yes |
| 3 | Event tables, rolling features, audits (`hive_events`) | Hive on Tez | Yes |
| 4 | Price cleaning, cutoff audit, weekly candidates, splits (`spark_features`) | PySpark | Yes |
| 5 | Downside: rebuild 2013-2017, refit risk-only on ≤2015, verify against frozen, score 2016/2017 (`downside_train`) | PySpark / Spark ML | Yes |
| 6 | Downside: fresh-session reload of the saved PipelineModel (`downside_reload`) | Spark ML | Yes |
| 6a | Downside: permutation tests on the saved 2016/2017 scores, no fitting (`downside_significance`, from 11 Nov) | PySpark read, NumPy | Yes in current source; excluded in the historical timing series |
| 7-9 | Task 3B: prepare, train (freeze on 2016), evaluate (2017 once per run; 1,000 permutations) | PySpark / Spark ML | Yes |
| 10 | Task 3B registration and analytics (`hive_task3b`) | Hive on Tez | Yes |
| 11 | Task 4: watchlist reliability against the Task 3 baseline, unusual volume and news conditions (`task4_analytics`) | Hive on Tez | Yes |
| 12 | Task 4: reconcile model and baseline with the Spark evaluation, findings, six charts including calibration (`task4_report`; five before 11 Nov) | Python (matplotlib) | Yes |
| 13 | Reproduction checks against the recorded runs | Python | No (seconds) |
| 14 | Copy every HDFS output to S3 (`export`) | s3-dist-cp | Yes |

**Historical reproduction mode (original dated runs).** The downside model and Task 3B are refitted from this run's own Task 2 output with the frozen specifications, then compared with the recorded runs:
- the frozen downside table and model;
- the single 2017 downside test (`evidence/downside-test/downside-test-20261108/test.json`);
- Task 3B run `combined-full-01`, the first deterministic Task 3B run (before 9 November the reference was `t3b-dev-20261108`);
- Task 4: Hive's overall counts against the Spark evaluation from step 5 of the same run.

Nothing is selected or tuned. Any difference is reported in `reproduction.json`; nothing is silently replaced.

## Historical execution commands (use submission-rerun.md for current source)

1. **Launch the cluster.** Use the reference configuration (`config/emr-task1-reference.json`), with `scripts/pipeline/bootstrap.sh` uploaded to S3 as the bootstrap action and an idle timeout of at least 1 hour. Do not include any steps.
2. **Connect** to the primary node through Session Manager, then `sudo su - hadoop`.
3. **Get the code.** Download the code bundle (`git archive` zip) from S3 and unzip it. If you used `git archive`, read the commit from the zip comment: `export COMMIT=$(unzip -z qk-code.zip | tail -1)`.
4. **Register the Python kernel** once: `/opt/qk-nb/bin/python -m ipykernel install --user`.
5. **Run the development profile** (42 GDELT archives) end to end first:
   ```bash
   nohup /opt/qk-nb/bin/python scripts/pipeline/execute_project.py --run-id combined-dev-01 --profile dev --source-commit $COMMIT > combined-dev-01.out 2>&1 &
   tail -f combined-dev-01.out
   ```
6. **Run the full profile** (all 731 archives) with a new run ID, e.g. `--run-id combined-full-01 --profile full`.
7. **Run the assessed timing series** (12 runs, about 5.5 hours): `nohup bash scripts/pipeline/timed_runs.sh $COMMIT > timed-runs.out 2>&1 &`. Run IDs are `t4-<profile>-<ref|alt>-<1..3>`. Run IDs must be new: `02_task2_events.sql` creates its tables without `IF NOT EXISTS`.

**Alternative configuration.** Pass resource overrides, for example `--resources '{"streaming_map_limit": 8}'`. The allowed keys are `num_executors`, `executor_cores`, `executor_memory`, `shuffle_partitions` and `streaming_map_limit`. Streaming dominated earlier Task 2 runs (22.6 of 24.5 processing minutes), so its map concurrency is the natural first alternative.

## Outputs and evidence

| Location | Contents |
| --- | --- |
| `s3://<bucket>/evidence/project/<run-id>/` | `run.json` (stages, seconds, exit codes, peak RSS, YARN/MapReduce/Hive IDs, timing summary), `logs/` (one log per stage), `resources.json` (10-second samples of YARN and primary memory and, from the final runs, per-datanode disk), the preparation summary, downside train/reload, Task 3B prepare/selection/evaluation, `task4/` (Hive summary and cut points as CSV, `task4-analytics.json`, five charts as PNG and SVG, six from 11 Nov), `downside-significance.json` (from 11 Nov), `reproduction.json`, and the executed notebook |
| `s3://<bucket>/outputs/project/<run-id>/` | Every HDFS output: Task 2 tables, downside model, scores and watchlists, the Task 3B peers, models and scores, and the Task 4 CSV exports |

**Measured runtimes** (12-run series, medians): full profile 2,086 s of processing (Streaming 1,272 s), dev 890 s (Streaming 104 s); the other stages total about 13 minutes in every run. Staging takes about 6 minutes on a fresh cluster and is excluded.

## Results (9 November 2026, reference cluster, one fresh session per run)

| Run | Profile | Commit | Streaming | Hive | Spark features | Downside | Task 3B | Hive 3B | Export | **Processing** |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `combined-dev-01` (shakedown) | dev, 42 archives | before determinism fix | 93 s | 28 s | 86 s | 167 s | 387 s | 50 s | 29 s | **840 s (14.0 min)** |
| `combined-full-01` | full, 731 archives | `a0cb9e4` | 1,325 s | 27 s | 88 s | 170 s | 392 s | 48 s | 29 s | **2,079 s (34.7 min)** |

Staging on the fresh cluster took 321 s (copies plus distributed SHA-256 check) and is excluded. For `combined-full-01`, sampled peaks were 12,288 MB and 9,216 MB of YARN container memory on the two core nodes; the first is the full 12,288 MB YARN capacity of an m5.xlarge core. Primary-host peak was 9.6 GiB. Streaming is 64% of full-profile processing.

**Reproduction from raw (`combined-full-01`).**
- Task 2 Study A counts equal the 31 October full run exactly, and all checks passed.
- Downside: the rebuilt 2013-2016 table is identical to the frozen table (92,803 rows; 0 key, feature or matured-label differences). The refit equals the frozen model (maximum coefficient difference 5.6e-17; maximum 2016 probability difference 2.2e-16; 0 alert differences). All 14 2016/2017 metric sets equal the recorded single 2017 test, and the fresh reload reproduced 2016 and 2017 exactly.
- Task 3B: the same selection (`basket_reversal20`), with identical rule, ridge and logistic results. Only the two GBTs differed from `t3b-dev-20261108`.

**Determinism fix.** `peer_train.py` used a round-robin `repartition(8)`, so Spark's sampled GBT split candidates depended on row order and GBT results changed between runs. From commit `a0cb9e4`, training data is hash-partitioned by stock and sorted. `combined-full-01` is the first deterministic Task 3B run, and **its GBT figures replace those of 8 November**:

| Candidate | 2016 IC | 2017 IC | 2017 p |
| --- | ---: | ---: | ---: |
| gbt_d2 | 0.0104 | 0.0226 | 0.001 |
| gbt_d3 (best learned) | 0.0133 | 0.0150 | 0.008 |

The selected rule and the conclusions are unchanged: rules led on 2016; the selected 20-session reversal was at chance in 2017 (IC 0.0032, p = 0.30); learned models beat chance in 2017 but were not selected.

**Later runs** are checked against this deterministic reference. Since 9 November, `evidence/project/combined-full-01/task3b` is the default `--task3b-reference`.

## Assessed timing series (9-10 November 2026, commit `3d3ce88`, one reference cluster)

Twelve runs from `scripts/pipeline/timed_runs.sh`: 3 repeats × dev/full × reference/alternative. Reference and alternative runs alternate within each repeat. The only difference in the alternative is Hadoop Streaming map concurrency, 8 instead of 4. Each stage is timed with `/usr/bin/time -v`, and processing time excludes staging. `scripts/pipeline/timing_summary.py` builds the tables, stored at `s3://<bucket>/evidence/project/timing-summary-t4/`.

| Profile / config | Runs | Processing median | Range | Streaming median | Speed-up (ref ÷ alt) |
| --- | ---: | ---: | ---: | ---: | --- |
| dev, reference | 3 | 890 s (14.8 min) | 889-904 s | 104 s | |
| dev, alternative | 3 | 896 s (14.9 min) | 879-900 s | 100 s | processing ×0.99, streaming ×1.04 (no material change) |
| full, reference | 3 | 2,086 s (34.8 min) | 2,056-2,147 s | 1,272 s | |
| full, alternative | 3 | 1,889 s (31.5 min) | 1,849-1,949 s | 1,069 s | processing ×1.10 (−9.4%), streaming ×1.19 (−16%) |

| Stage | Dev | Full |
| --- | ---: | ---: |
| Hive events | 25 s | 25-27 s |
| Spark features | 84-87 s | 87-93 s |
| Downside train + reload | 163-170 s | 167-175 s |
| Task 3B prepare + train + evaluate | 388-398 s | 397-410 s |
| Hive Task 3B | 41-51 s | 41-53 s |
| Task 4 Hive + report | 41-44 s | 40-47 s |
| Export | 28-31 s | 29-32 s |

**What the timings show:**
- **The alternative helps only where there is work for it.** Streaming is the only stage whose cost grows with the GDELT corpus, rising from about 100 s on dev to about 1,270 s on full. Doubling its map concurrency cut full-profile Streaming by 16% and total processing by 9.4%. Every repeat of the alternative was faster than every repeat of the reference: 1,849-1,949 s against 2,056-2,147 s. On dev, 42 archives are too few to fill the extra slots, so there is no material change.
- **The remaining stages are fixed costs.** They don't depend on the GDELT profile, and together they take about 13 min in every run.
- **Memory is the limit.** All 12 runs reached the 12,288 MB YARN capacity of at least one m5.xlarge core node.
- **Reproduction held in every run.** All 12 runs passed every check:
  - all stages exited 0;
  - Task 2 checks passed;
  - the downside model rebuilt identically and matched the recorded 2017 test;
  - Task 3B reproduced `combined-full-01` exactly, GBTs included, confirming the determinism fix;
  - Task 4's Hive counts reconciled with the Spark evaluation.

## Completed historical final runs

`final-full-ref-1` and `final-full-alt-1` completed on 10 November; `final-full-ref-2` completed on 11 November as the Appendix A rerun. See their `evidence/project/<run-id>/run.json` and executed notebook exports. The definitive historical notebook is `final-full-ref-2`; current portable instructions are in `docs/submission-rerun.md`.

They provide:
- the dated fresh-session rerun for Appendix A;
- the exported notebook;
- per-datanode peak disk use and minimum free space;
- the Task 4 baseline comparison.

The 12-run timing series above remains the assessed runtime comparison. Since `3d3ce88`, the code changes touch only the Task 4 stages (about 40 s), the sampler, and `downside_train`, which now also writes the baseline rows (a few seconds). The Streaming, Hive, feature and Task 3B stages are unchanged.

## Scaling series (from 11 November)

Profiles `quarter` (first 183 of the 731 sorted archives) and `half` (first 365) exist only for the scaling series. `scripts/pipeline/scaling_runs.sh <commit>` runs them with the reference resources, 3 repeats each, alternating inside each repeat. `scripts/pipeline/scaling_summary.py --write` combines them with the dev (42) and full (731) reference runs of the t4 series and fits seconds = fixed + per-archive x archives for Streaming, the other processing stages and total processing time. It also reports how far the intermediate medians fall from the straight line through the dev and full medians. Because the scaling runs use a different cluster of the same type, the Appendix A rerun on that cluster (`final-full-ref-2`) is compared with the t4 full median as a cluster check. Output: `evidence/project/scaling-summary/scaling.{json,md}`.


**Results (11 November 2026, cluster `j-067291217T0H3QQPK0FP`, commit `ef72597`).** `final-full-ref-2`, the Appendix A rerun, passed every reproduction check in 2,183 s of processing. All six scaling runs completed. Across the 12 reference runs, processing = 818 s + 1.74 s per archive (R² 0.997) and Streaming = 30 s + 1.72 s per archive; both intermediate medians lie within 2% of the dev-to-full line. The second cluster's full run was 4.6% slower than the t4 full median. Details: `evidence/project/scaling-summary/scaling.md`.

