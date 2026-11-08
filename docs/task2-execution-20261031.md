# Task 2 preparation: executed 31 October 2026

Task 2 preparation completed on **daryl** using the existing Task 1 corpus. A 42-archive development run and the complete 731-archive run both passed Hadoop Streaming, actual Hive on Tez, PySpark preparation and data checks. No model was trained. Main and its README were left unchanged.

## Inputs and configuration

All four sources were restored to HDFS: **1,045 originals / 13,080,675,994 bytes**. Names/sizes matched the versioned Task 1 manifest; distributed SHA-256 verification reported zero failures, matching 1,044 acquisition receipts. The price CSV has no original receipt: its measured SHA-256 matches the previously saved baseline, not a publisher authenticity claim. No raw original was modified.

Cluster `j-06767562DFUMCYD14R9C` in Sydney ran EMR 7.10.0: one primary and two core m5.xlarge nodes, no task nodes/autoscaling, 30 GiB root per node, and one additional 200 GiB gp3 volume per core at 3,000 IOPS / 125 MiB/s. Actual inspection also found EMR's default two 32 GiB gp2 scratch volumes on the primary. HDFS replication was explicitly 2. Spark used two executors, two cores and 6 GiB heap each, with dynamic allocation disabled. Bundled Spark reported 3.5.5-amzn-1. Hive used Tez and its shared metastore; Spark successfully read the actual Hive tables.

The 400 GiB aggregate core data allocation provides roughly 200 GiB before filesystem overhead at replication 2; temporary files and YARN shuffle need headroom. Streaming compressed archive members avoids writing the entire expanded event corpus to HDFS. Raw inputs occupy about 12.18 GiB logically, and full prepared/audit outputs 37.63 MiB; replication doubles their HDFS block storage. These are measured selected-input/output sizes, not a peak disk estimate.

Core executed source is commit `bf8b08eb02b8003537d25611902b33b305060f89`. [Asset versions](../evidence/task2/source-assets-20261031.json), [run/configuration record](../evidence/task2/emr-run-record-20261031.json), and [pipeline definitions](task2-pipeline.md) support reproduction. SEC and Wikinews were restored/hash-checked and remain corpus assets; current feature tables use prices and GDELT only.

## Counts and exclusions

| Processing result | Count |
|---|---:|
| Original price rows | 619,040 |
| Price rows within scope | 605,910 |
| Accepted in-scope price rows | 605,887 |
| Rejected in-scope price rows | 23 |
| Outside-scope price rows | 13,130 |
| GDELT archives / daily summaries | 731 / 731 |
| Original GDELT rows | 144,207,180 |
| Accepted GDELT rows | 144,206,491 |
| Rejected GDELT rows | 689 |
| Hive rolling event-feature days | 697 |

Rejections retain provenance and reasons; Streaming also preserves rejected row bytes as base64 with their SHA-256. Hive reconciled archive totals, accepted daily totals and rejected records.

The 129,280 candidate stock/weeks reconcile to **117,333 accepted**, 10,442 history/warm-up/gap exclusions, 515 unavailable targets and 990 split-boundary exclusions. Study A has 68,851 rows without eligible event context. No missing outcome was filled.

| Study | Split | Rows | Weeks | First anchor | Last anchor | Last outcome |
|---|---|---:|---:|---|---|---|
| A: price/volume | Train | 66,082 | 137 | 2013-05-10 | 2015-12-18 | 2015-12-28 |
| A | Validation | 25,720 | 52 | 2016-01-04 | 2016-12-23 | 2016-12-30 |
| A | Test | 25,531 | 51 | 2017-01-06 | 2017-12-22 | 2017-12-29 |
| B: matched price/context | Train | 9,782 | 20 | 2015-08-07 | 2015-12-18 | 2015-12-28 |
| B | Validation | 25,720 | 52 | 2016-01-04 | 2016-12-23 | 2016-12-30 |
| B | Test | 12,980 | 26 | 2017-01-06 | 2017-06-30 | 2017-07-07 |

Study A totals **117,333 rows**; Study B totals **48,482**. Study B contains both baseline and context/interaction columns on identical keys and labels. Its last outcome extends beyond June because event coverage constrains predictor availability, while the future outcome can fall in July.

## Timing and leakage rules

The cutoff is 00:00 UTC on the first observed panel session in each Friday-through-Thursday bucket. Stock features use only the preceding completed session. Labels compare the current anchor's open with the next anchor's open, then subtract the eligible cohort's equal-weighted mean log ratio. This is a variable-session source-price horizon, not total return or a fixed five-session forecast. Observed panel dates supply the calendar.

Sixty consecutive valid sessions are required. Historical cross-sectional centering occurs before future outcome availability is inspected. Basket labels require 95% observed outcome coverage and at least 100 stocks. Split-boundary outcomes are excluded.

GDELT uses DATEADDED plus two calendar days at 00:00 UTC as a conservative availability assumption; actual historical publication timestamps are not established. Hive requires 35 consecutive archive days for the recent-seven/prior-28-day features. Explicit interactions connect stock-relative movement/volume with tone and event intensity; additive market-wide context alone cannot directly reorder a fixed linear score.

All runtime checks passed: unique study keys, historical features before prediction, outcomes after prediction, event availability, centered basket targets, no null Study B features and all three full-run splits. [Preparation summary](../evidence/task2/preparation-summary-20261031.json) records the checks. Learned preprocessing remains unfitted. Only configured predictor whitelists may enter models; future-price, target, basket, identifier and review columns remain diagnostics.

## Price review flags

Seven overnight open/previous-close moves exceeded 40%. They were retained as review flags, without automatic deletion or external adjustment.

| Stock | Date | Overnight move |
|---|---|---:|
| VRTX | 2013-04-19 | +54.25% |
| VRTX | 2014-06-24 | +47.16% |
| DISCA | 2014-08-07 | -47.90% |
| DISCK | 2014-08-07 | -49.31% |
| BAX | 2015-07-01 | -46.30% |
| NI | 2015-07-02 | -61.25% |
| EBAY | 2015-07-20 | -59.44% |

Official references support corporate-action context for several drops:

- [Discovery's Series C distribution disclosure](https://ir.corporate.discovery.com/stock-information/cost-basis-and-debt-information/series-c-dividend/default.aspx) records the August 6 distribution and August 7 trading. Its opening quotes, 43.25 for DISCA and 41.17 for DISCK, exactly match the corpus.
- [Baxter's board announcement](https://investor.baxter.com/investors/events-and-news/news/press-release-details/2015/Baxters-Board-of-Directors-Approves-Separation-of-Baxalta-and-Declares-Special-Dividend-of-Baxalta-Stock/default.aspx) schedules the Baxalta distribution for July 1. This announcement alone does not verify completion.
- [NiSource's SEC-filed release](https://www.sec.gov/Archives/edgar/data/1111711/000119312515243668/d116426dex991.htm) reports the completed July 1 distribution and July 2 start of regular Columbia Pipeline trading.
- [PayPal's July 20 announcement](https://newsroom.apac.paypal-corp.com/2015-07-20-PayPal-Celebrates-Listing-on-Nasdaq-and-Completes-Separation-from-eBay-Inc) reports completed separation from eBay and its Nasdaq listing.

These are source-interpretation references, not analytical inputs or adjustment factors. The two VRTX jumps remain unassigned here. Apple's earlier split spot check does not establish uniform adjustment across corporate actions. Before training, declare how to interpret flagged source-price outcomes and any sensitivity analysis without selecting it from test performance.

## Actual execution and checks

All four EMR steps completed. The full run's Streaming job was `job_1793434956365_0009`; Hive's Tez application was `application_1793434956365_0010`; feature preparation was `application_1793434956365_0011`. Eight full Hive query IDs and all stage/development identifiers are saved in [execution evidence](../evidence/task2/execution-evidence-20261031.json).

Hadoop logged some job IDs in EMR step syslog rather than captured subprocess stdout. The supplementary collector and YARN CLI establish actual distributed execution. Optional localhost REST probes refused connection; fallback step logs and CLI succeeded, with all 12 application reports retained in S3. Both raw and prepared HDFS fsck checks were healthy, with replication 2 and no missing/corrupt blocks.

Fresh Spark application `application_1793434956365_0012` reloaded HDFS and S3 Study A/B tables. Column lists, row counts and full-row xxhash64 sums matched for both tables. These are noncryptographic diagnostics, not claims of byte-identical Parquet files. The helper's completed_utc field is set at check start; the verification step ran 09:09:32.989–09:10:11.042 UTC. See [roundtrip evidence](../evidence/task2/roundtrip-check-20261031.json).

GitHub Actions passed **23 tests** on instrumentation/source commit 77a8097, including session gaps, holiday anchors, explicit interactions, rejected-byte preservation and independence of historical feature centering from future missing prices.

## Runtime, resources and remaining assessment

| Run/stage | Seconds | Minutes |
|---|---:|---:|
| Restore copies/inventory, excluding integrity command | 238.09 | 3.97 |
| Distributed SHA command | 120.84 | 2.01 |
| Development processing, 42 archives | 194.41 | 3.24 |
| Full Hadoop Streaming | 1,356.39 | 22.61 |
| Full Hive Tez | 27.73 | 0.46 |
| Full Spark feature command | 88.41 | 1.47 |
| Full processing as measured by runner | 1,472.89 | 24.55 |
| Full runner including persistence/orchestration | 1,792.55 | 29.88 |

The full runner ran 08:39:33.356–09:09:25.909 UTC. Startup and staging are separate. Wall/processing differences include persistence, resource collection and orchestration, not just export. Streaming dominates processing; sequential per-file checkpoint copies also add overhead. Bounded export parallelism and a justified map-concurrency alternative are candidates for later comparison, not measured improvements.

Five-second samples recorded full-run host used-memory peaks of **8.39 GiB primary**, **5.90 GiB core** and **5.33 GiB core**. Each node had 357 full-run samples. These include operating system/services and monitoring, are lower bounds between samples, and are not executor heap peaks. Java RSS sums can double-count shared pages. [Memory evidence](../evidence/task2/memory-summary-20261031.json) explains the method.

These are single preparation runs. The required comparison on identical inputs, median of three runs, and assessed raw-to-model/final-output runtime remain future work. This does not establish the complete project fits 60 minutes.

## Saved outputs and shutdown

Project bucket: `quant-kings-corpus-043472819396-ap-southeast-2-an`.

- Original inputs: `raw/raw/`, selected by the recorded Task 1 manifest.
- Full outputs: `outputs/task2/full-20261031-v1/`.
- Model-ready inputs: `prepared/study_a/` and `prepared/study_b/` beneath that full-output prefix, partitioned by split.
- Full run logs/status: `evidence/task2/full-20261031-v1/`.
- Job/query/fsck/application evidence: `evidence/task2/runtime-20261031-v1/`.
- Per-node raw samples: `evidence/task2/resource-sampling-20261031/`.
- Launch/steps/shutdown records: `metadata/task2/`.

All **136 output objects / 39,458,730 bytes** matched HDFS names/sizes before shutdown. Termination was requested at 09:16:52 UTC and the cluster reached **TERMINATED at 09:18:06 UTC**. HDFS was ephemeral; S3 outputs and evidence remain available for a fresh Task 3 session.

Next: freeze the modelling/evaluation plan, fit preprocessing on training only, compare baselines/linear models/small forests, generate declared research weights, and preserve models plus a genuinely executed notebook export. The committed Task 2 notebook is an honest unexecuted rerun template.
