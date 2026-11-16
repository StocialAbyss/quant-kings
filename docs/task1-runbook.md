> Current portable acquisition/setup: [submission-rerun.md](submission-rerun.md). Historical AWS acquisition metadata below is not a prerequisite for the revised runner.

# Task 1 reproduction and recovery

This records the completed 30 October 2026 audit. These instructions do not launch a cluster or Task 2. EMR commands incur charges when executed.

## Saved corpus and evidence

Bucket: `quant-kings-corpus-043472819396-ap-southeast-2-an`, region `ap-southeast-2`.
Cluster `j-028318938WIFHSHRLDUG` auto-terminated on 30 October at 09:22:23 UTC / 17:22:23 Singapore time after 1,800 idle seconds. Its HDFS was ephemeral. Its S3 inputs/evidence persist.

| S3 key/prefix relative to bucket | Contents |
|---|---|
| raw/raw/all_stocks_5yr.csv | Original stock CSV |
| raw/raw/gdelt/archives/ | 731 selected ZIPs and receipts |
| raw/raw/sec/filings/ | Selected and older excluded submissions; use fixed inventory |
| raw/raw/wikinews/ | Two original history dumps and receipts |
| metadata/sec/official-20261030/ | Official inventory, reconciliation and acquisition-status |
| metadata/staging/raw-manifest.jsonl | Exact selected-file staging manifest |
| evidence/task1/hdfs-sha256-audit.json | Full per-file integrity audit |
| evidence/task1/quality/latest-summary.json | Combined summary, with follow-ups resolving earlier warnings |
| evidence/task1/quality/full-20261030-v1/ | Initial summaries and GDELT archive details |
| evidence/task1/quality/full-20261030-v2/ | Final SEC/price checks, exact duplicates and exported Wikinews metadata |
| logs/emr/ | Historical EMR logs |

Keep bulk raw data, full row audits, revision Parquet and model outputs outside Git. Acquisition hashes establish transfer consistency, not independent publisher authentication. The CSV lacks an original acquisition receipt.

## Reference resources and storage

`config/emr-task1-reference.json` records actual launch parameters: EMR 7.10.0; Hadoop, Hive, Tez, Spark, JupyterHub; one primary plus two core m5.xlarge nodes; no task nodes/autoscaling; 30 GiB root per node; one additional 200 GiB gp3 volume per core (3,000 IOPS, 125 MiB/s); HDFS replication 2; Spark two executors, two cores and 6 GiB heap each, dynamic allocation disabled; Hive on Tez. EMR also added primary scratch volumes, disclosed in the audit report.

The saved subnet, roles and bucket are account-specific. Use instance-profile credentials and SSM; no public SSH was required. Direct metadata uploads avoid S3 rename/delete permissions. Retain the 1,800-second idle timeout.

The compressed corpus is 13.08 GB logical, about 26.16 GB with replication 2 before overhead. GDELT expanded member bytes total 54.71 GB logical (about 109.41 GB replicated if materialized later). The raw audit streamed archives rather than storing an expanded copy. Allow separate output/temporary space and memory; these estimates do not demonstrate a 60-minute pipeline.

## Recover HDFS on an available EMR session

Reuse verified S3 originals. Place reviewed copies of `scripts/task1/stage_official_hdfs.py` and `audit_hdfs_sha256.py` on the primary, then:

```bash
python3 stage_official_hdfs.py
spark-submit --master yarn --deploy-mode client audit_hdfs_sha256.py
hdfs dfs -count /user/hadoop/quant-kings/raw
hdfs fsck /user/hadoop/quant-kings/raw
```

These scripts retain the recorded project bucket/root. Staging selects SEC objects from the official acquisition-status record, excludes unrelated files, uses two DistCp maps and reconciles names/sizes. The SHA audit checks all 1,045 selected files. Preserve fresh job IDs, timestamps, fsck results and S3 version IDs: reruns update versioned evidence keys and must not be passed off as historical execution.

Startup, downloading and S3-to-HDFS staging are excluded from the professor's 60-minute processing limit; record staging separately. The assessed processing interval includes MapReduce, Hive, feature preparation, training and final outputs. Development audit timings are not that benchmark.

## Historical audit scripts and phases

`scripts/task1/` preserves exact script bytes captured from the versioned S3 execution assets; `evidence/task1/script-sha256.json` fingerprints them. Job IDs, actual arguments, states and times are in `emr-run-record-20261030.json`. These scripts were versioned in Git after execution; no run-time Git commit is invented.

| Script | Historical use |
|---|---|
| raw_quality_audit.py | prices/gdelt on full-20261030-v1; original SEC check superseded |
| raw_quality_audit.py, wikinews phase | Both full XML parses and HDFS Parquet completed; cancelled before old S3 DistCp export |
| raw_quality_audit_v2.py | sec and prices_detail on full-20261030-v2; final issuer/price checks |
| qa_followup.py | wikinews_resume exports completed metadata directly; gdelt_duplicates resolves all overlapping ID-range components |
| raw_quality_audit_wiki_safe.py | Prepared safer direct-export parser revision, not executed for the historical results; additionally emits page rows |

Historical command examples:

```bash
spark-submit --master yarn --deploy-mode client raw_quality_audit.py --phase gdelt --run-id full-20261030-v1
spark-submit --master yarn --deploy-mode client raw_quality_audit_v2.py --phase sec --run-id full-20261030-v2
spark-submit --master yarn --deploy-mode client qa_followup.py --phase gdelt_duplicates
```

These are execution-history examples, not an unattended fresh-run recipe. HDFS audit outputs use `errorifexists`; choose fresh IDs for new audits. Do not run the original/v2 Wikinews branches under the current evidence-write permissions: they end with the old DistCp export. A new full parse should use the reviewed safer direct-export revision and be labelled a new run.

`qa_followup.py` retains fixed historical source/destination IDs. It reads full-20261030-v1 archive details and Wikinews metadata, then writes full-20261030-v2 evidence. Review/change those IDs when applying it to a new run; it is a recovery helper, not a generic driver.

## SEC acquisition and local checks

`data/SEC_Filing_Inventory.csv` is authoritative. Its projection `data/sec-filings.csv` works with the original local corpus helper. The helper captured for the original acquisition is `acquire_official_sec.py` (kept byte-identical; its hash is pinned in `evidence/task1/script-sha256.json`). For a rerun use `acquire_official_sec_portable.py --bucket BUCKET --region REGION --contact YOUR_CONTACT_EMAIL`. The portable helper derives accession, CIK, form, filed date, URL, S3 key, size and hash from the included `data/SEC_Filing_Inventory.csv` and `evidence/task1/raw-manifest.jsonl`; it does not require an S3 reconciliation JSON. It verifies existing files, downloads missing originals, checks headers/completeness, conditionally creates missing objects and records hashes/status. It does not choose a new collection. Do not rerun the old seeded selector.

Run `python scripts/verify_task1_checkpoint.py` offline to reconcile the committed inventory, hashes and selected-file metadata. `python scripts/corpus.py plan` should plan 1 price, 731 GDELT, 311 SEC and 2 Wikinews files. Local `corpus.py inventory` inspects local files only, not the completed remote corpus. GitHub CI runs synthetic checks with PySpark; local/CI checks are not new EMR results. Do not install another Spark over EMR's bundled distribution.

## Remaining assessed work

The prediction cutoff, price field, session gaps and external-feature availability were resolved in `docs/task2-pipeline.md`. Hadoop Streaming, Hive, Spark ML, the exported notebook and saved-model reproduction were completed later (`docs/combined-pipeline.md`).

Compare reference and justified alternative resources using identical inputs/output checks, the median of three runs and measured resource use/trade-offs. If 60 minutes is infeasible, identify bottlenecks and propose an enhanced plan. Preserve evidence before terminating paid resources.

AI assisted code and documentation preparation; distinguish that assistance from actual team contributions and measured execution.

