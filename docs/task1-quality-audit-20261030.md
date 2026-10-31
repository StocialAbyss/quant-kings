# Task 1 — Raw corpus quality audit
**Project:** Stock volatility forecasting (INF2006)  
**Audit date:** 30 October 2026  
**Environment:** AWS EMR 7.10.0, Sydney; Spark 3.5.5-amzn-1  
**Cluster:** j-028318938WIFHSHRLDUG  
**Status:** Full staged inputs audited. Raw sources retained unchanged. This is an evidence memo, not the final coursework report.

## Verified corpus
| Source | Original files staged in HDFS | Record-level result |
|---|---:|---|
| Daily stock prices | 1 CSV | 619,040 raw bars; 505 stock identifiers |
| GDELT 1.0 Events | 731 ZIP archives | 144,207,180 rows; every row has 58 tab-separated fields |
| SEC EDGAR | 311 complete submissions | 303 inventory issuers; 156 10-K and 155 10-Q filings |
| English Wikinews | 2 BZ2 XML history dumps, dated 1 October 2026 | 265,900 pages and 1,954,230 revisions |

The staged corpus contains 1,045 files and 13,080,675,994 bytes. Filesystem and size checks passed. HDFS SHA-256 values matched 1,044 acquisition receipts; the price CSV lacked an original acquisition receipt, so its computed SHA-256 is a baseline rather than an independently matched publisher/acquisition hash. HDFS reported no missing or corrupt blocks.

**Locations:** S3 bucket `quant-kings-corpus-043472819396-ap-southeast-2-an`; HDFS root `/user/hadoop/quant-kings`. The S3 raw source prefix is `raw/raw/`. HDFS contains only the selected 311 SEC submissions; the 298 earlier SEC files excluded from the fixed inventory remain in S3 and are not included in this audit.

## Prices: coverage and quality
The raw CSV spans **8 February 2013–7 February 2018**, extending beyond the project's 2017 endpoint. Its seven columns are `date, open, high, low, close, volume, Name`. Identifiers are stock/date pairs. Quotes and volumes are preserved as supplied; this audit does not establish adjustment conventions, historical investability or a verified exchange calendar.

- 13,130 rows lie outside 8 February 2013–29 December 2017.
- 605,910 rows lie inside that scope.
- 11 rows have missing/invalid numeric values: open is missing on 11 rows; high and low on 8 rows each.
- 12 separate rows violate OHLC ordering. These do not overlap the 11 missing-numeric rows.
- The union of the in-scope quality flags is **23 rows**, leaving **605,887 candidate usable bars**, matching the brief's reference count.
- There are no duplicate stock/date keys, invalid dates, missing stock identifiers, negative volumes or nonpositive observed prices.
- Four raw rows have zero volume. Zero volume was not independently rejected; none remains among the candidate usable bars after the other quality flags.
- 51 stock/date gaps were detected within each stock's observed first/last dates using the panel's own date calendar. These are source gaps, not proof of missing exchange sessions. Examples and the definition are saved in the price summary.

**Task 2 action:** filter to the declared historical scope, preserve the 23 flagged rows and reasons separately, and exclude them under a documented rule. Retain genuine gaps; do not fill prices or targets using future data. These flags are audit results, not an already materialized cleaned modelling dataset.

## GDELT: archive dates, fields and duplicates
All 731 ZIPs were read through their TSV members. Expanded member bytes total **54,706,262,609**. There were no ZIP-read failures and no 58-field shape failures.

- DATEADDED coverage: **1 July 2015–30 June 2017**.
- SQLDATE/event-date coverage: **3 July 2005–30 June 2017**.
- **4,586,308 rows** describe events older than their DATEADDED dates.
- **689 rows** have missing or non-numeric Goldstein values; **112 rows** also have non-numeric event codes. These are overlapping flags, not 801 distinct bad rows. The audit found 144,206,491 rows passing its core-field checks.
- Blank optional fields are substantial: Actor1 country 63,144,310 rows; Actor2 country 79,295,890; Actor1 name 13,163,921; Actor2 name 38,493,824. Optional blanks were counted without rejecting otherwise valid records.
- No within-archive duplicate event IDs were found. Numeric ID ranges overlapped for the 31 August/1 September 2016 and 26/27 September 2016 archive pairs. An exact ID and row-hash grouping over those four archives found **zero duplicate IDs**. All other archive ID ranges were disjoint, completing the global duplicate check.

Key fields: GLOBALEVENTID identifies an event; SQLDATE is its event date; DATEADDED is the database addition date; SOURCEURL is source provenance/citation. Event codes remain strings to preserve leading zeroes. Goldstein and tone are numeric indicators; mentions/sources/articles are counts. The audit checks core shape and numeric/date/range rules, not every CAMEO taxonomy relationship or source article's availability.

**Task 2 action:** preserve and investigate the 689 flagged rows. Missing actor fields limit reliable entity linkage. Use supported publication/availability semantics when making features: an old SQLDATE does not make a later-reported event available earlier. A verified mapping to every stock has not been established.

## SEC: fixed inventory and multi-issuer submissions
The provided `SEC_Filing_Inventory.csv` is authoritative. Its keys are accession plus inventory CIK; filing dates span **14 January 2013–20 December 2017**.

All 311 selected files passed accession, inventory-CIK membership, form, filing-date, complete-submission marker and SHA-256 checks. Acceptance timestamps were present and report-period dates were valid. The files contain **21,497 embedded DOCUMENT opening tags**, a structural count rather than a claim that all embedded documents or XBRL facts have been semantically validated.

There are **12 multi-issuer submissions**. Six inventory CIKs do not appear first in their file header; the final audit searches all header issuers. The inventory represents 303 issuers, while the set of first-listed header issuers contains 302. The initial first-issuer-only check was superseded by the multi-issuer-aware check.

**Task 2 action:** preserve accession/CIK relationships and distinguish acceptance datetime, filed date and report period. Do not infer a verified relationship to all 505 stock identifiers. Full paragraph/XBRL extraction and validation are later pipeline work.

## Wikinews: revisions and historical scope
Both original BZ2 streams were decompressed and parsed as namespaced XML. The audit found:

- **265,900 pages; 1,954,230 revisions**.
- Revision timestamps from **8 November 2004–30 September 2026**.
- **90,053 namespace-0 article revisions** dated 2013–2017.
- **Zero invalid revision IDs or timestamps; zero blank page titles**.
- **Zero duplicate revision IDs**, including zero IDs shared by different pages.
- No page IDs shared across the two dumps; 265,900 distinct source/page identities are represented in revision metadata. The page identity check covers pages represented by revisions.
- 7,922 revisions have empty or missing text; 2,531 have a deleted-text marker, and the same number lack SHA-1 metadata. These are source availability flags, not automatic evidence of corruption.
- **21 historically eligible article revisions** have empty or unavailable text.

**Task 2 action:** filter historical article revisions explicitly and preserve revision IDs and timestamps. Do not treat the 2026 snapshot date as the historical content-availability date or silently use a later article revision. Exclude unavailable text from text features under a documented rule; keep the original dump and revision metadata.

## Resource and timing evidence
Reference settings were retained: one primary plus two core m5.xlarge nodes; no task group or autoscaling; 30 GiB root per node; one additional 200 GiB gp3 data volume per core (3,000 IOPS, 125 MiB/s); HDFS replication 2; two Spark executors with two cores and 6 GiB heap each. EMR also attached its default primary-node scratch volumes; these are separate from the specified core data volumes.

Processing of full inputs ran on EMR. The driver collected only bounded examples and small audit metadata/aggregates; full price processing remained distributed. Wikinews revision audit metadata is preserved as Parquet.

Staging took about 288 seconds and has its own record. Raw audit stage durations are in the JSON summaries. These are development audit timings, **not the required median-of-three full-pipeline benchmark**, and do not establish that the final MapReduce/Hive/features/training workflow meets 60 minutes.

## Reproducibility and evidence index
All paths below are relative to the project bucket:
- `metadata/staging/raw-manifest.jsonl`: original S3 keys, HDFS-relative names, bytes and acquisition hashes.
- `metadata/sec/official-20261030/SEC_Filing_Inventory.csv` and `acquisition-status.json`.
- `metadata/emr/reference-configuration.json`, `launch-record.json`, `raw-quality-steps.json`, `raw-quality-followup-steps.json`.
- `evidence/task1/staging-summary.json`, `hdfs-sha256-audit.json`, `hdfs-fsck.txt`, `runtime-settings.txt`.
- `evidence/task1/quality/full-20261030-v1/prices-summary.json`, `gdelt-summary.json`, `gdelt-archive-details.json`.
- `evidence/task1/quality/full-20261030-v2/sec-summary.json`, `sec-file-details.json`, `prices_detail-summary.json`, `gdelt_duplicates-summary.json`, `wikinews_resume-summary.json`, `wikinews-dump-details.json`, `wikinews_revision_metadata/`.
- `scripts/stage_official_hdfs.py`, `audit_hdfs_sha256.py`, `raw_quality_audit.py` (versioned), `raw_quality_audit_v2.py`, `qa_followup.py`.

Successful final step references:
| Check | EMR step |
|---|---|
| Prices | s-08859741PZ1FS4WRKHZ8 |
| GDELT full scan | s-061833920PMHAWKO55OQ |
| Multi-issuer-aware SEC validation | s-0622011KKF64M41D0RO |
| Price exclusion reconciliation | s-00451613OKCUMRDKJEIE |
| Wikinews metadata finalization/export | s-03880563PFWJQZVZZSN2 |
| Exact GDELT duplicate check | s-017700820RCJ9ZVO4T3A |

The original Wikinews step `s-00726922IZQ7NOZTB73T` completed its XML parse and wrote successful HDFS Parquet outputs, then was cancelled to replace its export method. Finalization reused that metadata without reparsing XML and uploaded final objects directly, without granting deletion access. The final summary/export step above completed successfully. The earlier SEC v1 summary is superseded by v2.

AI assistance: ChatGPT generated and executed the audit automation under user instruction. The team should review these results and record its verification and AI-use disclosure in the required submission appendices.

## Source documentation
- Professor's project brief, supplied Q&A and fixed SEC inventory.
- GDELT 1.0 source semantics and format: https://gdeltproject.org/data.html and https://data.gdeltproject.org/documentation/GDELT-Data_Format_Codebook.pdf
- MediaWiki XML export/revision structure: https://www.mediawiki.org/wiki/Help:Export
