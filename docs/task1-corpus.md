# Task 1: completed four-source raw corpus

Audit completed 30 October 2026; GitHub checkpoint 31 October 2026.
All four required sources are included. See the [full audit](task1-quality-audit-20261030.md) and [recovery runbook](task1-runbook.md).

| Source | Selected originals | Path relative to /user/hadoop/quant-kings/raw/ |
|---|---:|---|
| Prices | 1 CSV | prices/all_stocks_5yr.csv |
| GDELT 1.0 | 731 daily ZIPs, 2015-07-01 to 2017-06-30 | gdelt/archives/ |
| SEC | 311 complete submissions, 303 inventory issuers | sec/filings/ |
| Wikinews | 2 October 2026 BZ2 XML history parts | wikinews/ |

S3 bucket: `quant-kings-corpus-043472819396-ap-southeast-2-an`. Source prefix: `raw/raw/` (two raw components). [The selected-file manifest](../evidence/task1/raw-manifest.jsonl) records S3 keys, HDFS-relative paths, bytes and acquisition hashes. Receipts and SEC indexes are provenance, not additional record inputs.

## Official SEC collection

The lecturer-issued [SEC_Filing_Inventory.csv](../data/SEC_Filing_Inventory.csv) fixes the collection: 156 annual and 155 quarterly filings. [sec-filings.csv](../data/sec-filings.csv) is its downloader-compatible projection with verified acquisition SHA-256 values.

The old seeded 300-submission sample is retained in `data/sec-filings-superseded-300.csv`. `data/sec-filing-registrants.csv` describes that old sample only. The earlier selector/index helpers are historical utilities; do not replace the official inventory. There are 298 earlier SEC objects still in S3 outside this audit. Do not wildcard all SEC S3 objects into HDFS.

## Completion evidence

- All 1,045 selected HDFS names and byte sizes matched S3: 13,080,675,994 bytes.
- SHA-256 matched 1,044 acquisition receipts; the CSV has a baseline hash without an original receipt.
- Final HDFS fsck was healthy with no missing/corrupt blocks and replication 2.
- Full ZIP reads, price-row checks, SEC header/completeness checks and both full Wikinews XML parses completed. Follow-ups resolved multi-issuer validation and global duplicate checks.
- Evidence and compact revision metadata were saved in S3 before auto-termination. HDFS paths refer to the historical run and need restaging on a new cluster.

`staging-summary-20261030.json` is an unchanged checkpoint whose record-quality field was pending at that time. The later combined quality summary/report provides completion evidence. In that combined summary, `gdelt_duplicates` supersedes the v1 GDELT global-duplicate warning.

## Before Task 2

The 23 price quality flags and 689 GDELT flags were measured; no cleaned modelling dataset has been materialized. No universal stock/entity mapping or external-feature availability rule is established.

Task 2 is paused. Resolve the existing design discrepancy first: `config/project.json` and `docs/project-scope.md` retain Friday/open-price forecasting; the later saved draft plan describes daily close-price forecasts. This Task 1 update preserves the existing target definition and flags the decision for explicit resolution.
