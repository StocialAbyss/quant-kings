# Four-source corpus metadata

Bulk raw data is in S3, outside Git. See [Task 1 status](../docs/task1-corpus.md) and [recovery instructions](../docs/task1-runbook.md).

- `SEC_Filing_Inventory.csv`: unchanged lecturer-issued official 311-filing list.
- `sec-filings.csv`: downloader-compatible projection, including acquisition SHA-256 values.
- `sec-filings-superseded-300.csv`: earlier seeded sample, retained for history only.
- `sec-filing-registrants.csv`: associations for that superseded sample; not the official corpus's issuer map.
- `../evidence/task1/raw-manifest.jsonl`: 1,045 selected S3/HDFS mappings, bytes and acquisition hashes.

The official inventory covers 303 issuers. Twelve submissions contain multiple issuers; validate inventory CIK membership across all header issuers. No verified mapping to every stock is claimed. The local corpus inventory helper does not query remote S3/HDFS status.
