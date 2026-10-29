# Four-source corpus
Task 1 requires all four supplied datasets. See docs/task1-corpus.md for the acquisition, inventory, HDFS staging and raw-quality checklist.

| Source | Local raw location |
|---|---|
| Prices | data/raw/all_stocks_5yr.csv |
| GDELT Events | data/raw/gdelt/archives/ |
| SEC EDGAR | data/raw/sec/ |
| Wikinews history | data/raw/wikinews/ |

config/corpus-sources.json describes the selection and unresolved dependencies. scripts/sec_catalog.py acquires quarterly SEC indexes and builds data/sec-candidates.csv. data/sec-filings.csv now contains 300 selected original submissions, balanced by filing year/form. data/sec-filing-registrants.csv preserves their joint-filer associations. config/sec-selection.json and scripts/select_sec_filings.py document and reproduce the metadata-only selection. This project sample differs from the brief's reference workload; historical ticker links have not been established.

Use original issued snapshots, record acquisition details and checksums, and keep all raw files out of Git. data/raw/ and data/processed/ are ignored. Preserve original archives alongside separately prepared data; never clean originals in place.

The later prediction model can use a subset of the corpus. No outside macroeconomic data or replacement news sources are assumed.
