# Four-source corpus
Task 1 requires all four supplied datasets. See docs/task1-corpus.md for the acquisition, inventory, HDFS staging and raw-quality checklist.

| Source | Local raw location |
|---|---|
| Prices | data/raw/all_stocks_5yr.csv |
| GDELT Events | data/raw/gdelt/archives/ |
| SEC EDGAR | data/raw/sec/ |
| Wikinews history | data/raw/wikinews/ |

config/corpus-sources.json describes the selection and unresolved dependencies. scripts/sec_catalog.py can acquire quarterly SEC indexes and build data/sec-candidates.csv. Record the documented final selection in data/sec-filings.csv; it is currently header-only. Reference counts alone do not identify individual filings.

Use original issued snapshots, record acquisition details and checksums, and keep all raw files out of Git. data/raw/ and data/processed/ are ignored. Preserve original archives alongside separately prepared data; never clean originals in place.

The later prediction model can use a subset of the corpus. No outside macroeconomic data or replacement news sources are assumed.
