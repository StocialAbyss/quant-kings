# Scripts

- `task1/`: exact historical acquisition/staging/audit scripts plus a separately labelled safer Wikinews revision. Read [the runbook](../docs/task1-runbook.md) before running cloud scripts.
- `verify_task1_checkpoint.py`: offline inventory/provenance reconciliation.
- `corpus.py`: optional local acquisition/inventory, now planning the official 311 SEC files.
- `inspect_stocks.py`: original distributed inspector, separate from the four-source raw audit.
- `sec_catalog.py` and `select_sec_filings.py`: historical catalogue/sample utilities. The seeded sample is superseded; do not replace the official inventory.

Task 2 remains paused. Do not install another Spark distribution over EMR's bundled Spark.
