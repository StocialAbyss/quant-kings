# Supplied datasets
Obtain the exact professor-supplied price snapshot and GDELT Events archive list.

The brief's reference price link is:
https://raw.githubusercontent.com/plotly/datasets/master/all_stocks_5yr.csv

This URL is mutable. Prefer the issued file; record acquisition time, SHA-256, byte size and actual coverage. Do not assume that matching filenames imply matching snapshots.

Expected header:
date,open,high,low,close,volume,Name

Keep original local inputs in data/raw/ and generated data in data/processed/ (both ignored by Git). Preserve original bytes. Put only source references and measured inventory in Git, not the full datasets.

Do not substitute GKG/news files for the supplied GDELT Events collection. Preserve large audits and saved model checkpoints separately; include required checkpoints in final submission.
