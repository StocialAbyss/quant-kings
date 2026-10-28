# Scripts

inspect_stocks.py is the first distributed audit stage, run using spark-submit. See docs/first-run.md. It preserves parsed records and measures quality and coverage. It does not clean records, build labels or train models.

Later stages: GDELT Streaming mapper/reducer, stock cleaning, feature preparation, training, scoring and saved-model verification.
