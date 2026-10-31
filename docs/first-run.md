# Start from the Task 1 checkpoint

Task 1 completed on 30 October 2026. Read [the runbook](task1-runbook.md) before starting paid resources. The previous EMR cluster auto-terminated; restore its selected raw corpus from S3 on a fresh session.

Clone `https://github.com/StocialAbyss/quant-kings.git`, switch to your member branch and pull. Daryl uses `git switch daryl` and `git pull --ff-only origin daryl`.

From the repository root:

```bash
python scripts/verify_task1_checkpoint.py
python scripts/corpus.py plan
python -m unittest discover -s tests -v
```

The full synthetic test suite requires PySpark/Java; GitHub CI supplies those. Local or CI checks do not replace EMR evidence. Do not install another Spark over EMR's bundled one.

Task 2 is paused. Historical SQL/stock-inspection helpers remain, but were not executed as Task 1's four-source audit. Future Hive work must explicitly use the current `/user/hadoop/quant-kings/raw/prices` location, rather than the old starter `/user/hadoop/stock_volatility/...` path.
