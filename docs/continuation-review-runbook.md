# Reproduce the continuation/reversal comparison

Read [the fixed protocol](continuation-comparison-plan.md) before running. This follow-up uses the existing Task 2 weekly-candidate audit parquet, not newly acquired observations. It preserves the original Tasks 3/4 outputs. It is not the full-project benchmark.

Use the EMR resource configuration and exact executed source commit in `evidence/model-review/launch-20261101.json`. Stage the files under `scripts/recovery/` into one working directory alongside `config/recovery-plan.json`, renamed there to `recovery-plan.json`. Keep S3 artifacts under a new unique run ID; do not reuse an existing HDFS/output destination. The role needs bucket reads and writes to the new output/evidence prefixes; it does not need S3 DeleteObject.

The bootstrap installs system NumPy 1.26.4, the distribution boto3 and Session Manager, then verifies AWS CLI startup. Classifier probabilities use a scalar Spark vector extraction without pandas or Arrow. Do not add an unpinned system pandas dependency: the first two review attempts failed before modelling because that dependency installation disrupted the AWS CLI's dateutil import. Their launch/cleanup records are retained. Notebook dependencies are pinned in the recorded launch command; user-site python-dateutil is pinned to 2.8.2.

Run on the EMR primary as hadoop, using the source commit and a fresh run ID:

```bash
python3 execute_notebook.py --plan recovery-plan.json \
  --run-id YOUR-NEW-UNIQUE-RUN --source-commit EXECUTED-COMMIT
python3 collect_runtime.py --plan recovery-plan.json \
  --run-id YOUR-NEW-UNIQUE-RUN --source-commit EXECUTED-COMMIT
```

The executed notebook starts two separate YARN applications, each with two executors, two cores/executor and 6 GiB executor heap. The first fits the fixed nine-model grid on each of three forward folds. It exports complete final-fold pipelines, reference scores and the frozen 2016 selections. The second loads every saved pipeline, checks 2016 forecast keys and scores, and only then evaluates the reused 2017 period without fitting or selecting. The independent application boundary is deliberate.

Full application evidence is saved under `evidence/model-review/RUN/`; models, reference scores and per-stock exploratory predictions under `outputs/model-review/RUN/`. The notebook and both full driver logs are uploaded even if notebook execution fails. Progress evidence identifies the last completed candidate. Input names, sizes and ETags must match the committed plan; stop if the corpus preparation changed. Keep any failed run instead of relabelling it as a successful attempt.

Confirm both applications report SUCCEEDED, HDFS reports HEALTHY with replication 2, every saved model reload reproduces its reference scores within 1e-10, and the executed notebook has no error outputs. Retain the runtime record and actual EC2/EBS configuration. Shut down the cluster after persistence, verify every instance terminated and its attached volumes disappeared, and compare the original Task 2/3/4 object inventories. Retained S3 evidence continues to use storage.

Read [evaluations.md](../evaluations.md) for all candidate scores, cohort counts and business limitations. The final full-project notebook, median-of-three comparison and report remain separate project work. Repeatedly searching this same 2017 period cannot produce an untouched test set.
