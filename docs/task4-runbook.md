# Task 4 analytics rerun

Use the frozen Task 3 models and predictions. Do not retrain or select new settings using Task 4's subgroups. Read docs/task4-analysis-plan.md and config/task4-plan.json for questions, inputs, group definitions and checks.

1. Provision EMR 7.10.0 with the professor's reference one primary/two core m5.xlarge, no task/autoscaling, 30 GiB root per node and one 200 GiB gp3 core data volume per core (3,000 IOPS, 125 MiB/s). Set HDFS replication 2, two two-core/6 GiB executors and dynamic allocation false; retain idle timeout 1,800 seconds. Use scripts/task4/bootstrap.sh on all nodes for Session Manager, boto3 and pinned NumPy. Current project roles can read source versions and write outputs/evidence without S3 delete permission.
2. Copy scripts/task4/*.py, config/task4-plan.json and sql/03_task4_analytics.sql into one directory on the primary. Keep EMR's bundled Spark. Install nbformat==5.10.4, nbclient==0.10.2 and ipykernel==6.29.5 in the user's environment and register a Python 3 kernel. The recorded launch identifies exact source assets and actual cluster settings.
3. Confirm the versioned Task 3 selection/evaluation metadata and prepared/prediction object inventories. The scripts enforce key, size, ETag, row-count and label compatibility. Do not bypass a changed-input or mismatched-prediction error; inspect provenance first.
4. Run with a fresh run ID and the exact source commit:

```bash
python3 execute_notebook.py --plan task4-plan.json --run-id YOUR-FRESH-RUN-ID --source-commit YOUR-COMMIT
```

The genuine Task4_Analytics_Executed.ipynb launches run_analytics.py through spark-submit on YARN, then collects actual YARN/HDFS evidence. All financial joins/aggregations remain distributed. Runtime-check errors stop the notebook and preserve failed notebook/log evidence. A new run must not overwrite an existing run ID's output paths.
5. Read evidence/task4/RUN-ID/analysis.json: thresholds, sample counts, all fifteen reproduced Task 3 metrics, named SQL outputs, weekly aggregates, component reconstruction and query job-group/job IDs. Parquet query outputs are under outputs/task4/RUN-ID/. Small JSON evidence can be collected; the table helper rejects output collections over 10,000 rows.
6. Render the figures from the saved aggregate JSON on a plotting environment with matplotlib/NumPy (local plotting is permitted; full financial processing remains EMR):

```bash
python scripts/task4/plot_analytics.py analysis.json docs/figures --selection-json evidence/task3/selection-20261101.json
```

This produces four labelled SVG figures. Quarter/error plots compare each arm's preselected forest against zero-relative-performance on the same rows; absent coverage stays absent. Conditional news plots report weeks rather than treating stocks as independent context histories. Keep all findings descriptive; no subgroup p-values or new model-selection claims are made.
7. Verify notebook status completed, runtime application SUCCEEDED, healthy HDFS/replication 2, source/prediction matching, full Task 3 metric reconciliation and linear component reconstruction within 1e-10. Retain expected/actual checks, source versions, SQL and job locators. Host samples include OS/services and are lower-bound sampled peaks, not executor heaps.
8. Preserve notebook, logs, aggregates, figures and evidence in S3/Git as appropriate. Stop samplers and wait for final samples, terminate the cluster, and verify all temporary instances/attached volumes are removed. The original prepared tables and model outputs remain private S3 assets.

This Task 4 notebook is not the final combined end-to-end submission notebook. The full raw-to-final-output, median-of-three development/full resource comparison, final report/team ZIP and required combined rerun remain separate project work.

