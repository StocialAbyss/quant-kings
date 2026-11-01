# Task 3 rerun and saved-model reproduction

Use this after the Task 2 preparation described in docs/task2-pipeline.md. The planned experiment is in docs/task3-evaluation-plan.md and config/task3-plan.json. Existing dated output paths must not be reused for a new training run.

1. Provision the professor's EMR 7.10.0 reference cluster: one primary/two core m5.xlarge, no task nodes/autoscaling, 30 GiB root per node, one 200 GiB gp3 data volume per core (3,000 IOPS, 125 MiB/s), HDFS replication 2 and two Spark executors with two cores/6 GiB; dynamic allocation disabled. Keep the 1,800-second idle auto-termination policy. Use the existing private project bucket and roles with read access to prepared inputs and PutObject access to outputs/evidence. No S3 delete grant is required. Upload scripts/task3/bootstrap.sh as an all-node bootstrap action for a fresh rerun so NumPy is available before training. The executed launch/retry records identify actual settings, subnet, dependency repair and asset versions.
2. On the primary, copy scripts/task3/*.py and config/task3-plan.json into one working directory. Use EMR's installed Spark/Python/boto3; do not install replacement Spark. Install numpy==1.26.4 into the system Python environment on all three nodes (sudo python3 -m pip install numpy==1.26.4). The observed EMR image did not supply NumPy, and the first attempt stopped at import before fitting or reading test data. For the executed notebook driver install nbformat==5.10.4, nbclient==0.10.2 and ipykernel==6.29.5 into the user's environment, then register the Python 3 kernel. Capture actual versions. Source asset versions must match the declared code commit.
3. Confirm that the prepared input objects match the plan's keys/ETags/sizes and that S3 read permission works. The scripts fail on changed inventory, wrong row counts, invalid predictors or duplicate keys. Test object metadata may be checked before selection, but the training application reads only train and validation row data.
4. Run the notebook driver from that directory, with a fresh run ID and the actual source commit:

```bash
python3 execute_notebook.py --plan task3-plan.json --run-id YOUR-FRESH-RUN-ID --source-commit YOUR-COMMIT
```

It creates and genuinely executes Task3_Models_Executed.ipynb using a Python kernel. The notebook launches train_models.py, evaluate_models.py and verify_models.py as three sequential spark-submit YARN client applications with the prescribed executors. Complete subprocess logs are saved separately; notebook cells display bounded tails. A failure stops subsequent cells, preserves the notebook/logs and reports failed status.

5. Training fits twelve candidates using only train rows and selects using validation. It saves six complete PipelineModel directories, including learned preprocessing, under outputs/task3/RUN-ID/training/models/. The selection record in evidence/task3/RUN-ID/selection.json must say frozen_before_test before test evaluation starts. Do not change the plan or retrain in response to test results.
6. Evaluation loads these S3 checkpoints, reads the frozen test partitions and writes predictions under evaluation/predictions/ and the three overall winners' research weights under evaluation/weights/. The evaluation.json record contains aggregate/weekly metrics, the paired event-context comparison and the prespecified corporate-action-week sensitivity. These diagnostics are not total returns or demonstrated profitability.
7. Verify independently without retraining, in a new Spark session/application:

```bash
spark-submit --master yarn --deploy-mode client --num-executors 2 --executor-cores 2 --executor-memory 6g verify_models.py --plan task3-plan.json --run-id EXISTING-COMPLETED-RUN-ID --source-commit ORIGINAL-COMMIT
```

All six checkpoints must load. Prediction key multisets must match, with no missing/nonfinite predictions and no differences greater than 1e-10 + 1e-8 * abs(reference). Read the dated reload-verification.json, including training/evaluation/verification application IDs. The verification script calls no fit. Missing/incompatible model files fail visibly rather than silently retrain.
8. Run collect_runtime.py with the same arguments after the notebook completes. It preserves actual YARN reports, HDFS fsck/usage, replication and software versions. Host samplers provide bounded five-second memory observations on all three nodes; these include services/OS and are lower-bound sampled peaks, not executor heap measurements.
9. Preserve model files, predictions, research weights, executed notebook, logs and records in S3. Stop samplers, wait for final samples to save, then terminate the cluster and verify its instances/volumes are removed. HDFS is ephemeral. Model checkpoints are bulk submission assets and are kept outside Git; the final team ZIP must include them, with paths adjusted consistently for a fresh rerun.

The submitted combined end-to-end notebook must still cover pipeline, training and Task 4 analytics and be rerun as required by the brief. A successful Task 3 notebook alone does not satisfy the complete project's final submission or median-of-three runtime comparison.

Troubleshooting: an input-inventory mismatch requires inspecting provenance, not bypassing the check. A missing-model/S3 permission error must be resolved before reporting reproduction. Record EMR step logs and actual YARN IDs for failed applications. If a run fails before test evaluation, correct the execution issue and use a new recorded run ID; preserve the failed attempt and its test-read state. Never tune settings from a failed attempt that already exposed test results.
