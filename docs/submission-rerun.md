# Portable submission rerun

This is the current source-code runbook. The report is maintained separately. The definitive export is `evidence/project/submission-full-20261116-1/QuantKings_Combined_Pipeline_submission-full-20261116-1.ipynb`, executed on a fresh reference EMR cluster on 16 November 2026 at `ca25abae2a8da99b142dde82e43432a82d00266b` by following this runbook. Its 20 code cells executed without errors; see [submission-execution-20261116.md](submission-execution-20261116.md). The editable source is `notebooks/QuantKings_Combined_Pipeline.ipynb`. The earlier exports `final-full-ref-1` (10 November) and `final-full-ref-2` (11 November, `ef72597958cacf334903255f656f08c8e7bc0e89`) are retained without modification.

The portable runner uses local submitted reference records and the submitted checkpoint. It does not read historical prepared tables or reference predictions from the original team's S3 bucket. This changes verification plumbing, not the frozen features, training split, model specification, selection rules or metrics.

## 1. Configure AWS and the reference cluster

Use an AWS account with permission to create the issued EMR cluster, pass its existing service and instance roles, connect using Session Manager, and read/write your bucket. Use instance roles or your normal authenticated AWS CLI session; do not put credentials in the project.

The region and output/raw-input bucket are runtime settings:

```bash
export QK_BUCKET=your-project-bucket
export QK_REGION=ap-southeast-2
aws s3 cp scripts/pipeline/bootstrap.sh s3://$QK_BUCKET/scripts/pipeline/bootstrap.sh
python3 scripts/pipeline/render_emr_config.py \
  --bucket "$QK_BUCKET" --subnet subnet-your-subnet \
  --service-role YOUR_EMR_SERVICE_ROLE --instance-profile YOUR_EC2_INSTANCE_PROFILE \
  --out submission/emr-launch.json
aws emr run-job-flow --region "$QK_REGION" --cli-input-json file://submission/emr-launch.json
```

The renderer creates a launch request; it does not launch anything itself. The request uses EMR 7.10.0, one primary and two core `m5.xlarge` nodes, no task nodes/autoscaling, 200 GiB gp3 per core, HDFS replication two, fixed Spark allocation and the pipeline bootstrap. Idle auto-termination is one hour. Select an account-appropriate subnet and roles. Record the returned cluster ID and launch time. Use the reference hardware for assessed execution; cost-study alternatives remain supplementary.

The bootstrap installs SSM/boto3 and NumPy 1.26.4, and isolates notebook/plotting dependencies under `/opt/qk-nb`. Do not replace EMR's Spark with a pip-installed version.

## 2. Acquire the selected raw originals

The complete input inventory is `evidence/task1/raw-manifest.jsonl`: 1,045 original files totalling 13,080,675,994 bytes. `source_key` identifies each object's location **inside your bucket**; `relative_path` identifies its HDFS destination. Preserve these paths and original bytes. Raw originals are not included in the submission ZIP.

| Source | Acquisition and verification |
| --- | --- |
| Prices | Use the pinned URL and SHA-256 in `evidence/task1/price-reacquisition-20261103.json`; the raw file has 619,040 records and extends into February 2018, while project scope ends in 2017. Upload it at its manifest key. |
| GDELT | Download the 731 daily 1.0 event ZIPs, 2015-07-01 to 2017-06-30, from `config/corpus-sources.json`; compare each original's bytes/SHA-256 with the manifest and upload at `source_key`. |
| SEC | `python3 scripts/task1/acquire_official_sec_portable.py --bucket "$QK_BUCKET" --region "$QK_REGION" --contact YOUR_CONTACT_EMAIL` uses the included `data/SEC_Filing_Inventory.csv` and raw manifest. It checks all 311 originals against expected bytes/hashes. No pre-existing reconciliation JSON is needed. Follow SEC access guidance. |
| Wikinews | Use the exact October 2026 dump parts and canonical/mirror URLs in `config/corpus-sources.json`; check expected sizes/hashes and upload at the manifest keys. If a dated original is unavailable, report that failure rather than substituting another version. |

`scripts/corpus.py plan` lists the source scope. `scripts/corpus.py download --source gdelt --all` and `--source wikinews --all` can acquire the catalogued originals locally. Downloaded files under `data/raw/` must be uploaded to each corresponding `source_key`, not an assumed generic prefix. Preserve acquisition receipts separately. These operations are outside processing time. Source access can change; a matching inventory alone is not a successful acquisition.

The rerun reads the **local** submitted manifest. It does not need `metadata/staging/raw-manifest.jsonl` in S3. Staging uses DistCp, verifies names/sizes, then hashes the originals in distributed Spark, including when a cluster already has staged files.

## 3. Upload the project and open a fresh session

Build/upload the repository code bundle or technical package. Extract it on the primary node with relative paths intact, then run:

```bash
sudo su - hadoop
cd ~/quant-kings
export QK_BUCKET=your-project-bucket
export QK_REGION=ap-southeast-2
/opt/qk-nb/bin/python -m ipykernel install --user
python3 scripts/build_submission.py --check --technical-only
```

The preflight requires the complete submitted risk PipelineModel and all local reference records. The model is copied to HDFS before processing so worker-side model reads do not depend on primary-local paths. Training still fits a new model from this run's raw-derived training data.

## 4. Execute in order

Use a new run ID and the actual source commit of the uploaded bundle:

```bash
nohup /opt/qk-nb/bin/python scripts/pipeline/execute_project.py \
  --bucket "$QK_BUCKET" --region "$QK_REGION" \
  --run-id submission-full-UNIQUE --profile full --source-commit ACTUAL_COMMIT \
  > submission-full.out 2>&1 &
```

Use lowercase letters/digits/hyphens in the actual run ID. `--profile dev` parses 42 archives; `full` parses 731; `quarter` and `half` are scaling profiles only. An alternative software configuration uses `--resources '{"streaming_map_limit": 8}'` on unchanged hardware.

The executor runs every notebook cell in order: stage/verify originals and checkpoint; Streaming; Hive event features; distributed price features and labels; refit/score downside; fresh-application reload; significance checks; Task 3B prepare/train/evaluate; Hive analytics; charts/reconciliation; reproduction checks; output export.

Current processing includes significance tests. `run.json` records stage sums and end-to-end wall time, which also includes orchestration and required checks. Only setup/input staging is excluded. The original benchmark medians (34.8 minutes reference, 31.5 minutes eight maps) apply to their recorded source versions. The historical `final-full-ref-2` wall time was about 37.2 minutes. The revised source measured 2,157 s (36.0 minutes) end to end in `submission-full-20261116-1`, a single run, not a repeated benchmark. Do not relabel old measurements as a benchmark of revised source.

## 5. Verify and preserve evidence

| Check | Expected result | Record |
| --- | --- | --- |
| Corpus integrity | 1,045 files, original sizes, all available receipt hashes match | `integrity-summary.json` |
| Prepared data | Source/accepted/rejected counts reconcile; Hive readable from Spark; all leakage checks true | `preparation-summary.json` |
| Downside rebuild | Earlier/total cohort counts match committed original record; training counts 64,528 rows/18,497 events | `downside-train.json` |
| Checkpoint comparison | Refit predictions/alerts match the submitted complete model on rebuilt 2016 rows within 1e-10 | `downside-train.json` |
| Recorded metrics | Every compared model/baseline metric matches the committed assessment | `downside-train.json` |
| Fresh reload | No fitting; zero missing rows/changed alerts; probability error at most 1e-10 | `downside-reload.json` |
| Task 3B | Frozen validation selection and metrics reproduce committed reference | `task3b/selection.json`, `evaluation.json` |
| Task 4 | Hive counts equal Spark evaluation for model and baseline | `task4/task4-analytics.json` |
| Overall | `passed: true` | `reproduction.json` |

The portable rebuild checks do **not** claim a new per-row comparison against the historical prepared table. That stronger historical check remains documented in original dated evidence. The revised run records `historical_row_comparison_performed: false`; it must not be described as performed. All financial processing remains distributed, and no prepared table is reused to bypass timed training.

Predictions and research weights are written under `outputs/project/<run-id>/downside/watchlist/{2017_top10,2017_top15}`. Selected names receive `1/k` each within a week; others receive zero. These allocate review attention and are not investable portfolio-return claims. Saved models include learned preprocessing.

Evidence goes to `evidence/project/<run-id>/` in your bucket, and every HDFS output to `outputs/project/<run-id>/`. Preserve the actual executed notebook, logs, run configuration, reproduction and reload records. A failed cell keeps the partial notebook and raises an error; failed reproduction prevents successful completion.

## 6. Package and clean up

To collect the saved evidence/models without a running cluster, use an authenticated AWS CLI session:

```bash
export QK_BUCKET=your-project-bucket
export QK_REGION=ap-southeast-2
bash scripts/pipeline/collect_submission_evidence.sh
# Optional explicit override: bash scripts/pipeline/collect_submission_evidence.sh RUN_ID
```

The default run is read from `config/submission.json`. The selected run is always collected exactly once, along with the historical benchmark folders, and both model groups come from that selected run. The verified archive is written to `~/qk-evidence-bundle.zip` and uploaded to `s3://$QK_BUCKET/submission/qk-evidence-bundle.zip`. Collection fails if the selected run lacks its notebook, successful reproduction/reload, required logs or complete submitted checkpoints. Extract the archive into the project root before packaging.

The repository includes labelled redacted copies of the 16 November logs, original-file hashes in `logs-original-sha256.json`, and a supplemental `hive-query-index.json` with 22 IDs and original/derivative hashes. Private originals remain in the existing saved run evidence; collection from S3 retrieves those originals. Verify the bundled copies without fitting or executing the pipeline:

```bash
python3 scripts/pipeline/execution_evidence.py \
  --evidence evidence/project/submission-full-20261116-1 --check
```

The index is a later extraction from saved logs. It does not replace original `run.json` (whose older extractor missed the `hadoop_...` IDs), change the executed notebook, or claim that the corrected parser/collector ran in the 16 November execution. For another saved run, omit `--check` to create a new dated index; existing index files are never silently overwritten.

```bash
python3 scripts/verify_report_numbers.py
python3 scripts/build_submission.py --check --technical-only
python3 scripts/build_submission.py --report /path/to/final/report.pdf --out submission/QuantKings.zip
```

The package script verifies required files, complete checkpoints and the definitive notebook; excludes raw data, caches, runtime directories and credential-like files; writes per-file hashes; and checks the actual ZIP contents. `--technical-only --out submission/technical-review.zip` creates a review bundle without a report and explicitly records `report_included: false`. It is not the final submission.

`config/submission.json` identifies `submission-full-20261116-1` as the definitive export and records its exact source commit. After any further portable EMR run, add its evidence and update that manifest deliberately. Do not overwrite earlier exports or claim that CI substitutes for EMR execution. Completing the report and reconciling its references remain separate final steps.

Confirm output uploads, then terminate the cluster and verify its instances/volumes are removed. Idle termination is a backstop. Retain S3 originals and evidence for marking. Diagnose failures from `runs/<run-id>/logs/<stage>.log`; use a fresh run ID after a failed attempt and preserve the failed record.
