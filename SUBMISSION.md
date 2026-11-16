# Quant Kings: submission entry point

## Definitive assets

| Asset | Path |
| --- | --- |
| Definitive EMR export of the current source, fresh cluster and session, 16 November 2026, 20 executed cells, no errors | `evidence/project/submission-full-20261116-1/QuantKings_Combined_Pipeline_submission-full-20261116-1.ipynb` |
| Its source commit, run record and execution record | `ca25abae2a8da99b142dde82e43432a82d00266b`; `evidence/project/submission-full-20261116-1/run.json`; [docs/submission-execution-20261116.md](docs/submission-execution-20261116.md) |
| Earlier dated exports (history, unchanged) | `evidence/project/final-full-ref-2/` (11 November, `ef72597`), `evidence/project/final-full-ref-1/` (10 November, `255e3aa`) |
| Current editable source | `notebooks/QuantKings_Combined_Pipeline.ipynb` |
| Current setup/rerun/package guide | [docs/submission-rerun.md](docs/submission-rerun.md) |
| Submission manifest | `config/submission.json` |
| Complete downside PipelineModel | `models/downside/S0_risk_only/` |
| Five complete Task 3B PipelineModels | `models/task3b/{ridge_010,ridge_100,logistic_001,gbt_d2,gbt_d3}/` |
| Pipeline and Hive queries | `scripts/pipeline/`, `scripts/task2/`, `scripts/recovery/`, `scripts/task3b/`, `scripts/task4/downside_report.py`; `sql/02_task2_events.sql`, `sql/04_task3b_peers.sql`, `sql/05_task4_downside.sql` |
| Final report | Supply the separately finalised PDF to the package builder; its ZIP entry is always `report.pdf` |

## Current status and evidence boundary

The current portable source (commit `ca25aba`) ran on a fresh reference EMR cluster on 16 November 2026 as `submission-full-20261116-1`: all 20 code cells executed without error, the fresh-session reload ran without fitting, and every reproduction check passed in 2,157 s of processing. Details are in [docs/submission-execution-20261116.md](docs/submission-execution-20261116.md). Commits after `ca25aba` add this run's evidence, the manifest and documentation only; no pipeline code changed. The 10 and 11 November exports remain the evidence for the original report figures and timing series.

The current portable runner accepts `--bucket`/`--region` (or `QK_BUCKET`/`QK_REGION`), stages the submitted model in HDFS, reads the committed raw manifest/reference metrics locally, and refits from this run's raw-derived training rows. It does not require historical prepared tables or reference predictions in the team's original S3 bucket. SEC acquisition uses the included inventory and corpus manifest. The launch renderer uses the pipeline bootstrap and a one-hour idle timeout.

Verification scope is explicit: portable runs check cohort counts/leakage, submitted-model equivalence, recorded metrics, fresh reload, Task 3B and Hive/Spark reconciliation. They record that the historical per-row prepared-table comparison was **not** performed. The stronger original comparison remains dated historical evidence. All mismatches fail the current run.

Earlier exports are not relabelled as current-source execution, and CI is not EMR evidence. No additional model search is planned.

The report has not been edited in this preparation work. Its cover, contributions, word count, page numbering, interpretation, references and its definitive-run locators still need finalisation.

## Evidence map

| Evidence | Path |
| --- | --- |
| Corpus inventory and quality | `evidence/task1/raw-manifest.jsonl`, `evidence/task1/quality-summary-20261030.json`, `docs/data-dictionary.md`, `docs/task1-quality-audit-20261030.md` |
| Pinned price reacquisition | `evidence/task1/price-reacquisition-20261103.json` |
| Original downside assessment | `evidence/downside-test/downside-test-20261108/test.json` |
| Fresh-session model reload | `evidence/project/submission-full-20261116-1/downside-reload.json` |
| Redacted stage-log copies, original hashes and Hive query-ID index | `evidence/project/submission-full-20261116-1/logs/`, `logs-original-sha256.json`, `hive-query-index.json` (last two under the same run directory) |
| Task 3B selection and reload | `evidence/project/submission-full-20261116-1/task3b/` |
| Hive outputs, reconciliation and six charts | `evidence/project/submission-full-20261116-1/task4/` |
| Original 12-run timing series | `evidence/project/timing-summary-t4/`; `evidence/project/t4-*/` |
| Scaling and cost studies | `evidence/project/scaling-summary/`, `evidence/cost/` |
| Fixed report-verification population | `config/report-evidence-scope.json`: 21 Task 4 runs and 23 Study A runs; later cost studies excluded |
| Report-number verifier | `python3 scripts/verify_report_numbers.py`; checks registered claims, not PDF text |

Historical timings retain their original scope. Revised source includes significance in processing time and records end-to-end wall time including orchestration/checks. Do not label old measurements as a revised-source benchmark.

The stage logs are labelled redacted derivatives: internal hosts/IPs, absolute paths, URIs, account numbers and application/job identifiers are removed. Private originals remain unchanged; `logs-original-sha256.json` records their byte counts and hashes. The supplemental index extracts 22 explicit Hive query IDs and records both original and redacted log hashes. Original `run.json` retains its empty `hive_query_ids` field and the executed notebook is unchanged. This indexing/collection correction is not another EMR execution; the assessed source remains `ca25aba`.

Collect the selected run and its matching models with `QK_BUCKET=your-bucket bash scripts/pipeline/collect_submission_evidence.sh`. The default comes from `config/submission.json`; pass a run ID to override it. The collector verifies required evidence, checkpoints and archive hashes before upload. Technical packaging also verifies the saved log index against every bundled original.

## Completed exploratory supplements

| Experiment | Design and results |
| --- | --- |
| Neural comparison | [docs/neural-network-comparison.md](docs/neural-network-comparison.md); `evidence/neural-network/` |
| 100/300/500 iterations | [docs/neural-convergence.md](docs/neural-convergence.md); `evidence/neural-convergence/` |
| Corporate-action sensitivity | `evidence/corporate-actions/` |
| Rolling recalibration | `evidence/recalibration/` |

Neural 2017 AP was 0.3419, versus 0.3497 for matched logistic and 0.3388 for historical frequency. Validation retained 100 iterations (AP 0.39235 versus 0.39226/0.39158 at 300/500). Risk-only remains frozen; 10% is the primary comparison budget and 15% an optional watchlist.

Neural notebooks retain their original private-runtime references and are supplementary aggregate evidence, separate from the portable assessed pipeline. The submitted checkpoints are the six core models listed above; supplementary neural checkpoints are not claimed as included.

## Build and inspect

```bash
python3 -m unittest discover -s tests -v
python3 scripts/verify_report_numbers.py
python3 scripts/build_submission.py --check --technical-only
python3 scripts/build_submission.py --report /path/to/final/report.pdf --out submission/QuantKings.zip
```

The builder checks required assets, complete checkpoint stages, executed notebook/error metadata and dated records, then verifies ZIP entries against a hash manifest. It excludes raw originals, credentials and temporary/runtime directories. A technical-only review ZIP explicitly records `report_included: false` and is not a final submission.

Earlier work remains for traceability. Follow the definitive paths above. Raw originals and generated bulk outputs stay outside Git, in your configured bucket.

