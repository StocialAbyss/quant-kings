# Quant Kings: INF2006 Big Data submission

Start here. This file lists what to read and run, and which files are current. Everything else in the repository is earlier work kept for traceability.

## Current deliverables

| What | Where |
| --- | --- |
| Report (sections 1–7, Appendices A–D) | `report.pdf` |
| Submitted notebook, executed on a fresh EMR cluster | `evidence/project/final-full-ref-1/QuantKings_Combined_Pipeline_final-full-ref-1.ipynb` |
| Notebook source (parameters cell, stage cells) | `notebooks/QuantKings_Combined_Pipeline.ipynb` |
| Rerun guide (Appendix A in full) | `report.pdf` Appendix A; runbook `docs/combined-pipeline.md` |
| Saved downside model (Spark ML PipelineModel) | `models/downside/S0_risk_only/` |
| Saved Task 3B models | `models/task3b/{ridge_010, ridge_100, logistic_001, gbt_d2, gbt_d3}/` |
| Pipeline helpers | `scripts/pipeline/` (orchestration, timing, sampling), `scripts/task2/`, `scripts/recovery/`, `scripts/task3b/`, `scripts/task4/downside_report.py` |
| Hive queries | `sql/02_task2_events.sql`, `sql/04_task3b_peers.sql`, `sql/05_task4_downside.sql` |
| Configuration | `config/project.json`, `config/downside-test-plan.json`, `config/task3b-peer-plan.json`, `config/emr-task1-reference.json` |
| EMR bootstrap action | `scripts/pipeline/bootstrap.sh` |
| Tests | `tests/` (`python3 -m unittest discover -s tests`; Spark tests skip without PySpark) |

## Evidence

| Evidence | Where |
| --- | --- |
| Final dated run, 10 November 2026, cluster `j-031248123J1XKXZI8XUP` | `evidence/project/final-full-ref-1/`: `run.json`, `logs/`, `resources.json`, `integrity-summary.json`, `preparation-summary.json`, `downside-train.json`, `downside-reload.json`, `task3b/`, `task4/`, `reproduction.json` |
| Final run, alternative configuration | `evidence/project/final-full-alt-1/` |
| Rerun from Appendix A, 11 November 2026, cluster `j-067291217T0H3QQPK0FP` (R2/ in the report); adds significance tests and calibration | `evidence/project/final-full-ref-2/`, including `downside-significance.json` and `task4/task4-q1-calibration.png` |
| Scaling series (3 x 183 and 3 x 365 archives) and cost fit | `evidence/project/sc-{quarter,half}-ref-{1,2,3}/`, `evidence/project/scaling-summary/scaling.{json,md}` |
| Assessed timing series (12 runs) and summary | `evidence/project/t4-{dev,full}-{ref,alt}-{1,2,3}/`, `evidence/project/timing-summary-t4/` |
| Final-run timing summary | `evidence/project/timing-summary-final/` |
| First combined runs (shakedown, Task 3B reference) | `evidence/project/combined-dev-01/`, `evidence/project/combined-full-01/` |
| Single held-out 2017 test | `evidence/downside-test/downside-test-20261108/test.json` |
| Task 1 corpus manifest and audit | `evidence/task1/raw-manifest.jsonl`, `evidence/task1/quality-summary-20261030.json`, `docs/task1-quality-audit-20261030.md` |
| Data dictionary | `docs/data-dictionary.md` |
| Report numbers recomputed from the evidence | `python3 scripts/verify_report_numbers.py`; result in `evidence/project/verification/report-numbers.md` |

## Reading order

1. `report.pdf`.
2. `docs/combined-pipeline.md`: the stage order, run commands and all timing results.
3. `docs/downside-test-2017.md`, `docs/task3b-peer-relative.md`, `docs/task4-downside.md`: the Task 3, Task 3B and Task 4 designs and results.

## Earlier work, kept for traceability

These files record how the project reached its current design. None of them is needed to rerun or assess the submission.

| Files | What they are |
| --- | --- |
| `notebooks/*_Executed.ipynb`, `notebooks/Task2_Corpus_Pipeline.ipynb`, `notebooks/Downside_Decisions.ipynb` | Earlier experiments and stage notebooks. The model-selection experiments cited in report section 4 are `Downside_Pilot`, `Downside_Refinement`, `Downside_Decisions` and `Accuracy_Benchmark`. |
| `docs/downside-*.md`, `docs/accuracy-benchmark.md` | The downside model's experiment records (report section 4) |
| `docs/task3-*.md`, `docs/task4-analysis-plan.md`, `docs/task4-execution-20261101.md`, `sql/03_task4_analytics.sql`, `scripts/task3/`, `scripts/task4/` (except `downside_report.py`) | The earlier continuation and reversal models, replaced by the downside watchlist |
| `projectguideline*.md`, `projectpipeline.md`, `evaluations*.md`, `docs/project-direction-proposal-20261031.md`, `docs/model-improvement-plan-20261102.md` | Team planning and handoff notes written during the project |
| `evidence/` folders other than those listed above | Evidence for the earlier experiments |

Raw data and bulk outputs stay in S3, not in this repository (`.gitignore`). `evidence/task1/raw-manifest.jsonl` identifies every original by S3 key, size and SHA-256.
