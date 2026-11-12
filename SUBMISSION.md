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

## Lecturer-requested neural-network follow-up (12 November 2026)

The completed exploratory comparison is on `daryl`, after importing `mowli` commit `47abe7e`. Read [the comparison and handoff](docs/neural-network-comparison.md) for the design, results, limitations and rerun instructions.

| Item | Where |
| --- | --- |
| Fixed experiment settings | [config/neural-network-plan.json](config/neural-network-plan.json) |
| Reusable notebook (outputs cleared; separate private runtime required) | [notebooks/Downside_Neural_Comparison.ipynb](notebooks/Downside_Neural_Comparison.ipynb) |
| Aggregate scores, seed results, intervals and fresh reload checks | [evidence/neural-network/summary.json](evidence/neural-network/summary.json) |
| Independent aggregate verification | [evidence/neural-network/aggregate-verification.json](evidence/neural-network/aggregate-verification.json) |
| Execution and cleanup checks | [evidence/neural-network/checks.json](evidence/neural-network/checks.json) |

Seven new fits completed: two MLP architectures with three seeds each, plus one matched eight-feature logistic control. Architecture selection used 2016 only. The selected three-seed, eight-neuron ensemble scored weekly AP **0.3419** in 2017, compared with **0.3130** for frozen risk-only, **0.3388** for historical loss frequency and **0.3497** for matched logistic, at the primary 10% alert budget. Its alert accuracy was **77.53%**, precision **42.14%** and recall **20.36%**.

Keep risk-only as the benchmark and 15% as an optional watchlist operating point. Risk-only performed better in 2016; the neural AP advantage over historical frequency in 2017 has a conditional interval spanning zero. All six MLP fits reached the registered iteration cap. Since 2017 was already exposed before this follow-up, these results remain exploratory and do not justify replacing the default model. This supplement is separate from the completed combined-pipeline runtime benchmark; the report PDF has not been updated by this addition.

Verification recorded 218 passing aggregate checks and 20 passing fresh-application reload comparisons. The experiment cluster terminated and its tracked volumes were removed. Agree a new validation-only experiment before changing the registered design; preserve this completed result.

## Longer-training neural follow-up (12 November 2026)

The [controlled 100/300/500-iteration comparison](docs/neural-convergence.md) is complete on `daryl`. Validation retained the original 100-iteration ensemble: weekly AP 0.39235 versus 0.39226 at 300 iterations and 0.39158 at 500. Longer training reduced training loss without improving validation AP. Matched logistic scored 0.40784 on the same validation period.

See [aggregate scores](evidence/neural-convergence/summary.json), [224 passing aggregate checks](evidence/neural-convergence/aggregate-verification.json), and the [reusable notebook](notebooks/Downside_Neural_Convergence.ipynb). All 170 CI tests and 24 fresh-application reload comparisons passed. Risk-only remains the benchmark; the 15% optional watchlist and original neural result remain unchanged. This is an exploratory supplement; the report PDF has not been edited.

## Reading order

1. `report.pdf`.
2. `docs/combined-pipeline.md`: the stage order, run commands and all timing results.
3. `docs/downside-test-2017.md`, `docs/task3b-peer-relative.md`, `docs/task4-downside.md`: the Task 3, Task 3B and Task 4 designs and results.
4. `docs/neural-network-comparison.md`: the completed lecturer-requested exploratory follow-up and how to continue.

## Earlier work, kept for traceability

These files record how the project reached its current design. None of them is needed to rerun or assess the submission.

| Files | What they are |
| --- | --- |
| `notebooks/*_Executed.ipynb`, `notebooks/Task2_Corpus_Pipeline.ipynb`, `notebooks/Downside_Decisions.ipynb` | Earlier experiments and stage notebooks. The model-selection experiments cited in report section 4 are `Downside_Pilot`, `Downside_Refinement`, `Downside_Decisions` and `Accuracy_Benchmark`. |
| `docs/downside-*.md`, `docs/accuracy-benchmark.md` | The downside model's experiment records (report section 4) |
| `docs/task3-*.md`, `docs/task4-analysis-plan.md`, `docs/task4-execution-20261101.md`, `sql/03_task4_analytics.sql`, `scripts/task3/`, `scripts/task4/` (except `downside_report.py`) | The earlier continuation and reversal models, replaced by the downside watchlist |
| `evidence/` folders other than those listed above | Evidence for the earlier experiments |

Raw data and bulk outputs stay in S3, not in this repository (`.gitignore`). `evidence/task1/raw-manifest.jsonl` identifies every original by S3 key, size and SHA-256.
