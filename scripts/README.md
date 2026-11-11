# Scripts: current and historical roles

Start with [SUBMISSION.md](../SUBMISSION.md) and [docs/combined-pipeline.md](../docs/combined-pipeline.md). The scripts the submission runs are in `pipeline/`, `task2/`, `task3b/`, `task4/downside_report.py` and `recovery/`; the other folders hold earlier work kept for traceability.

| Location | Role |
| --- | --- |
| `task1/` | Captured acquisition, staging and quality-audit scripts. Preserve their bytes: the Task 1 checkpoint verifies their recorded hashes. |
| `verify_task1_checkpoint.py` | Offline consistency check of the official SEC inventory, selected-file manifest, hashes and audit counts; it does not query live AWS resources. |
| `task2/` | Actual GDELT Hadoop Streaming, Hive orchestration, distributed price preparation, runtime/resource sampling and output checks. |
| `recovery/downside_features.py` | Current closing-price loss labels, historical features and maturity boundaries. |
| `recovery/downside_sparse.py` | Agreed risk-only logistic specification and the recorded screening/regularisation experiment. |
| `recovery/downside_metrics.py` | Tie-aware AP/AUC, alert selection and evaluation metrics. |
| `recovery/run_downside_decisions.py` | Recorded 5/10/15/20% budget evaluation and reduced-input tree experiment. |
| Other `recovery/` executors and collectors | Historical, bounded experiment entry points and their evidence collection. They are not one combined project launcher. |
| `pipeline/` | Combined raw-to-output pipeline used by `notebooks/QuantKings_Combined_Pipeline.ipynb`: stage runner with timing/evidence, downside retrain/verify/reload, headless notebook executor and bootstrap. See docs/combined-pipeline.md. |
| `task3b/` | Task 3B peer-relative ranking: correlation peers, peer-relative features/targets, frozen selection, single 2017 evaluation and within-week permutation tests. See docs/task3b-peer-relative.md. |
| `task3/` and `task4/` | Earlier continuation/reversal training and analytics; preserve them as historical work. The exception is `task4/downside_report.py`, the current Task 4 report step for the combined pipeline (docs/task4-downside.md). |
| `corpus.py`, `inspect_stocks.py` | Original acquisition/inspection utilities, separate from the captured four-source corpus audit. |
| `sec_catalog.py`, `select_sec_filings.py` | Superseded SEC sample-selection utilities. Use the official 311-filing inventory for the current corpus. |

Run financial preparation, fitting and row-level evaluation on distributed Spark. Use EMR's bundled Spark; do not install a second Spark distribution over it. Keep private plans/credentials outside Git and use fresh run IDs. Do not rerun every historical experiment to continue the project.
