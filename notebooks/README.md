# Notebook navigation

Start with [SUBMISSION.md](../SUBMISSION.md). The submission notebook is `QuantKings_Combined_Pipeline.ipynb`; the others are earlier experiments kept for traceability. The project uses a risk-only downside benchmark with a 10% analyst watchlist.

| Notebook(s) | Status and purpose |
| --- | --- |
| `QuantKings_Combined_Pipeline.ipynb` | **Current submission notebook.** Runs every stage from staged raw inputs to exported outputs on a fresh EMR cluster. Its definitive executed copy is `evidence/project/submission-full-20261116-1/QuantKings_Combined_Pipeline_submission-full-20261116-1.ipynb` (16 November 2026); run instructions are in `docs/submission-rerun.md`. |
| `Downside_Decisions.ipynb` | Reusable downside threshold/tree example with execution outputs removed. The unmodified executed original and detailed operational records remain private. |
| `Task2_Corpus_Pipeline.ipynb` | Earlier preparation rerun template; it is not the completed combined downside submission notebook. |
| `Downside_*_Executed.ipynb`, `Accuracy_Benchmark_Executed.ipynb` | Versioned historical downside experiments and their recorded executions. Preserve their exact study scope; an experiment's selected model does not override the latest agreed benchmark. |
| `Task3_Models_Executed.ipynb`, `Task4_Analytics_Executed.ipynb` | Earlier continuation/reversal work, not current downside results. |
| `Continuation_Models_Executed.ipynb`, `Improvement_Development_Executed.ipynb`, `Sequential_Approaches_Executed.ipynb`, `F001_Executed.ipynb`, `F002_F006_Executed.ipynb` | Archived model/feature investigations retained for traceability. |

The combined notebook above was completed on 8 November 2026 and rerun on fresh clusters through 16 November 2026; the other notebooks are earlier work.

Keep reusable logic in `scripts/`, arrange notebook ownership to avoid conflicting edits, and retain genuine executed exports separately from reusable templates. Do not commit checkpoints, raw datasets, credentials or local runtime state.
