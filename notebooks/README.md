# Notebook navigation

Read [the handoff checklist](../projectpipeline.md#handoff-start-here) before running notebooks. The current project uses a risk-only downside benchmark, standard 10% model comparisons and an optional 15% analyst watchlist.

| Notebook(s) | Status and purpose |
| --- | --- |
| `Downside_Decisions.ipynb` | Reusable downside threshold/tree example with execution outputs removed. The unmodified executed original and detailed operational records remain private. |
| `Task2_Corpus_Pipeline.ipynb` | Earlier preparation rerun template; it is not the completed combined downside submission notebook. |
| `Downside_*_Executed.ipynb`, `Accuracy_Benchmark_Executed.ipynb` | Versioned historical downside experiments and their recorded executions. Preserve their exact study scope; an experiment's selected model does not override the latest agreed benchmark. |
| `Task3_Models_Executed.ipynb`, `Task4_Analytics_Executed.ipynb` | Earlier continuation/reversal work, not current downside results. |
| `Continuation_Models_Executed.ipynb`, `Improvement_Development_Executed.ipynb`, `Sequential_Approaches_Executed.ipynb`, `F001_Executed.ipynb`, `F002_F006_Executed.ipynb` | Archived model/feature investigations retained for traceability. |

**Still to create:** one combined fresh-session notebook and helper bundle for the agreed downside flow, including actual Streaming, Hive, Spark preparation, training, evaluation, persistence and reload checks. Existing separate notebooks do not establish the full-project runtime/resource benchmark.

Keep reusable logic in `scripts/`, arrange notebook ownership to avoid conflicting edits, and retain genuine executed exports separately from reusable templates. Do not commit checkpoints, raw datasets, credentials or local runtime state.
