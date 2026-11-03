# Quant Kings: project guideline

Agreed direction, 3 November 2026. Start from `daryl`. [projectpipeline.md](projectpipeline.md#handoff-start-here) is the handoff guide: file map, private access checklist, execution flow and next steps. [evaluations.md](evaluations.md) records experiment results.

## Objective

Identify stocks with elevated near-term downside risk so analysts can prioritise research. The event is **a closing price at least 5% below the entry-session opening reference within 20 consecutive observed sessions**, including the entry session. This is a price-based risk alert; better portfolio returns have not been demonstrated.

## Agreed benchmark and watchlist

- **Benchmark:** risk-only logistic regression using `log_sigma_20`, the log of recent historical price variability. The saved pipeline includes its transformation and training-fitted scaling.
- **Comparison setting:** retain the top-10% watchlist when comparing models with previous experiments.
- **Optional operating point:** top 15% when analysts can review roughly 50% more names. It passed the declared recall/precision guardrails in 2014, 2015 and 2016.
- Rank cutoff-eligible stocks by risk score, breaking ties by ticker. Choose alerts before checking future outcome availability. Alert flags allocate review attention, not investment capital.

| 2016 risk-only results | Top 10% | Optional top 15% |
| --- | ---: | ---: |
| Mean weekly AP | 0.4094 | 0.4094 |
| Precision | 44.94% | 43.01% |
| Recall | 15.12% | 21.57% |
| Alert-decision accuracy | 68.90% | 67.81% |

The 15% setting improves coverage; it does not improve ranking or accuracy. Added predictors, regularisation and the latest shallow-tree grid did not establish a consistent advantage over risk-only. Earlier experiment selections remain historical records; they do not override this agreed benchmark.

## What we completed

- Acquired and verified all four corpus sources: prices, GDELT, the official 311 SEC filings and Wikinews; 1,045 originals in total.
- Executed actual Hadoop Streaming for GDELT, Hive on Tez for event tables/audits, and distributed Spark for price cleaning and preparation.
- Built corpus-only downside labels/features with chronological, fully matured training outcomes. The current benchmark uses prices only; the other sources remain preserved.
- Compared models, features, regularisation, training histories and alert budgets. Saved predictions and verified final models after fresh Spark reloads.
- Preserved the earlier continuation/reversal work in the archives. Completed study compute/storage resources were removed.

## Rules and remaining work

Use only the existing corpus. Features must precede the forecast cutoff; fit learned preprocessing on training data only. Never fill incomplete outcome windows as safe or use future availability to select alerts. Previously examined 2014-2016 are development evidence; no new 2017 evaluation was performed in the downside studies. Source-price adjustment and survivor-universe limitations remain.

The next person should first reproduce the saved risk-only benchmark, then integrate the completed stages. Still required: one combined fresh-session notebook/helper bundle for the current direction; the full raw-to-output runtime/resource comparison and workload-growth experiment, reporting medians of three runs; and the final report/submission package. Existing preparation timings and separate model notebooks do not complete these requirements.

Use the authorised paid AWS account within the project budget and the professor's EMR 7.10.0 reference configuration detailed in [the pipeline](projectpipeline.md#resources-and-the-assessed-runtime). Preserve outputs before terminating compute. Detailed operational identifiers and executed originals remain in private project storage.
