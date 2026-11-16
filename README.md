# Quant Kings — INF2006 Big Data

A reproducible EMR pipeline for a weekly downside-risk watchlist and supporting peer-relative ranking, using Hadoop Streaming, HDFS, Hive on Tez, PySpark and Spark ML.

Start with [SUBMISSION.md](SUBMISSION.md) for the definitive notebook, saved models and evidence, and [the current rerun guide](docs/submission-rerun.md) for portable setup.

## Results and scope

The frozen risk-only model reached 2017 weekly AP **0.3130**, against **0.3388** for historical loss frequency. Its ranking equals raw historical volatility; the learned transformation supplies probabilities. The exploratory neural ensemble reached **0.3419**, below matched logistic at **0.3497**. Longer neural training did not improve validation AP.

2017 had been inspected in earlier project work. Frozen assessments, reproduction runs and later exploratory analyses are distinguished in the evidence. These are model diagnostics, not claims of investment returns.

## Check and package

```bash
python3 -m unittest discover -s tests -v
python3 scripts/verify_report_numbers.py
python3 scripts/build_submission.py --check --technical-only
python3 scripts/build_submission.py --report /path/to/report.pdf --out submission/QuantKings.zip
```

CI uses synthetic/local Spark tests. Dated EMR execution is separate evidence. See SUBMISSION.md for the current validation boundary and report tasks still outstanding.

## The guys who solved the market

A person who thinks all the time has nothing to think about except thoughts.

<img width="1280" height="720" alt="monkey-thinking-meme-hero" src="https://github.com/user-attachments/assets/d6a00aaf-7838-46dc-88f3-346580ebca68" />

