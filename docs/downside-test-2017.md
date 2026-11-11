# Downside benchmark: single held-out 2017 test

Registered 8 November 2026, before any 2017 downside data was read. This completes Task 3's required held-out evaluation for the agreed benchmark, the risk-only logistic regression `S0_risk_only`. There is **no fitting, selection or tuning**: the model, features, target, review fractions and baselines are the ones frozen on 3 November.

## What is tested

- **Model:** the saved `S0_risk_only` PipelineModel. It is a logistic regression on `log_sigma_20`, trained on outcomes that matured by the end of 2015 (64,528 rows, 18,497 events), with its transformation and training-fitted scaling inside the pipeline.
- **Target:** unchanged. The event is a close at least 5% below the entry-session open within 20 consecutive observed sessions. Outcomes must mature by 31 December 2017; later ones are counted as unavailable, not filled.
- **Watchlists:** the top 10% comparison setting and the pre-declared optional top 15%. Alerts are chosen over every cutoff-eligible stock before outcome availability is checked.
- **Baselines:** `never_event`, `global_frequency` (training prior 0.28665), `history_frequency`, `historical_sigma` and `recent_loss`. All are scored on identical rows.

Because the model uses one increasing transform of volatility, it ranks stocks exactly like `historical_sigma`. The test checks this equivalence. The model's extra contribution is calibrated probabilities (Brier), not a different ranking.

## Safeguards (enforced in `scripts/recovery/run_downside_test.py`)

1. **Inputs are unchanged.** The immutable input inventories are verified before and after the run: the Task 2 audit, the cleaned prices, the frozen prepared table and the 2016 reference.
2. **2017 rows are built with the same code.** The frozen prepared table was built from prices up to 2016 only. The runner rebuilds it with 2017 using the same `downside_features.py`, and proves every 2013-2016 row is identical: same keys, features within 1e-12, and the same matured labels. Later prices may only complete horizons the frozen table had to leave open. If any check fails, the run stops before reading 2017.
3. **The saved model is proved before use.** It is reloaded and must reproduce its saved 2016 probabilities within 1e-10, with identical alerts.
4. **2017 is read once.** A `test-started.json` marker is written before 2017 is scored. The runner refuses to start if any run has already left a marker, unless that same run is acknowledged as interrupted.

## Pre-registered assessment

| Question | Rule |
| --- | --- |
| Does the ranking beat chance? | 95% paired block-bootstrap lower bound (8-week blocks, 2,000 resamples) for weekly AP minus `global_frequency` AP (= weekly prevalence) is above 0 |
| Does it beat each stock's own event history? | Same, against `history_frequency` |
| Is it equivalent to the volatility rule? | Mean weekly AP equals `historical_sigma` within 1e-12 |
| Accuracy | Reported beside `never_event` for context only; not a success criterion |

2017 was used earlier for the continuation study, so it is a near-independent test, not an untouched one. Alerts allocate analyst attention; no return or trading claim is made.

## Run (fresh EMR reference cluster)

Use the reference cluster. numpy must be importable on the primary node, because the driver imports `pyspark.ml`.

```bash
sudo python3 -m pip install --quiet numpy==1.26.4
R=scripts/recovery
spark-submit --deploy-mode client --num-executors 2 --executor-cores 2 --executor-memory 6g \
  --conf spark.dynamicAllocation.enabled=false \
  --py-files $R/downside_features.py,$R/downside_metrics.py,$R/metrics.py,$R/review_io.py,$R/downside_test_rules.py \
  $R/run_downside_test.py --plan config/downside-test-plan.json --run-id downside-test-20261108 --source-commit <commit>
```

**Outputs:**
- Evidence: `s3://<bucket>/evidence/downside-test/<run-id>/test.json`, plus `test-started.json` (or `failed-before-test.json` if a check stopped the run). A local copy of `test.json` is written to `evidence/downside-test/<run-id>/`.
- 2017 watchlists (10% and 15%): `s3://<bucket>/outputs/downside-test/<run-id>/watchlist/`.

The final log line starts `DOWNSIDE_2017`.

Tests: `tests/test_downside_test.py`. They cover the plan and the single-use guard, the claim that extending prices leaves earlier rows unchanged, and that the JVM probability read matches the earlier Python UDF exactly.

## Results: run downside-test-20261108 (8 November 2026)

**Run.** The run took 1 min 59 s on the reference cluster. It used one fresh application with no fitting; the evidence is in `evidence/downside-test/downside-test-20261108/test.json` and in S3. All 12 pre-test checks passed:
- The rebuilt table has 118,838 rows. The 92,803 earlier rows are identical to the frozen table: same keys, same features, same matured labels, and only open horizons were completed.
- The training prior was reproduced.
- The 2016 AP matches the frozen record.

The saved pipeline reproduced its 2016 scores with a maximum error of 0.0 and 0 different alerts. 2017 had 26,035 cutoff forecasts and 24,019 matured outcomes, of which 5,015 were events (prevalence 20.9%, against 30.1% in 2016).

| 2017 | Mean weekly AP | Precision | Recall | Accuracy | Brier |
| --- | ---: | ---: | ---: | ---: | ---: |
| **S0_risk_only, top 10% (agreed benchmark)** | **0.3130** | 36.8% | 17.8% | 76.5% | **0.1643** |
| S0_risk_only, optional top 15% | 0.3130 | 35.1% | 25.4% | 74.6% | 0.1643 |
| history_frequency | 0.3388 | 42.0% | 20.3% | 77.5% | 0.1760 |
| historical_sigma | 0.3130 | 36.8% | 17.8% | 76.5% | n/a |
| recent_loss | 0.2600 | 31.5% | 15.2% | 75.4% | n/a |
| global_frequency | 0.2088 | n/a | 0.0% | 79.1% | 0.1713 |
| never_event | 0.2088 | n/a | 0.0% | 79.1% | 0.2088 |

Paired weekly AP differences for the benchmark, 2017, 8-week block bootstrap:

| Benchmark minus | Mean | 95% interval |
| --- | ---: | --- |
| global_frequency (chance) | +0.104 | [+0.088, +0.121] |
| recent_loss | +0.053 | [+0.038, +0.069] |
| history_frequency | -0.026 | [-0.046, -0.006] |

**Pre-registered assessment:**
- Ranking beats chance: **yes**.
- Beats the stock-history rule: **no**.
- Equivalent to historical_sigma: **yes**.

**Interpretation:**
- The frozen benchmark generalised to the held-out year. Flagged stocks were 1.76 times as likely as average to suffer a 5% drop (precision 36.8% against prevalence 20.9%). Its probabilities had the best Brier score of all rules (0.164).
- On ranking, each stock's own recent event frequency did better in 2017, and the interval excludes zero. In 2016 the order was reversed (0.409 against 0.375). This was not selected in advance and does not replace the benchmark. Like Task 3B, it shows that which simple risk rule ranks best changes from year to year.
- Accuracy remained below the never-event rule (76.5% against 79.1%), confirming that accuracy is not a suitable success measure for this rare-event watchlist.
