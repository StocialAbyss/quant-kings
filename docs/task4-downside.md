# Task 4: business analytics on the downside watchlist

Created 9 November 2026. This replaces the earlier Task 4 (docs/task4-analysis-plan.md), which analysed the continuation models that the project no longer uses. Task 4 now runs as two stages of the combined pipeline, so its runtime is part of every assessed run.

| Piece | Role |
| --- | --- |
| `sql/05_task4_downside.sql` | Hive on Tez. Registers the run's downside frames, model scores and `history_frequency` baseline scores, computes 2016 cut points, labels every realised forecast with its groups and aggregates all three questions in one pass. Exports two small CSVs. |
| `scripts/task4/downside_report.py` | Reads only the Hive summary (a few hundred rows). Reconciles the model and the baseline with the Spark evaluation, writes findings and draws five charts. |
| `project_stages.Run.task4_analytics` / `task4_report` | The two pipeline stages. Both count towards processing time. |
| `tests/test_task4_downside.py` | SQL structure (rerunnable, read-only inputs, 2016-only cut points, realised outcomes, saved alerts), parsing, reconciliation, findings and chart output. |

## Subject

- **Model:** the frozen `S0_risk_only` downside model.
- **Watchlist:** the top 10% of each week's names by risk score, equal-weighted. This is how predictions become output weights: each alerted name gets weight 1/k for its week.
- **Comparison baseline (brief 4.3):** `history_frequency`, each stock's own event frequency over its previous 60 sessions. It is the strongest Task 3 baseline on the 2017 test. It is scored on the same rows, and its top-10% alerts are chosen the same way in `downside_train`, which writes them to `<run root>/downside/baselines/history_frequency/<year>`.
- **Event:** a close at least 5% below the entry-session open within 20 sessions.

Alerts are the saved ones, chosen across all cutoff-eligible names before any outcome was checked. They are never re-ranked inside a group.

Outcomes count only if they matured by 31 December of their year. That is the same rule as the recorded evaluation.

The study covers 2016, the validation year, and 2017, the single held-out test year.

## Questions

These follow the brief's examples, applied to the project's model.

1. **Where and when is the watchlist most and least reliable, and does it beat the Task 3 baseline?** Results are reported by quarter, by volatility tercile (`sigma_20`) and by week. The cut points are 2016 terciles, applied unchanged to 2017. Each group shows:
   - model precision against baseline precision;
   - the group's own event rate (random picks);
   - row and alert counts.
   
   2017 confusion matrices at the 10% budget are drawn for both rankings. Lift is precision ÷ the group's event rate.
2. **Do stocks trading on unusual volume carry more downside risk, beyond what volatility explains?** The event rate is reported by fifth of relative volume, `log(volume / preceding 20-session average)`. It is shown overall and within each volatility tercile, so a volume effect can be separated from a volatility effect.
3. **Is downside risk, or the watchlist's precision, different in negative or busy news weeks?** Each weekly anchor is joined to the run's GDELT `event_features` on the date the archive became available. Groups are terciles of 7-day tone and of event intensity, cut from the 2016 weekly values. GDELT context is market-wide, so the independent unit is the week, not the stock row. Week counts are reported with every group. GDELT coverage ends in mid-2017, and rows without coverage are kept as `no_coverage`, never treated as zero news.

## Safeguards

- **No fitting or rescoring.** The inputs are the files the downside stages wrote earlier in the same run.
- **2016-only cut points.** Every cut point is computed from 2016 features and none from labels. Exact rank-based quantiles are used instead of `percentile_approx`, so reruns give identical groups.
- **Reconciliation.** Hive's overall rows, events, alerts, alert events and weeks for each year must equal the recorded Spark evaluation of `S0_risk_only` at 10%, and the baseline's alerts and alert events must equal the recorded `history_frequency` evaluation. If they differ, the report stage stops the run. The result also appears in `reproduction.json` under `task4`.
- **Descriptive only.** All findings are descriptive. The groupings were chosen after the overall 2017 result was known, so they are not new confirmatory tests and are not used to change the model.
- **Rerunnable.** External input tables and partitions use `IF NOT EXISTS`. The three derived tables are dropped and rebuilt, so rerunning on the same database is safe.

## Outputs

| Location | Contents |
| --- | --- |
| Hive (run database) | `t4_frames`, `t4_scores`, `t4_baseline` (external), `t4_cuts`, `t4_rows`, `t4_summary` (ORC) |
| `<run root>/task4/summary`, `/cuts` → exported to `s3://<bucket>/outputs/project/<run>/task4/` | CSV, comma-separated, NULL written as `\N` |
| `s3://<bucket>/evidence/project/<run>/task4/` | `summary.csv`, `cuts.csv`, `task4-analytics.json` (cut points, reconciliation, findings, tables), and the charts `task4-q1-reliability`, `task4-q1-confusion`, `task4-q1-weekly`, `task4-q2-volume` and `task4-q3-news` (PNG and SVG) |

The dev profile has no GDELT coverage in 2016-2017, so its Q3 chart says so and only the full-profile Q3 is reportable.

## Results

**Preliminary check (9 November 2026, commit `3d3ce88`).** These come from SQL run on the saved `combined-full-01` outputs, before the baseline comparison was added. The 12 timed runs used the same version. The final submission run adds the baseline columns and the confusion matrices; every figure below stays the same. Recorded 2017 baseline figures, from docs/downside-test-2017.md: `history_frequency` precision 42.0% and recall 20.3% at the 10% budget, against the model's 36.8% and 17.8%.

Hive's counts reconcile exactly with the Spark evaluation:
- 2016: 49 weeks, 24,212 rows, 7,283 events, 2,450 alerts, 1,101 alert events.
- 2017: 48 weeks, 24,019 rows, 5,015 events, 2,423 alerts, 891 alert events.

| | 2016 | 2017 |
| --- | --- | --- |
| Watchlist precision vs all-name event rate | 44.9% vs 30.1% (lift 1.49) | 36.8% vs 20.9% (lift 1.76) |
| Recall at the 10% budget | 15.1% | 17.8% |
| Best / worst quarter by lift | Q1 1.70 / Q3 1.30 | Q2 1.91 / Q4 1.67 |
| Alerts in the high-volatility tercile | 100% (precision 44.9% vs tercile base 34.8%) | 98.5% (36.8% vs 34.1%) |
| Event rate, lowest vs highest relative-volume fifth | 29.8% vs 32.3% | 20.7% vs 22.6% |
| High-minus-low volume gap within high volatility | +8.3 pts | +5.9 pts |
| Event rate by GDELT tone (negative / middle / positive) | 35.2% / 30.2% / 23.8% (18/16/15 weeks) | 20.2% / 18.9% / 20.6% (2/7/17 weeks) |
| GDELT coverage of realised forecasts | 100% | 54% (coverage ends mid-2017) |

**Reading these results:**
- **Q1, reliability.** The watchlist beat the base rate in every quarter of both years, but almost all of that lift comes from choosing high-volatility names. Within the high-volatility tercile its precision is only slightly above that tercile's own event rate: lift about 1.08 in 2017 and 1.29 in 2016. This is what a risk-only model built on `log_sigma_20` should do. Its business value is concentrating attention on volatile names, not finding risk among calm ones.
- **Q2, volume.** Unusual volume adds a little information beyond volatility, and only for already-volatile stocks: +8.3 and +5.9 points. It adds almost nothing in the low and medium terciles.
- **Q3, news.** In 2016, weeks with negative GDELT tone had clearly more downside events than positive-tone weeks: 35.2% vs 23.8%, about 16–18 weeks per group. 2017 can't confirm this. Only 26 weeks have coverage, and under the 2016 cut points they are mostly positive-tone (17 weeks, against only 2 negative). This is descriptive, with weeks as the unit.

**Final run (`final-full-ref-1`, 10 November 2026, commit `255e3aa`), with the Task 3 baseline comparison.** Hive reconciled both the model and the `history_frequency` baseline exactly with the Spark evaluation.

| | 2016 (validation) | 2017 (held-out test) |
| --- | --- | --- |
| Precision: model / baseline / all-name event rate | **44.9%** / 40.5% / 30.1% | 36.8% / **42.0%** / 20.9% |
| 2017 precision by quarter, model vs baseline | | Q1 34.9% vs 42.6%; Q2 38.9% vs 43.9%; Q3 37.6% vs 38.9%; Q4 35.3% vs 42.7% (baseline ahead in all 4) |

2017 confusion counts at the 10% budget (24,019 realised forecasts):

| | TP | FP | FN | TN |
| --- | ---: | ---: | ---: | ---: |
| S0_risk_only model | 891 | 1,532 | 4,124 | 17,472 |
| history_frequency baseline | 1,017 | 1,406 | 3,998 | 17,598 |

2017 alerts and precision by volatility tercile (base rate in brackets):

| Tercile | Model alerts / precision | Baseline alerts / precision |
| --- | --- | --- |
| Low (15.6%) | 0% / n/a | 12.5% / 31.8% |
| Medium (24.4%) | 1.5% / 36.1% | 31.3% / 38.8% |
| High (34.1%) | 98.5% / 36.8% | 56.3% / 46.0% |

**What the comparison shows:**
- **The lead between the two rules flipped across years.** The model led on 2016, which is why it was frozen. The baseline led in every 2017 quarter.
- **The model is a volatility screen.** Almost all of its alerts are high-volatility names.
- **The baseline spreads its alerts across all three terciles, and is sharper among volatile stocks:** 46.0% against 36.8%, where that tercile's base rate is 34.1%. A stock's own recent event history adds information that volatility alone misses.
- **Combining the two signals is the natural next model.** This is reported as future work; the frozen model is not changed.
