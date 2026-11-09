# Task 4: business analytics on the downside watchlist

Created 9 November 2026. This replaces the earlier Task 4 (docs/task4-analysis-plan.md), which analysed the continuation models that the project no longer uses. Task 4 now runs as two stages of the combined pipeline, so its runtime is part of every assessed run.

| Piece | Role |
| --- | --- |
| `sql/05_task4_downside.sql` | Hive on Tez. Registers the run's downside frames and scores, computes 2016 cut points, labels every realised forecast with its groups and aggregates all three questions in one pass. Exports two small CSVs. |
| `scripts/task4/downside_report.py` | Reads only the Hive summary (a few hundred rows). Reconciles it with the Spark evaluation, writes findings and draws four charts. |
| `project_stages.Run.task4_analytics` / `task4_report` | The two pipeline stages. Both count towards processing time. |
| `tests/test_task4_downside.py` | SQL structure (rerunnable, read-only inputs, 2016-only cut points, realised outcomes, saved alerts), parsing, reconciliation, findings and chart output. |

## Subject

- **Model:** the frozen `S0_risk_only` downside model.
- **Watchlist:** the top 10% of each week's names by risk score.
- **Event:** a close at least 5% below the entry-session open within 20 sessions.

Alerts are the saved ones, chosen across all cutoff-eligible names before any outcome was checked. They are never re-ranked inside a group.

Outcomes count only if they matured by 31 December of their year. That is the same rule as the recorded evaluation.

The study covers 2016, the validation year, and 2017, the single held-out test year.

## Questions

These follow the brief's examples, applied to the project's model.

1. **Where and when is the watchlist most and least reliable?** Results are reported by quarter, by volatility tercile (`sigma_20`) and by week. The cut points are 2016 terciles, applied unchanged to 2017. The measure is lift, which is watchlist precision ÷ the group's own event rate. A lift of 1.0 means no better than picking at random within that group.
2. **Do stocks trading on unusual volume carry more downside risk, beyond what volatility explains?** The event rate is reported by fifth of relative volume, `log(volume / preceding 20-session average)`. It is shown overall and within each volatility tercile, so a volume effect can be separated from a volatility effect.
3. **Is downside risk, or the watchlist's precision, different in negative or busy news weeks?** Each weekly anchor is joined to the run's GDELT `event_features` on the date the archive became available. Groups are terciles of 7-day tone and of event intensity, cut from the 2016 weekly values. GDELT context is market-wide, so the independent unit is the week, not the stock row. Week counts are reported with every group. GDELT coverage ends in mid-2017, and rows without coverage are kept as `no_coverage`, never treated as zero news.

## Safeguards

- **No fitting or rescoring.** The inputs are the files the downside stages wrote earlier in the same run.
- **2016-only cut points.** Every cut point is computed from 2016 features and none from labels. Exact rank-based quantiles are used instead of `percentile_approx`, so reruns give identical groups.
- **Reconciliation.** Hive's overall rows, events, alerts, alert events and weeks for each year must equal the recorded Spark evaluation of `S0_risk_only` at 10%. If they differ, the report stage stops the run. The result also appears in `reproduction.json` under `task4`.
- **Descriptive only.** All findings are descriptive. The groupings were chosen after the overall 2017 result was known, so they are not new confirmatory tests and are not used to change the model.
- **Rerunnable.** Every `CREATE` uses `IF NOT EXISTS` and partitions are added with `IF NOT EXISTS`, so rerunning on the same database is safe.

## Outputs

| Location | Contents |
| --- | --- |
| Hive (run database) | `t4_frames`, `t4_scores` (external), `t4_cuts`, `t4_rows`, `t4_summary` (ORC) |
| `<run root>/task4/summary`, `/cuts` → exported to `s3://<bucket>/outputs/project/<run>/task4/` | CSV, comma-separated, NULL written as `\N` |
| `s3://<bucket>/evidence/project/<run>/task4/` | `summary.csv`, `cuts.csv`, `task4-analytics.json` (cut points, reconciliation, findings, tables), and the charts `task4-q1-reliability`, `task4-q1-weekly`, `task4-q2-volume` and `task4-q3-news` (PNG and SVG) |

The dev profile has no GDELT coverage in 2016-2017, so its Q3 chart says so and only the full-profile Q3 is reportable.

## Results

To be filled in from the first full timed run.
