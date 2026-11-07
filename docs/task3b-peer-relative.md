# Task 3B: peer-relative weekly ranking

Added 8 November 2026 as a second Task 3 model, alongside the agreed downside-risk benchmark (Task 3A). The teaching-team Q&A allows one specialised model per task and several approaches per task. **Status: code, plan and tests written; not yet executed on EMR.** Run the Spark unit tests (CI or EMR) before the first real run.

## Question

*Can price-only signals, measured against each stock's own correlation peers, rank next-week peer-relative outperformance better than chance and better than the market-basket reversal rule?*

The earlier continuation study ranked stocks against the whole eligible basket. Its best rule, `reversal20`, reached a 2016 weekly Spearman of about 0.036, and learned models were near zero. Task 3B tests one specific refinement: measuring each stock against close peers rather than the whole market. Finance research motivates this. Short-term reversal is stronger within industries than across them, because the across-industry part carries industry momentum (Da, Liu & Schaumburg 2014; Hameed & Mian 2015). The price CSV has no sector field, and the brief limits us to the supplied sources, so peers are inferred from co-movement.

Expected scale: a useful cross-sectional signal has a weekly IC of a few hundredths and a top-half direction accuracy of roughly 50-53%. Report IC, decile spread and the permutation p-value as the headline, not accuracy.

## Definitions

| Item | Definition |
| --- | --- |
| Peer formation | At the first observed session of each calendar quarter, compute the Pearson correlation of daily close-to-close log returns, clipped to ±0.25, over the 126 sessions strictly before it. A pair needs at least 100 common sessions. Each stock's peers are its 10 most-correlated stocks (ties by ticker). The first formation with full history is 2013 Q4. |
| Peer-relative feature | Stock value minus the mean over its peers whose Task 2 history is complete, for the six Task 2 price features. `group_move_5` is the peers' own mean basket-relative 5-session move; `peer_mean_correlation` is mean similarity to the chosen peers. |
| Target | `log(next anchor open / anchor open)` minus the mean of the same quantity over peers with observed outcomes. Label = target > 0. |
| Forecast-eligible | Task 2 history complete, a formation exists and at least 8 peers have complete history. Watchlists are chosen over these rows. |
| Labelled | Forecast-eligible, Task 2 status `accepted` (outcome observed and inside the split), and at least 8 peers with observed outcomes. Training and metrics use these rows. |

Statuses are recorded per row: Task 2 statuses are kept, plus `no_peer_formation`, `insufficient_peer_history` and `insufficient_peer_outcomes`. Nothing is filled.

## Leakage controls

- Peer windows end the session before the period starts; every anchor in the period is at or after that session (`peer_window_before_anchor` check).
- Peer features use Task 2 histories, which end before the anchor; peers' outcomes appear only in the target.
- Learned scaling is fitted inside each PipelineModel on 2013-2015 labelled rows only.
- Selection is frozen on 2016 in `selection.json` before the evaluation application starts. `peer_evaluate.py` refuses an unfrozen selection, a changed plan, or a second 2017 evaluation for the same run ID.
- Watchlist alerts are chosen before checking whether the outcome is observable, and unlabelled alerts are counted.

## Candidates and selection

Rules: `basket_reversal5`, `basket_reversal20` (the pre-declared reference), `peer_reversal5` and `peer_reversal20`. Learned models: ridge regressions on the target (λ = 0.1, 1.0), an L2 logistic regression and GBT classifiers (depth 2 and 3, 40 iterations), all using the 8 model features in the plan. That is 5 fits. Selection uses the highest 2016 mean weekly IC, then spread, then ID, and rules can win. The best learned model is also reported.

## Metrics and the permutation test

- **IC:** Spearman correlation between score and target within each week, averaged equally across weeks.
- **Spread:** top-decile minus bottom-decile mean target, using the same ceil(10%) rule as the research weights.
- **Top-half accuracy:** predicting "outperforms peers" for the top half of each week's ranking.

**Permutation test.** Each of the 1,000 replicates shuffles targets across stocks within every week. All candidates are re-scored against that same shuffle, so the null keeps each week's cross-section and each model's score distribution. Shuffle order comes from a seeded hash of (seed, replicate, week, ticker), so results are independent of Spark partitioning. Reports include:
- one-sided p-values with the +1 correction for every candidate and metric;
- a **max-over-candidates p-value**, which accounts for picking the best of the nine declared candidates.

Weekly windows do not overlap, so weeks are the independent units. Paired circular block-bootstrap intervals (4-week blocks, 2,000 replicates) compare the selected model with `basket_reversal20` on IC and spread.

What the test does **not** cover: earlier project-wide searches (continuation, downside), survivor bias in the 505-ticker universe, and the earlier exploratory use of 2017. State these in the report.

## Run order

Use a fresh `RUN_ID`, the reference cluster and the Task 2 output root.

```bash
SUBMIT="spark-submit --deploy-mode client --num-executors 2 --executor-cores 2 --executor-memory 6g \
  --conf spark.dynamicAllocation.enabled=false --py-files scripts/task3b/peer_common.py"
ROOT=/user/hadoop/quant-kings/task3b/$RUN_ID; EVID=evidence/task3b/$RUN_ID
$SUBMIT scripts/task3b/peer_prepare.py --task2-root $TASK2_ROOT --output-root $ROOT \
  --plan config/task3b-peer-plan.json --summary $EVID/prepare.json
$SUBMIT scripts/task3b/peer_train.py --output-root $ROOT --plan config/task3b-peer-plan.json \
  --evidence-dir $EVID --run-id $RUN_ID --source-commit $(git rev-parse HEAD)
$SUBMIT scripts/task3b/peer_evaluate.py --output-root $ROOT --plan config/task3b-peer-plan.json --evidence-dir $EVID
hive --hivevar database=quant_kings_${RUN_ID//-/_} --hivevar root=$ROOT \
  --hivevar selected=$(python3 -c "import json;print(json.load(open('$EVID/selection.json'))['selected'])") \
  -f sql/04_task3b_peers.sql
```

`$TASK2_ROOT` must contain `cleaned/prices` and `audit/weekly_candidates` from `prepare_features.py`. Outputs:

| Location | Contents |
| --- | --- |
| `$ROOT/peers/` | Pair correlations and peer groups |
| `$ROOT/audit/peer_weekly_candidates` | Every row with its status |
| `$ROOT/prepared/peer_relative/split=*` | Forecast-eligible rows |
| `$ROOT/models/<id>` | Complete PipelineModels |
| `$ROOT/scores/validation`, `$ROOT/scores/test` | Validation scores; test scores with research weights |
| `$EVID/prepare.json`, `selection.json`, `evaluation.json` | Evidence |
| Hive tables | `t3b_*` |

For a development profile, set `permutation.replicates` to 200 in a copied plan. The plan is frozen with the selection, so use the same plan file for train and evaluate.

**Expected cost.** The pair self-join is the largest stage: about 17 quarterly formations × 126 sessions × about 127,000 stock pairs, roughly 270 million joined rows before aggregation. It is a natural candidate for the brief's "justified alternative" comparison (shuffle partitions, or a yearly refresh evaluated separately). The permutation stage processes replicates × labelled rows (about 25 million rows per split at 1,000 replicates).

## If the evaluation is interrupted

If it fails after `test-started.json` is written, 2017 has been read. Rerun with `--acknowledge-interrupted-test` only if nothing changed. The flag is recorded in `evaluation.json`; report it.

## What to report

- **Section 4:** question, definitions, leakage controls, candidates and 2016 selection; 2017 IC, spread and top-half accuracy for the selected model and the reference rule; the permutation p-value and max-over-candidates p-value; the paired interval; and reload evidence.
- **Section 5:** Hive analytics. These cover peer cohesion and stability by quarter (`t3b_peer_period_summary`), and watchlist reliability by quarter × range tercile with group sizes (`t3b_test_reliability`). Both are descriptive and chosen after Task 3B was designed; they are not new tests.
- **Limitations:**
  - correlation peers are not verified industries;
  - survivor universe and unverified price adjustments;
  - spreads are source-price diagnostics, not returns or proof of investability;
  - 2017 was previously used in the continuation study.

## References

- Da, Z., Liu, Q. and Schaumburg, E. (2014). A closer look at the short-term return reversal. *Management Science*. Earlier version: FRB New York Staff Report 513 (2011).
- Hameed, A. and Mian, G. M. (2015). Industries and stock return reversals. *Journal of Financial and Quantitative Analysis*, 50(1-2), 89-117.
- Blitz, D., Huij, J., Lansdorp, S. and Verbeek, M. Short-term residual reversal (EFMA 2012 version; check the final journal citation before use).
