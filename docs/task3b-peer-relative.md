# Task 3B: peer-relative weekly ranking

Added 7 November 2026 as a second Task 3 model, alongside the agreed downside-risk benchmark (Task 3A). The teaching-team Q&A allows one specialised model per task and several approaches per task. **Status: code, plan and tests written. All 14 applicable unit tests, including the 6 Spark tests (local PySpark 3.5.6, Java 17), passed on 7 November 2026. Development run `t3b-dev-20261108` executed on EMR on 8 November 2026 (results below).**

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

`$TASK2_ROOT` must contain `cleaned/prices` and `audit/weekly_candidates` from `prepare_features.py`. Task 2's `run_pipeline.py` exported its whole run root to `s3://<bucket>/outputs/task2/<run-id>/`, so a development run can read the saved full run (`outputs/task2/full-20261031-v1`) directly. The assessed end-to-end timing still needs Task 2 rerun from raw inputs. Outputs:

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

## Results: run t3b-dev-20261108 (EMR cluster j-0680979CNFBIPE6KET8, commit 4f3f3cd)

Stage times: prepare 2 min 05 s, train 1 min 37 s, evaluate 3 min 20 s (with 1,000 permutations per split). Labelled rows: train 55,919 (116 weeks), validation 25,650 (52), test 25,460 (51). All preparation checks passed. The cluster was launched with the Task 1 bootstrap, which lacks numpy; it was installed manually on the primary node with pip (`numpy==1.26.4`). Use `scripts/task3/bootstrap.sh` for assessed runs.

Mean weekly IC, with one-sided permutation p-values (1,000 within-week shuffles):

| Candidate | 2016 IC | 2016 p | 2017 IC | 2017 p | 2017 top-half accuracy |
| --- | ---: | ---: | ---: | ---: | ---: |
| **basket_reversal20 (selected; reference)** | +0.0261 | 0.001 | +0.0032 | 0.303 | 49.95% |
| peer_reversal20 | +0.0250 | 0.001 | -0.0017 | 0.607 | 49.82% |
| basket_reversal5 | +0.0145 | 0.013 | +0.0224 | 0.001 | 50.62% |
| peer_reversal5 | +0.0086 | 0.067 | +0.0249 | 0.001 | 50.73% |
| gbt_d2 (best learned) | +0.0091 | 0.064 | +0.0194 | 0.002 | 50.84% |
| gbt_d3 | +0.0053 | 0.182 | +0.0169 | 0.006 | 50.34% |
| ridge_100 | +0.0057 | 0.187 | +0.0161 | 0.004 | 50.74% |
| ridge_010 | +0.0049 | 0.230 | +0.0150 | 0.007 | 50.55% |
| logistic_001 | -0.0046 | 0.761 | +0.0136 | 0.018 | 50.29% |

The max-over-candidates IC p-value for the selected rule was 0.001 in 2016 and 0.755 in 2017. The paired IC difference for gbt_d2 minus basket_reversal20 (4-week blocks) was -0.017 [-0.035, +0.001] in 2016 and +0.016 [-0.005, +0.038] in 2017.

**Interpretation:**
- The pre-declared selection, 20-session reversal, was clearly significant in 2016 but at chance level in 2017.
- Several other candidates (5-session reversal and every learned model) beat chance in 2017. They were not selected in advance, so they are descriptive, not a confirmed result. Even so, the strongest 2017 p-values (0.001-0.002) stay below 0.05 after a Bonferroni adjustment for nine candidates.
- Measuring against correlation peers did not measurably improve on the market-basket version in either year (20-session: 0.0250 vs 0.0261 in 2016; 5-session: 0.0249 vs 0.0224 in 2017).
- Which reversal horizon worked changed between years. A single validation year was therefore an unreliable guide for choosing it; multi-year walk-forward validation is the natural improvement.
- Top-half direction accuracy stayed within 49.8-50.8% throughout.
- All five saved PipelineModels reloaded in the fresh evaluation application and reproduced their 2016 scores (reload check passed). Outputs were copied to `s3://<bucket>/outputs/task3b/t3b-dev-20261108/` with s3-dist-cp.

Hive on Tez analytics (`sql/04_task3b_peers.sql`, `logs/hive.log`):

- **Peer cohesion and stability.** There were 17 quarterly formations (2013 Q4 to 2017 Q4), covering 476-501 stocks with 10 peers each. Mean chosen-peer correlation ranged from 0.52 to 0.70. It peaked in 2015 Q4 and 2016 Q1 (0.70) and fell steadily through 2017 to 0.52. Only 35-58% of a stock's peers carried over from the previous quarter, so correlation peers are unstable stand-ins for industries.
- **2017 watchlist reliability (selected rule).** The analysis split 2017 by quarter and by recent daily-range tercile, with cut points from training data. The top-minus-bottom decile spread was positive in 7 of 12 cells and negative in 5, ranging from -0.68% to +0.35% per week. Top-decile hit rates were 45.9-52.2%. There is no stable subgroup where the rule worked, which is consistent with its near-zero 2017 IC. The rule's top decile leans towards high-range (more volatile) stocks: 313-359 top rows per quarter in the high group, against 88-156 in the low group.

> **Update, 9 November 2026.** The two GBT rows above came from non-deterministic training: a round-robin repartition made GBT split sampling depend on row order. This was fixed in commit `a0cb9e4`. The first deterministic run, `combined-full-01`, gives: gbt_d2 2016 IC 0.0104, 2017 IC 0.0226 (p = 0.001); gbt_d3 2016 IC 0.0133, 2017 IC 0.0150 (p = 0.008); best learned is now gbt_d3. The rule, ridge and logistic results, the selection and the conclusions are unchanged. See docs/combined-pipeline.md.

## References

- Da, Z., Liu, Q. and Schaumburg, E. (2014). A closer look at the short-term return reversal. *Management Science*. Earlier version: FRB New York Staff Report 513 (2011).
- Hameed, A. and Mian, G. M. (2015). Industries and stock return reversals. *Journal of Financial and Quantitative Analysis*, 50(1-2), 89-117.
- Blitz, D., Huij, J., Lansdorp, S. and Verbeek, M. Short-term residual reversal (EFMA 2012 version; check the final journal citation before use).
