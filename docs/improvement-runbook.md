# Rerun the direct-target and enhanced-feature experiment

The experiment uses the fixed [research plan](model-improvement-plan-20261102.md) and `config/improvement-plan.json`. Its source records distinguish model execution from the separate price-diagnostic helper. Existing Task 2/3/4 and 1 November review outputs must remain unchanged. Use a fresh run ID and the actual source/asset versions in `evidence/improvement/launch-20261102.json`.

## Inputs and environment

Use EMR 7.10.0, Hadoop/Hive/Tez/Spark/JupyterHub, one primary and two core m5.xlarge, 30 GiB roots, one 200 GiB gp3 data volume per core at 3,000 IOPS/125 MiB/s, HDFS replication 2, two executors with two cores and 6 GiB each, and disabled dynamic allocation. No task nodes or autoscaling. The primary also receives EMR's default scratch disks; record actual allocation.

The lightweight bootstrap under `scripts/recovery/bootstrap.sh` installs system NumPy 1.26.4 and distribution boto3, enables Session Manager and checks AWS CLI startup. Notebook dependencies are nbformat 5.10.4, nbclient 0.10.2, ipykernel 6.29.5 and user-site python-dateutil 2.8.2. Do not install unpinned pandas system dependencies; the previous review records the AWS CLI failure this caused.

The bucket/configuration is project-specific and contains no credentials. The instance role needs read access to the frozen audit, cleaned-price and saved-control objects and write access to new outputs/evidence prefixes. The model export uses HDFS and direct S3 uploads and does not require S3 DeleteObject.

Stage `scripts/recovery/features.py`, `metrics.py`, `review_models.py`, `review_io.py`, `improve_features.py`, `run_improvement.py`, `execute_improvement.py` and `collect_improvement.py` in one EMR working directory. Place the committed configuration there as `improvement-plan.json`. The exact S3 input names, sizes and ETags are checked before fitting. No new corpus data is acquired; the full GDELT pipeline need not be repeated for this price-only follow-up.

## Model execution

```bash
python3 execute_improvement.py --plan improvement-plan.json \
  --run-id YOUR-NEW-UNIQUE-RUN --source-commit MODEL-SOURCE-COMMIT
python3 collect_improvement.py --plan improvement-plan.json \
  --run-id YOUR-NEW-UNIQUE-RUN --source-commit MODEL-SOURCE-COMMIT
```

The actual exported notebook starts a development Spark application and a separate fresh-reload application. The latter uses the internal phase name `retest` but **does not evaluate 2017**. It only reloads the four new 2016 pipelines and reproduces scores and selective choices over the cutoff-eligible 2016 universe.

Development fits N1-N4 on three forward folds: training through 2013/2014/2015 and validation on 2014/2015/2016. Targets crossing fold boundaries are excluded. There are twelve new fits. The C1/C2 earlier-fold controls require four refits because those old checkpoints were not retained; the final-fold C1/C2 controls load their original saved pipelines. Before comparison, their 2016 predictions must reproduce the old references within 1e-10 on identical observed keys. Control refits are distinguished from the twelve new candidates.

The feature builder preserves the original ranks and computes the enhanced historical block using daily prices no later than 2016. Predictors end at the prior completed session. Classifiers learn relative outperformance directly and map probabilities back to the common continuation labels for accuracy/AUC/Brier comparisons. Unexpected missing/nonfinite enhanced features stop the run instead of silently reducing the cohort.

All six baselines and six model/control variants are evaluated at full coverage and under a fixed 20% selective policy. Selection uses the full cutoff-eligible forecast universe before future outcomes are filtered. The selective result may contain fewer realised labels; excluded/unknown outcome counts remain visible. Full and selective accuracy have different denominators. Selective top-decile precision refers to a decile within that selected observed subset and must not be presented as the same-size full-universe stock shortlist.

Complete final-fold new models and all twelve model/rule reference-score tables are exported under `outputs/improvement/RUN/develop/`. Progress, full weekly metrics, selections, control checks, logs, notebook and reload records are saved under `evidence/improvement/RUN/`. `run_improvement.py --phase retest` performs no fitting and checks all cutoff keys, scores and selected flags.

## Separate source-price and cost diagnostic

After successful development/reload, stage the pinned `price_diagnostics.py` helper and run:

```bash
spark-submit --master yarn --deploy-mode client \
  --num-executors 2 --executor-cores 2 --executor-memory 6g \
  price_diagnostics.py --plan improvement-plan.json \
  --run-id YOUR-NEW-UNIQUE-RUN --source-commit DIAGNOSTIC-SOURCE-COMMIT
```

This is an additional Spark application recorded separately from the notebook's two applications. It uses 2016 only and does not change model selection. A long-only equal-weight top decile is selected from forecast keys available at cutoff, with ticker tie-breaking. The comparison basket is the same cutoff-eligible universe. Previous weights drift by source-price changes before rebalancing; the initial entry is counted. Assumed one-way cost is charged on the absolute stock notional bought plus sold at 0/5/10/25 basis points. It is a first-order fee-sensitivity calculation, not a fully self-financing execution model.

Unknown held/benchmark prices and subsequent unknown drift are retained. The reported summaries use fully priced weeks common to all compared strategies and show the number of such weeks. Conditional source-price summaries must not be described as an all-calendar investment backtest. Dividends, complete corporate-action adjustments, actual costs and historical investability are unverified. The helper deliberately does not compound wealth, calculate a trading Sharpe ratio, or claim verified economic returns.

## Verification and cleanup

Retain successful EMR step IDs, YARN application reports, HDFS health/replication/usage, source/configuration versions, actual EC2/EBS allocation and the exported notebook. Check all four new reload differences and selective mismatches, both original-control comparisons, cohort counts, and original input/output inventories. Only small aggregate metrics may be collected for local report/plot generation. Preserve failures honestly. Terminate the cluster after all evidence is saved and verify every instance and attached volume is gone. The full-project timing/resource benchmark and combined final submission remain separate work.
