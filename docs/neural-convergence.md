# Neural convergence follow-up

Registered 12 November 2026 following the user's request to test longer neural-network training. Status: completed; independently verified results are recorded below. The original [neural comparison](neural-network-comparison.md) is preserved.

## Fixed experiment

Keep the original eight price features, training-only centred StandardScaler, [8,8,2] architecture, seeds 1234/2026/3407, L-BFGS, tolerance 1e-6 and block size 128. Reuse all three saved 100-iteration models and the saved eight-feature logistic control. Fit exactly six new models from scratch: 300 and 500 iterations for each seed. Do not warm-start from 100 iterations because that would change the optimisation trajectory. Keep the original frozen risk-only benchmark.

Train on the same 64,528 complete 2013-2015 outcomes, purged so no training outcome crosses into 2016. Preserve exact input inventories and forecast cohorts. Record the entire training objective history, actual iterations, cap hits, fit seconds and model weights. Hitting the cap does not establish convergence or underfitting.

For each budget, average the three seed probabilities using the original exact key checks and rounding. Select among E100/E300/E500 by 2016 mean weekly AP, then lower Brier, higher recall, lower iteration budget. Include E100 so longer training can lose. Freeze selection in a saved artifact before reading the 2017 frame. Compare the fixed selection with original E100, matched logistic, frozen risk-only and historical frequency in 2017. Keep the 10% primary and 15% optional alert budgets unchanged.

Training loss can improve while validation AP deteriorates. That is evidence that further optimisation did not improve validation ranking; it is not a reason to expand the network automatically. This is a follow-up after prior validation/test exposure. All 2017 results and paired block intervals remain exploratory. No default model, features, architecture, solver or alert threshold changes automatically. Smaller networks, feature transformations and feature subsets are separate future experiments.

## Run and verify

Use [config/neural-convergence-plan.json](../config/neural-convergence-plan.json). In a fresh reference EMR session, flatten these files from scripts/recovery into one working directory:

- convergence_io.py, downside_convergence.py, run_downside_convergence.py, execute_downside_convergence.py and collect_downside_convergence.py.
- Existing neural_io.py, downside_neural.py, downside_features.py, downside_metrics.py, downside_refinement.py, run_downside.py, review_io.py and metrics.py.

Use the existing scripts/pipeline/bootstrap.sh and the original reference resource configuration. Provide a separate private-runtime.json with the original runtime fields plus baseline_models (original LR8 and three N8 model URIs) and baseline_references (their original 2016 score references). Include all baseline model/reference inventories in input_sets. Do not commit private infrastructure metadata.

Register the notebook kernel with /opt/qk-nb/bin/python -m ipykernel install --user --name python3. Run:

```bash
/opt/qk-nb/bin/python execute_downside_convergence.py \
  --plan neural-convergence-plan.json --runtime private-runtime.json \
  --run-id <new-run-id> --source-commit <exact-commit>
python3 collect_downside_convergence.py \
  --plan neural-convergence-plan.json --runtime private-runtime.json \
  --run-id <same-run-id> --source-commit <same-commit>
```

The executor genuinely runs a notebook containing development and fresh-application reload phases. All saved pipelines/ensembles must reproduce complete forecast keys, probabilities within 1e-10 and alert decisions. The collector verifies successful YARN applications, HDFS health and complete paginated output inventory. Original baseline validation forecasts must reproduce before fitting. Outputs use a new downside-convergence namespace and run ID.

Use a single automatically terminating cluster, with termination on step failure. Preserve notebook outputs/logs even on failure, reconcile exports, and verify instance/volume cleanup. Report aggregate results separately from the original comparison and completed full-project runtime benchmark.

## Validation

The added tests check fixed protocol rejection, complete seed/budget coverage, validation-only selection (including retaining E100), duplicate/missing candidate rejection, unchanged architecture/preprocessing and actual Spark model save/reload. Existing CI also compiles all scripts and runs the complete test suite.

## Executed results — 12 November 2026

**Increasing the iteration budget did not improve validation performance.** The registered selection retained E100, the original three-seed ensemble, before reading the 2017 frame. No default model was changed.

### Validation (2016)

| Model | Weekly AP | Brier (lower is better) | Precision | Recall |
| --- | ---: | ---: | ---: | ---: |
| Frozen risk-only | 0.40938 | 0.20828 | 44.94% | 15.12% |
| Matched logistic | 0.40784 | 0.21165 | 44.75% | 15.05% |
| Neural 100 iterations | 0.39235 | 0.21366 | 43.81% | 14.72% |
| Neural 300 iterations | 0.39226 | 0.21384 | 43.52% | 14.62% |
| Neural 500 iterations | 0.39158 | 0.21388 | 43.65% | 14.66% |

All three budgets use 24,212 realised outcomes, 7,283 events and 49 evaluated weeks. Selection was based on weekly AP, not ordinary accuracy or training loss. At five decimal places, the 300-iteration AP is nearly unchanged; the 500-iteration AP is slightly lower. Neither longer budget improved Brier, precision or recall relative to E100 in this run.

Mean final training objective across the three seeds decreased from 0.58142 at 100 iterations to 0.58025 at 300 and 0.58009 at 500. Better training fit did not translate into better validation ranking. All six new fits reached their registered iteration caps; this study does not establish convergence.

### Fixed exploratory assessment (2017)

Because E100 was retained, the original result reproduced exactly: weekly AP **0.34194**, precision **42.14%**, recall **20.36%**, alert accuracy **77.53%** and Brier **0.16259** at the primary 10% alert budget. Matched logistic remained ahead on point AP (**0.34967**); risk-only remained the benchmark (**0.31303**). The optional 15% watchlist is unchanged.

The 300- and 500-iteration ensembles were not evaluated on 2017, because they lost validation selection. Do not use this assessment to choose a different iteration budget. Further comparisons remain exploratory after prior validation/test exposure.

### Verification and continuation

The source commit `0e51d2a059e09633c8d7a0a4b65bbec05fcb6834` passed [all 170 CI tests](https://github.com/StocialAbyss/quant-kings/actions/runs/43220274707). Independent verification passed **224 aggregate checks**, including training cohort, seed/budget coverage, selection timing, confusion-count arithmetic and weekly summaries. All **24 fresh-application reload comparisons** passed for all 11 pipelines and three ensembles. The four reused baseline validation forecasts and frozen risk forecasts reproduced.

Both YARN applications succeeded, HDFS was healthy with replication 2, and all **306 output objects / 12,567,282 logical bytes** reconciled with HDFS and the complete export inventory. The genuine notebook executed all three code cells without errors. Development took **5.19 minutes** and fresh reload **2.43 minutes**; these isolated experiment timings do not replace the assessed full-project runtime benchmark.

Read [aggregate results](../evidence/neural-convergence/summary.json), [independent checks](../evidence/neural-convergence/aggregate-verification.json) and the [reusable notebook](../notebooks/Downside_Neural_Convergence.ipynb). Original executed outputs, model pipelines and operational records remain in the private experiment evidence. The reusable notebook has outputs cleared and requires a new run ID and private runtime.

Keep the existing benchmark and original neural result. More iterations alone have not earned adoption. A smaller network is a separate possible next experiment; agree its validation-only protocol before fitting, and preserve this negative result.

Cleanup verified after completion: the experiment cluster terminated normally, all three tracked EC2 instances terminated, and none of the seven tracked EBS volumes remained. See [execution checks](../evidence/neural-convergence/checks.json).
