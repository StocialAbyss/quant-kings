# Neural convergence follow-up

Registered 12 November 2026 following the user's request to test longer neural-network training. Status: implemented; execution results will be recorded separately. The original [neural comparison](neural-network-comparison.md) is preserved.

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
