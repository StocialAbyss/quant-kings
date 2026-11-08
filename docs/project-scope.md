# Active implementation: Tasks 2-4 executed

Task 2 preparation and Task 3 training/evaluation have completed on daryl. Use [the pipeline specification](task2-pipeline.md), [frozen model plan](task3-evaluation-plan.md), [Task 3 results](task3-execution-20261101.md), config/project.json and config/task3-plan.json as the active definitions/evidence. The GDELT augmentation reduced held-out ranking quality in this fixed experiment; no test-based retuning was performed. [Task 4 analytics](task4-execution-20261101.md) are now completed without retraining or model selection. The final combined benchmark/submission remain pending. The discussions below are historical proposals and do not override the active specification.

---

# Scope status: new direction proposed for team discussion

**31 October 2026:** A replacement direction is proposed: conditional momentum/reversal and next-week stock performance relative to an internal basket. See [the full proposal](project-direction-proposal-20261031.md) and [project guideline](../projectguideline.md).

Team agreement is pending. Task 2 remains paused. Confirm the target, basket, prediction cutoff, horizon, metrics and output-weight rule before implementation. `config/project.json` still records the earlier volatility design; it does not define the proposed new target.

The earlier scope below is retained for history and must not be treated as an approved implementation plan while the team is deciding.

---

# Previous scope: volatility forecasting

## Corpus versus modelling scope
Task 1 includes all four supplied sources: prices, GDELT Events, SEC EDGAR and Wikinews. See docs/task1-corpus.md. Later modelling uses selected stock/GDELT features.

## Revised weekly prediction
Predict before Friday's market opening using only information available before that cutoff. Let O(t) be Friday's opening price and r(t+k)=ln(O(t+k)/O(t+k-1)) for k=1,...,5, with indices advancing by trading sessions. The target is sample standard deviation (ddof=1) of these five opening-price ratios, without annualisation. Holidays may shift the endpoint beyond the next calendar Friday. Stock daily price/volume features end at the preceding completed session.

Require consecutive market sessions. Establish a calendar and investigate gaps before using row-offset windows. Do not bridge missing sessions or fill future targets. Historical features: past price changes, 5/20-session volatility, OHLC range and relative volume. Ticker/date are keys, not predictive features.

Baseline: the most recent completed five-trading-interval opening-price volatility available before prediction, using the same units as the target. Initial models: linear regression and random forest. Primary metric: MAE; supporting metrics: RMSE and mean signed error.

## Two studies
A: price-only forecasting across eligible training (2013–2015), validation (2016), and test (2017) observations.

B: separately trained matched price-only versus event-augmented models within the supplied GDELT overlap (brief: July 2015–June 2017). Both models must use identical eligible training/validation/test keys and comparable tuning budgets. Do not compare different training histories and attribute the difference solely to events.

Training/validation targets must finish within their own split. Fit learned preprocessing only on training data. Select settings on validation, freeze, then evaluate test data without tuning from test results.

Establish GDELT information-availability times, not just event occurrence or filename dates. Missing archives are missing coverage, not zero events. Use supported broad event context before considering company-specific matching. Shared daily signals do not create independent event histories for each stock.

Report source-price diagnostics, not economic returns or historical investability.

## Next decisions
- Obtain exact input versions and assessed workload/runtime/storage settings.
- Resolve duplicate keys and define missing/invalid-record handling.
- Check zero volume and suspicious jumps without automatically deleting genuine extremes.
- Agree on the session calendar, event categories and availability lag.
- Clarify required output weights and conflicting appendix lettering with the lecturer.
- Complete meaningful Hadoop Streaming, Hive, PySpark and Spark ML stages.
- Benchmark development/full profiles with genuine input growth and median of three runs.
- Demonstrate the saved PipelineModel reproduces predictions in a fresh session.
- Export the actual final EMR notebook.

This is a design specification, not evidence of completed analysis.
