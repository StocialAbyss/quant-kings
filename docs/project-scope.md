# Scope and evaluation

Predict after stock close on date t. Define r(t+k)=ln(close(t+k)/close(t+k-1)) for k=1,...,5. The regression target is the sample standard deviation (ddof=1) of these five daily source-price ratios, without annualisation.

Require consecutive market sessions. Establish a calendar and investigate gaps before using row-offset windows. Do not bridge missing sessions or fill future targets. Historical features: past price changes, 5/20-session volatility, OHLC range and relative volume. Ticker/date are keys, not predictive features.

Baseline: historical 20-session volatility. Initial models: linear regression and random forest. Primary metric: MAE; supporting metrics: RMSE and mean signed error.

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
