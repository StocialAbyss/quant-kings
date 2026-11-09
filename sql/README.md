# Hive

Run 01_stock_inventory.sql as described in docs/first-run.md. It registers the seven-field source and reports raw counts, coverage and duplicate keys. Bounds are lexical source dates; interpret them only after validating YYYY-MM-DD dates.

Add meaningful transformations and query evidence in later stages. Spark SQL does not replace Hive.

04_task3b_peers.sql registers the Task 3B Parquet outputs as Hive tables and runs the reconciliation, peer-stability and test-reliability analytics (Hive on Tez). See docs/task3b-peer-relative.md.

05_task4_downside.sql is the current Task 4: three business questions (watchlist reliability, unusual volume, news conditions) over the combined pipeline's downside frames, scores and GDELT event features (Hive on Tez). See docs/task4-downside.md. 03_task4_analytics.sql belongs to the earlier continuation models and is kept as history.
