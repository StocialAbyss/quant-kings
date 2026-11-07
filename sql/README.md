# Hive

Run 01_stock_inventory.sql as described in docs/first-run.md. It registers the seven-field source and reports raw counts, coverage and duplicate keys. Bounds are lexical source dates; interpret them only after validating YYYY-MM-DD dates.

Add meaningful transformations and query evidence in later stages. Spark SQL does not replace Hive.

04_task3b_peers.sql registers the Task 3B Parquet outputs as Hive tables and runs the reconciliation, peer-stability and test-reliability analytics (Hive on Tez). See docs/task3b-peer-relative.md.
