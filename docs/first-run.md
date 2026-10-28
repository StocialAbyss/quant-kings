# First run: stock inspection
## Prepare
Clone the repository and select your own member branch. Obtain the exact issued stock CSV separately. Use the lab's EMR configuration with Hadoop, Hive and Spark; record versions and cluster settings. The assessed run requires the lecturer-issued three-node setup.

## Copy files from Windows
From the repository root in PowerShell, replace the placeholders with your real paths/hostname:
~~~powershell
scp -i "C:\path\labsuser.pem" "C:\path\all_stocks_5yr.csv" hadoop@YOUR_PRIMARY_DNS:all_stocks_5yr.csv
scp -i "C:\path\labsuser.pem" ".\scripts\inspect_stocks.py" hadoop@YOUR_PRIMARY_DNS:inspect_stocks.py
ssh -i "C:\path\labsuser.pem" hadoop@YOUR_PRIMARY_DNS
~~~

In the remote SSH terminal:
~~~bash
sha256sum all_stocks_5yr.csv
wc -c all_stocks_5yr.csv
hadoop fs -mkdir -p /user/hadoop/stock_volatility/raw/stocks
hadoop fs -put all_stocks_5yr.csv /user/hadoop/stock_volatility/raw/stocks/
hadoop fs -cat /user/hadoop/stock_volatility/raw/stocks/all_stocks_5yr.csv | sha256sum
~~~
Record matching hashes, acquisition timestamp, byte size and source reference. If the HDFS input exists, verify it rather than overwriting it.

## Execute
~~~bash
spark-submit --master yarn --deploy-mode client inspect_stocks.py --input hdfs:///user/hadoop/stock_volatility/raw/stocks/all_stocks_5yr.csv --output hdfs:///user/hadoop/stock_volatility/audit/run-001
hadoop fs -cat /user/hadoop/stock_volatility/audit/run-001/summary/part-*.json
hadoop fs -ls /user/hadoop/stock_volatility/audit/run-001/
~~~
Choose a fresh output directory for every run, including after an incomplete run. Existing output directories are refused.

Outputs: audit_records, duplicate_keys, exact_duplicate_groups, by_symbol, by_year, summary. Spark writes directories of part files, not a single CSV. Keep full Parquet audits outside Git; retain small summaries and run records in evidence/.

## Hive
Copy sql/01_stock_inventory.sql to the primary node, then:
~~~bash
hive --hivevar stock_location=/user/hadoop/stock_volatility/raw/stocks -f 01_stock_inventory.sql
~~~
The location must contain only the source CSV. CREATE IF NOT EXISTS does not update an existing table's LOCATION. Record query IDs and actual results.

## Next milestone
Review invalid values, conflicting keys, zero volume and calendar coverage. Agree on cleaning rules, then implement historical features, five-day labels and the baseline.

## Synthetic checks
GitHub Actions uses Linux, Python 3.11, Java 17 and PySpark 3.5.6. On a compatible development machine:
~~~bash
python -m unittest discover -s tests -v
~~~
Do not install another Spark package over EMR's bundled one. Synthetic checks and local timings do not replace an assessed EMR run. Preserve evidence and terminate the cluster after use.
