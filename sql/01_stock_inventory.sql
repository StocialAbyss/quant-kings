CREATE DATABASE IF NOT EXISTS stock_volatility;
USE stock_volatility;

CREATE EXTERNAL TABLE IF NOT EXISTS raw_stocks (
    source_date STRING, source_open STRING, source_high STRING, source_low STRING,
    source_close STRING, source_volume STRING, source_symbol STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '${hivevar:stock_location}'
TBLPROPERTIES ('skip.header.line.count'='1');

SELECT COUNT(*) AS raw_rows FROM raw_stocks;

SELECT source_symbol, COUNT(*) AS row_count,
       MIN(source_date) AS first_source_date, MAX(source_date) AS last_source_date
FROM raw_stocks GROUP BY source_symbol ORDER BY source_symbol;

SELECT source_symbol, source_date, COUNT(*) AS row_count
FROM raw_stocks GROUP BY source_symbol, source_date
HAVING COUNT(*) > 1 ORDER BY source_symbol, source_date;
