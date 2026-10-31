"""Distributed stock inspection. Preserves parsed source rows; no modelling."""
import argparse
from datetime import datetime, timezone
from functools import reduce
import json

from pyspark.sql import SparkSession, functions as F

SOURCE_COLUMNS = ["date", "open", "high", "low", "close", "volume", "Name"]
PRICES = ["open", "high", "low", "close"]


def audit_frame(raw):
    if raw.columns != SOURCE_COLUMNS:
        raise ValueError("Expected CSV header %r; got %r" % (SOURCE_COLUMNS, raw.columns))
    df = raw.select(*[F.col(c).alias("raw_" + c) for c in SOURCE_COLUMNS],
                    F.input_file_name().alias("source_file"))
    df = df.withColumn("symbol", F.trim("raw_Name"))
    df = df.withColumn("date", F.expr("try_cast(raw_date AS DATE)"))
    for c in PRICES:
        df = df.withColumn(c, F.expr("try_cast(raw_%s AS DOUBLE)" % c))
    df = (df.withColumn("volume", F.expr("try_cast(raw_volume AS BIGINT)"))
          .withColumn("_volume_double", F.expr("try_cast(raw_volume AS DOUBLE)")))

    def finite(c):
        return c.isNotNull() & ~F.isnan(c) & (F.abs(c) != F.lit(float("inf")))

    good_prices = [finite(F.col(c)) & (F.col(c) > 0) for c in PRICES]
    good_volume = (F.col("volume").isNotNull() & finite(F.col("_volume_double"))
                   & (F.col("volume") >= 0)
                   & (F.col("_volume_double") == F.col("volume")))
    inconsistent = reduce(lambda a, b: a & b, good_prices) & (
        (F.col("low") > F.col("high")) | (F.col("open") < F.col("low"))
        | (F.col("open") > F.col("high")) | (F.col("close") < F.col("low"))
        | (F.col("close") > F.col("high")))
    checks = [
        (F.col("date").isNull() | ~F.coalesce(
            F.col("raw_date").rlike(r"^\d{4}-\d{2}-\d{2}$"), F.lit(False)), "invalid_date"),
        (F.col("symbol").isNull() | (F.col("symbol") == ""), "missing_symbol"),
    ]
    checks += [(~ok, "invalid_" + c) for c, ok in zip(PRICES, good_prices)]
    checks += [(~good_volume, "invalid_volume"), (inconsistent, "inconsistent_ohlc")]
    df = df.withColumn("error_reasons", F.concat_ws(
        "|", *[F.when(F.coalesce(condition, F.lit(True)), F.lit(reason))
               for condition, reason in checks]))
    return (df.withColumn("is_valid", F.col("error_reasons") == "")
            .withColumn("warnings", F.when(good_volume & (F.col("volume") == 0),
                                          "zero_volume").otherwise(""))
            .drop("_volume_double"))


def check_paths(spark, source, output):
    Path = spark._jvm.org.apache.hadoop.fs.Path
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    src, dst = Path(source), Path(output)
    src_fs, dst_fs = src.getFileSystem(conf), dst.getFileSystem(conf)
    if not src_fs.exists(src) or not src_fs.getFileStatus(src).isFile():
        raise ValueError("--input must identify one existing CSV file, not a directory/glob.")
    source_uri = src_fs.makeQualified(src).toUri().normalize().toString().rstrip("/")
    output_uri = dst_fs.makeQualified(dst).toUri().normalize().toString().rstrip("/")
    if source_uri == output_uri or source_uri.startswith(output_uri + "/"):
        raise ValueError("Output must not contain or replace the source.")
    if dst_fs.exists(dst):
        raise FileExistsError("Output exists; choose a fresh run directory: " + output)
    return src_fs.getFileStatus(src).getLen()


def run(spark, source, output):
    size_bytes = check_paths(spark, source, output)
    raw = (spark.read.option("header", True).option("inferSchema", False)
           .option("mode", "FAILFAST").csv(source))
    audit = audit_frame(raw).cache()
    try:
        totals = audit.agg(
            F.count("*").alias("raw_parsed_rows"),
            F.sum(F.col("is_valid").cast("long")).alias("valid_value_rows"),
            F.sum((~F.col("is_valid")).cast("long")).alias("invalid_value_rows"),
            F.sum((F.col("warnings") != "").cast("long")).alias("warning_rows"),
        ).first().asDict()
        if totals["raw_parsed_rows"] == 0:
            raise ValueError("CSV has no data rows.")
        keyed = audit.filter(F.col("date").isNotNull() & F.col("symbol").isNotNull()
                             & (F.col("symbol") != ""))
        raw_cols = ["raw_" + c for c in SOURCE_COLUMNS]
        duplicates = (keyed.groupBy("symbol", "date").agg(
            F.count("*").alias("row_count"),
            F.countDistinct(F.struct(*raw_cols)).alias("distinct_records"),
        ).filter(F.col("row_count") > 1))
        exact = audit.groupBy(*raw_cols).count().filter(F.col("count") > 1)
        dup_totals = duplicates.agg(
            F.count("*").alias("duplicate_key_groups"),
            F.coalesce(F.sum(F.col("row_count") - 1), F.lit(0))
             .alias("duplicate_key_excess_rows"),
            F.coalesce(F.sum((F.col("distinct_records") > 1).cast("long")), F.lit(0))
             .alias("conflicting_key_groups"),
        ).first().asDict()
        exact_total = exact.agg(F.coalesce(
            F.sum(F.col("count") - 1), F.lit(0)
        ).alias("exact_duplicate_excess_rows")).first().asDict()
        summary = {
            **totals, **dup_totals, **exact_total,
            "input": source, "input_bytes": size_bytes, "output": output,
            "spark_version": spark.version,
            "spark_application_id": spark.sparkContext.applicationId,
            "created_at_utc": datetime.now(timezone.utc).isoformat(),
            "scope": "Parsed-row inspection only; no cleaning, labels or model results.",
        }
        audit.write.mode("errorifexists").parquet(output + "/audit_records")
        duplicates.write.mode("errorifexists").parquet(output + "/duplicate_keys")
        exact.write.mode("errorifexists").parquet(output + "/exact_duplicate_groups")
        (audit.groupBy("symbol").agg(
            F.count("*").alias("row_count"), F.min("date").alias("first_date"),
            F.max("date").alias("last_date"),
            F.sum((~F.col("is_valid")).cast("long")).alias("invalid_value_rows"),
        ).write.mode("errorifexists").option("header", True).csv(output + "/by_symbol"))
        (audit.groupBy(F.year("date").alias("year")).agg(
            F.count("*").alias("row_count"), F.countDistinct("symbol").alias("distinct_symbols"),
        ).write.mode("errorifexists").option("header", True).csv(output + "/by_year"))
        (spark.read.json(spark.sparkContext.parallelize([json.dumps(summary)]))
         .write.mode("errorifexists").json(output + "/summary"))
        print(json.dumps(summary, sort_keys=True))
        return summary
    finally:
        audit.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="One supplied stock CSV, usually in HDFS.")
    parser.add_argument("--output", required=True, help="New audit run directory; never overwritten.")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("StockVolatility-InspectStocks").getOrCreate()
    try:
        run(spark, args.input, args.output.rstrip("/"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
