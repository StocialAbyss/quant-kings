"""Distributed Task 2 price cleaning, weekly labels and matched event features."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from pyspark.sql import SparkSession, Window, functions as F


def split_of(date):
    year = F.year(date)
    return F.when(year.between(2013, 2015), "train").when(year == 2016, "validation").when(year == 2017, "test")


def clean_frame(raw, config):
    p = raw.withColumnRenamed("date", "date_raw").withColumn("date", F.expr("try_cast(date_raw as date)"))
    for c in ["open", "high", "low", "close", "volume"]:
        p = p.withColumn(c + "_n", F.expr("try_cast(" + c + " as double)"))
    bad_numeric = F.lit(False)
    nonpositive = F.lit(False)
    for c in ["open", "high", "low", "close", "volume"]:
        v = F.col(c + "_n")
        bad_numeric = bad_numeric | v.isNull() | F.isnan(v) | (F.abs(v) == float("inf"))
        if c != "volume":
            nonpositive = nonpositive | (v <= 0)
    counts = p.groupBy("Name", "date_raw").count().withColumnRenamed("count", "key_count")
    p = p.join(counts, ["Name", "date_raw"], "left")
    flags = [
        ("invalid_key", F.col("date").isNull() | F.col("Name").isNull() | (F.trim("Name") == "")),
        ("invalid_numeric", bad_numeric),
        ("nonpositive_price", F.coalesce(nonpositive, F.lit(False))),
        ("inconsistent_ohlc", F.coalesce((F.col("low_n") > F.least("open_n", "close_n", "high_n")) | (F.col("high_n") < F.greatest("open_n", "close_n", "low_n")), F.lit(False))),
        ("invalid_volume", F.coalesce((F.col("volume_n") < 0) | ((F.col("volume_n") % 1) != 0), F.lit(False))),
        ("duplicate_key", F.col("key_count") > 1)]
    p = p.withColumn("reasons", F.filter(F.array(*[F.when(condition, F.lit(name)) for name, condition in flags]), lambda x: x.isNotNull()))
    p = p.withColumn("in_scope", F.coalesce(F.col("date").between(config["scope_start"], config["scope_end"]), F.lit(False)))
    p = p.withColumn("accepted", F.col("in_scope") & (F.size("reasons") == 0))
    clean = p.where("accepted").select("Name", "date", *[F.col(c + "_n").alias(c) for c in ["open", "high", "low", "close", "volume"]])
    # The observed panel calendar retains dates even if one stock's bar is rejected.
    calendar = p.where("in_scope AND date IS NOT NULL").select("date").distinct().withColumn("session_id", F.row_number().over(Window.orderBy("date")))
    return p, clean.join(calendar, "date"), calendar


def historical_features(clean, threshold=0.4):
    w = Window.partitionBy("Name").orderBy("session_id")
    p = clean
    for k in [1, 5, 20, 60]:
        p = p.withColumn("close_lag_" + str(k), F.lag("close", k).over(w)).withColumn("sid_lag_" + str(k), F.lag("session_id", k).over(w))
    p = p.withColumn("history_complete", (F.col("session_id") - F.col("sid_lag_60") == 60))
    p = p.withColumn("overnight_move", F.when(F.col("session_id") - F.col("sid_lag_1") == 1, F.col("open") / F.col("close_lag_1") - 1))
    p = p.withColumn("extreme_overnight", F.abs("overnight_move") > threshold)
    for k in [5, 20, 60]:
        p = p.withColumn("move_" + str(k), F.log(F.col("close") / F.col("close_lag_" + str(k))))
    p = p.withColumn("move_60_skip_5", F.log(F.col("close_lag_5") / F.col("close_lag_60")))
    p = p.withColumn("preceding_volume_20", F.avg("volume").over(w.rowsBetween(-20, -1)))
    p = p.withColumn("log_relative_volume_20", F.when((F.col("volume") > 0) & (F.col("preceding_volume_20") > 0), F.log(F.col("volume") / F.col("preceding_volume_20"))))
    p = p.withColumn("daily_range", (F.col("high") - F.col("low")) / F.col("close"))
    p = p.withColumn("extreme_history_flag", F.max(F.col("extreme_overnight").cast("int")).over(w.rowsBetween(-60, 0)))
    return p.withColumn("history_complete", F.coalesce(F.col("history_complete") & F.col("log_relative_volume_20").isNotNull(), F.lit(False)))


def weekly_anchors(calendar):
    nominal = F.date_sub("date", F.pmod(F.dayofweek("date") - F.lit(6), F.lit(7)))
    a = calendar.withColumn("nominal_friday", nominal).groupBy("nominal_friday").agg(F.min("date").alias("anchor_date"), F.min("session_id").alias("anchor_session_id"))
    w = Window.orderBy("anchor_date")
    return a.withColumn("end_date", F.lead("anchor_date").over(w)).withColumn("end_session_id", F.lead("anchor_session_id").over(w))


def prepare_weekly(clean, calendar, histories, config):
    anchors = weekly_anchors(calendar).withColumn("history_session_id", F.col("anchor_session_id") - 1)
    histories = histories.withColumnRenamed("date", "history_date").withColumnRenamed("session_id", "history_session_id")
    candidates = anchors.crossJoin(clean.select("Name").distinct()).join(histories, ["Name", "history_session_id"], "left")
    candidates = candidates.withColumn("history_complete", F.coalesce("history_complete", F.lit(False)))
    cross_section = Window.partitionBy("anchor_date")
    for name in ["5", "20", "60", "60_skip_5"]:
        candidates = candidates.withColumn("relative_move_" + name, F.col("move_" + name) - F.avg(F.when(F.col("history_complete"), F.col("move_" + name))).over(cross_section))
    candidates = candidates.join(clean.select("Name", F.col("date").alias("anchor_date"), F.col("open").alias("start_open")), ["Name", "anchor_date"], "left")
    candidates = candidates.join(clean.select("Name", F.col("date").alias("end_date"), F.col("open").alias("end_open")), ["Name", "end_date"], "left")
    candidates = candidates.withColumn("source_log_ratio", F.log(F.col("end_open") / F.col("start_open")))
    eligible = F.col("history_complete")
    observed = eligible & F.col("source_log_ratio").isNotNull()
    candidates = candidates.withColumn("basket_expected_stocks", F.sum(eligible.cast("int")).over(cross_section))
    candidates = candidates.withColumn("basket_observed_stocks", F.sum(observed.cast("int")).over(cross_section))
    candidates = candidates.withColumn("basket_log_mean", F.avg(F.when(observed, F.col("source_log_ratio"))).over(cross_section))
    candidates = candidates.withColumn("basket_coverage", F.col("basket_observed_stocks") / F.col("basket_expected_stocks"))
    candidates = candidates.withColumn("target", F.col("source_log_ratio") - F.col("basket_log_mean"))
    candidates = candidates.withColumn("split", split_of(F.col("anchor_date")))
    reason = (F.when(~eligible, "history_warmup_gap_or_missing")
              .when(F.col("source_log_ratio").isNull(), "unavailable_target")
              .when(~F.col("split").eqNullSafe(split_of(F.col("end_date"))), "split_boundary")
              .when((F.col("basket_coverage") < config["basket_minimum_coverage"]) | (F.col("basket_observed_stocks") < config["basket_minimum_stocks"]), "basket_coverage")
              .otherwise("accepted"))
    candidates = candidates.withColumn("preparation_status", reason)
    keys = ["Name", "anchor_date", "end_date", "history_date", "nominal_friday", "anchor_session_id", "end_session_id", "split"]
    diagnostics = ["source_log_ratio", "basket_log_mean", "basket_expected_stocks", "basket_observed_stocks", "basket_coverage", "target", "extreme_history_flag", "preparation_status"]
    return candidates.select(*keys, *config["price_features"], *diagnostics)


def join_events(prices, events):
    b = prices.join(events, prices.anchor_date == events.available_date, "inner")
    return (b.withColumn("move5_x_tone", F.col("relative_move_5") * F.col("tone_7"))
             .withColumn("move60_x_intensity", F.col("relative_move_60_skip_5") * F.col("event_intensity"))
             .withColumn("volume_x_tone", F.col("log_relative_volume_20") * F.col("tone_7")))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument("--config", required=True)
    parser.add_argument("--expected-archives", type=int, required=True)
    parser.add_argument("--summary", required=True)
    args = parser.parse_args()
    config = json.loads(Path(args.config).read_text())
    start = time.monotonic()
    spark = SparkSession.builder.appName("QuantKings-Task2-Features").enableHiveSupport().getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions", "32")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    raw = spark.read.option("header", True).csv("/user/hadoop/quant-kings/raw/prices/all_stocks_5yr.csv")
    audited, clean, calendar = clean_frame(raw, config)
    audited = audited.cache(); clean = clean.cache()
    price_counts = {"raw": audited.count(), "in_scope": audited.where("in_scope").count(), "accepted": clean.count(), "rejected_in_scope": audited.where("in_scope AND NOT accepted").count(), "outside_scope": audited.where("NOT in_scope").count()}
    if price_counts != {"raw": 619040, "in_scope": 605910, "accepted": 605887, "rejected_in_scope": 23, "outside_scope": 13130}:
        raise ValueError("Price counts differ from Task 1: " + str(price_counts))
    clean.write.mode("errorifexists").parquet(args.root + "/cleaned/prices")
    audited.where("in_scope AND NOT accepted").write.mode("errorifexists").parquet(args.root + "/rejected/prices")
    audited.where("NOT in_scope").write.mode("errorifexists").parquet(args.root + "/excluded/prices_outside_scope")
    histories = historical_features(clean, config["extreme_move_review_threshold"]).cache()
    histories.where("extreme_overnight").select("Name", "date", "open", "close_lag_1", "overnight_move").write.mode("errorifexists").parquet(args.root + "/audit/extreme_moves")
    weekly = prepare_weekly(clean, calendar, histories, config).cache()
    weekly.write.mode("errorifexists").parquet(args.root + "/audit/weekly_candidates")
    a = weekly.where("preparation_status = 'accepted'").cache()
    # Read actual Hive tables through Spark's Hive catalogue, not just their paths.
    events = spark.table(args.database + ".event_features")
    archives = spark.table(args.database + ".archive_audit")
    event_counts = archives.agg(F.count("*").alias("archives"), F.sum("raw_rows").alias("raw"), F.sum("accepted_rows").alias("accepted"), F.sum("rejected_rows").alias("rejected")).first().asDict()
    if event_counts["archives"] != args.expected_archives or event_counts["raw"] != event_counts["accepted"] + event_counts["rejected"]:
        raise ValueError("Streaming archive reconciliation failed: " + str(event_counts))
    if args.expected_archives == 731 and event_counts != {"archives": 731, "raw": 144207180, "accepted": 144206491, "rejected": 689}:
        raise ValueError("Full GDELT counts differ from Task 1")
    if spark.table(args.database + ".event_rejected").count() != event_counts["rejected"]:
        raise ValueError("Rejected event count differs")
    b = join_events(a, events).cache()
    a.repartition(6, "split").write.mode("errorifexists").partitionBy("split").parquet(args.root + "/prepared/study_a")
    b.repartition(6, "split").write.mode("errorifexists").partitionBy("split").parquet(args.root + "/prepared/study_b")
    columns = config["price_features"] + config["event_features"] + config["interaction_features"]
    checks = {"study_a_unique_keys": a.count() == a.select("Name", "anchor_date").distinct().count(),
              "study_b_unique_keys": b.count() == b.select("Name", "anchor_date").distinct().count(),
              "features_before_prediction": a.where("history_date >= anchor_date").count() == 0,
              "outcomes_after_prediction": a.where("end_date <= anchor_date").count() == 0,
              "event_availability": b.where("available_date > anchor_date OR datediff(anchor_date,last_archive_date) < 2").count() == 0,
              "basket_targets_centered": a.groupBy("anchor_date").agg(F.abs(F.avg("target")).alias("error")).where("error > 1e-10").count() == 0,
              "study_b_no_null_features": b.where(" OR ".join(c + " IS NULL" for c in columns)).count() == 0}
    checks["full_study_b_has_all_splits"] = args.expected_archives != 731 or {r.split for r in b.select("split").distinct().collect()} == {"train", "validation", "test"}
    if not all(checks.values()):
        raise ValueError("Preparation invariant failed: " + str(checks))
    def sizes(frame):
        return [r.asDict() for r in frame.groupBy("split").agg(F.count("*").alias("rows"), F.countDistinct("anchor_date").alias("weeks"), F.min("anchor_date").alias("first_anchor"), F.max("anchor_date").alias("last_anchor"), F.max("end_date").alias("last_outcome")).orderBy("split").collect()]
    summary = {"completed_utc": datetime.now(timezone.utc).isoformat(), "application_id": spark.sparkContext.applicationId,
               "spark_version": spark.version, "hive_database": args.database, "hive_tables_read_by_spark": True,
               "prices": price_counts, "events": event_counts, "study_a": sizes(a), "study_b": sizes(b),
               "exclusions": [r.asDict() for r in weekly.groupBy("preparation_status").count().collect()],
               "study_a_rows_without_event_coverage": a.count() - b.count(), "checks": checks,
               "extreme_moves_review_only": histories.where("extreme_overnight").count(),
               "elapsed_seconds": time.monotonic() - start, "target": config["target_definition"],
               "learned_preprocessing_fitted": False, "model_training_performed": False}
    Path(args.summary).write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps(summary, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
