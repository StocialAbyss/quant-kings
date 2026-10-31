"""Distributed SHA verification of restored originals; writes a Task 2 checkpoint."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from pyspark.sql import SparkSession, functions as F


def main():
    parser = argparse.ArgumentParser(); parser.add_argument("--summary", required=True)
    args = parser.parse_args(); start = time.monotonic()
    spark = SparkSession.builder.appName("QuantKings-Task2-Restore-Integrity").getOrCreate()
    expected = spark.read.json("/user/hadoop/quant-kings/provenance/raw-manifest.jsonl")
    actual = (spark.read.format("binaryFile").option("recursiveFileLookup", "true").load("/user/hadoop/quant-kings/raw")
              .select(F.regexp_extract("path", r"/raw/(.*)$", 1).alias("relative_path"), F.col("length").alias("actual_bytes"), F.sha2("content", 256).alias("actual_sha256")))
    checked = expected.join(actual, "relative_path", "full")
    failed = checked.where("source_key IS NULL OR actual_bytes IS NULL OR bytes != actual_bytes OR (expected_sha256 IS NOT NULL AND expected_sha256 != actual_sha256)").count()
    count = checked.count()
    summary = {"files": count, "failed_files": failed, "receipt_hashes": expected.where("expected_sha256 IS NOT NULL").count(),
               "application_id": spark.sparkContext.applicationId, "completed_utc": datetime.now(timezone.utc).isoformat(),
               "elapsed_seconds": time.monotonic()-start, "records": [r.asDict() for r in checked.collect()]}
    Path(args.summary).write_text(json.dumps(summary, indent=2, default=str))
    if failed or count != 1045:
        raise ValueError("Restored corpus hash verification failed")
    spark.stop()


if __name__ == "__main__":
    main()
