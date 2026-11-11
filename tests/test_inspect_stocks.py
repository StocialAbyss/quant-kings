"""Synthetic integration checks, not project-data evidence."""
import csv
from pathlib import Path
import sys
import tempfile
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from inspect_stocks import SOURCE_COLUMNS, audit_frame, run
from pyspark.sql import SparkSession


class InspectorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("inspector-tests")
                     .config("spark.ui.enabled", "false")
                     .config("spark.sql.shuffle.partitions", "2").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_preserves_rows_and_distinguishes_conflicts(self):
        rows = [
            ["2015-01-02", "10", "12", "9", "10", "100", "A"],
            ["2015-01-02", "10", "12", "9", "10", "100", "A"],
            ["2015-01-02", "10", "12", "9", "11", "100", "A"],
            ["bad-date", "10", "12", "9", "10", "100", "B"],
            ["2015-01-05", "NaN", "12", "9", "10", "100", "B"],
            ["2015-01-06", "10", "12", "9", "10", "0", "B"],
            ["2015-01-07", "10", "12", "9", "10", "-1", "C"],
            ["2015-01-08", "10", "12", "9", "99", "100", "D"],
        ]
        with tempfile.TemporaryDirectory() as folder:
            source, output = Path(folder) / "stocks.csv", Path(folder) / "audit"
            with source.open("w", newline="", encoding="utf-8") as handle:
                writer = csv.writer(handle)
                writer.writerow(SOURCE_COLUMNS)
                writer.writerows(rows)
            result = run(self.spark, source.as_uri(), output.as_uri())
            expected = {
                "raw_parsed_rows": 8, "valid_value_rows": 4, "invalid_value_rows": 4,
                "warning_rows": 1, "duplicate_key_groups": 1, "duplicate_key_excess_rows": 2,
                "conflicting_key_groups": 1, "exact_duplicate_excess_rows": 1,
            }
            for key, value in expected.items():
                self.assertEqual(result[key], value, key)
            self.assertEqual(self.spark.read.parquet(
                output.as_uri() + "/audit_records").count(), len(rows))
            self.assertEqual(self.spark.read.json(
                output.as_uri() + "/summary").first()["raw_parsed_rows"], 8)
            with self.assertRaises(FileExistsError):
                run(self.spark, source.as_uri(), output.as_uri())

    def test_rejects_unexpected_header(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "wrong.csv"
            source.write_text("ticker,close\nA,10\n", encoding="utf-8")
            raw = self.spark.read.option("header", True).csv(source.as_uri())
            with self.assertRaisesRegex(ValueError, "Expected CSV header"):
                audit_frame(raw)


if __name__ == "__main__":
    unittest.main()
