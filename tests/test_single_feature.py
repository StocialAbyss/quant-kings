"""Known-path values, gap safety and future mutation checks for F001."""
from datetime import date, timedelta
from pathlib import Path
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession, functions as F
from single_feature import consistency, FEATURE


class SingleFeatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master('local[2]').appName('single-feature-tests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frame(self, values, missing=None):
        rows = [('A', date(2015,1,1)+timedelta(days=i), i+1, float(v)) for i,v in enumerate(values) if i != missing]
        return self.spark.createDataFrame(rows, 'Name string, date date, session_id int, close double')

    def test_known_trends_and_flat_days(self):
        for values, expected in [(list(range(100,125)), 1.), (list(range(125,100,-1)), 0.), ([100]*25, 0.), ([100,101]*13, .5)]:
            row = consistency(self.frame(values)).orderBy(F.desc('history_date')).first()
            self.assertEqual(row[FEATURE], expected)

    def test_warmup_requires_twenty_valid_changes(self):
        self.assertIsNone(consistency(self.frame(range(100,120))).orderBy(F.desc('history_date')).first()[FEATURE])

    def test_missing_session_is_not_bridged(self):
        row = consistency(self.frame(range(100,125), missing=10)).orderBy(F.desc('history_date')).first()
        self.assertIsNone(row[FEATURE])

    def test_future_prices_do_not_change_history(self):
        values = list(range(100,130))
        changed = values[:23]+[1000]*7
        cutoff = date(2015,1,23)
        a = consistency(self.frame(values)).where(F.col('history_date') <= F.lit(cutoff)).orderBy('history_date').collect()
        b = consistency(self.frame(changed)).where(F.col('history_date') <= F.lit(cutoff)).orderBy('history_date').collect()
        self.assertEqual(a,b)


if __name__ == '__main__':
    unittest.main()
