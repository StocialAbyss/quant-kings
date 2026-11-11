"""Price-only holding/drift tests with known answers and unavailable outcomes."""
import math
from datetime import date
from pathlib import Path
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession
from price_diagnostics import portfolio_weeks


class PriceDiagnosticTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('price-diagnostic-checks').config('spark.sql.shuffle.partitions','2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):cls.spark.stop()

    def frames(self,missing=False):
        d1,d2,d3=date(2016,1,8),date(2016,1,15),date(2016,1,22)
        audit=self.spark.createDataFrame([('A',d1,d2,None if missing else math.log(1.1)),('B',d1,d2,0.),('A',d2,d3,0.),('B',d2,d3,math.log(1.1))],'Name string, anchor_date date, end_date date, source_log_ratio double')
        forecasts=self.spark.createDataFrame([('A',d1,.9),('B',d1,.1),('A',d2,.9),('B',d2,.1)],'Name string, anchor_date date, score double')
        return audit,forecasts

    def test_drift_and_initial_entry_are_counted(self):
        rows=portfolio_weeks(*self.frames()).orderBy('anchor_date').collect()
        self.assertAlmostEqual(rows[0].gross,.1);self.assertAlmostEqual(rows[0].benchmark_gross,.05)
        self.assertAlmostEqual(rows[0].gross_traded_notional,1.)
        self.assertAlmostEqual(rows[1].gross_traded_notional,0.)
        self.assertAlmostEqual(rows[1].benchmark_traded_notional,1/21.)

    def test_missing_held_outcome_and_following_drift_remain_unknown(self):
        rows=portfolio_weeks(*self.frames(True)).orderBy('anchor_date').collect()
        self.assertIsNone(rows[0].gross);self.assertEqual(rows[0].unpriced_holdings,1)
        self.assertIsNone(rows[0].benchmark_gross)
        self.assertIsNone(rows[1].gross_traded_notional)


if __name__=='__main__':unittest.main()
