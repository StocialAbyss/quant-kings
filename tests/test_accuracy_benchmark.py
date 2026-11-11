"""Complete-cutoff ensembles, fixed seed choice and deterministic tie resolution."""
from datetime import date
from pathlib import Path
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession
from accuracy_tools import mean_forecast,selection_options


class AccuracyBenchmarkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('accuracy-benchmark-tests').config('spark.sql.shuffle.partitions','2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frames(self):
        universe=self.spark.createDataFrame([('A',date(2016,1,8),False),('B',date(2016,1,8),True)],'Name string,anchor_date date,label_complete boolean')
        members=[self.spark.createDataFrame([('A',date(2016,1,8),a),('B',date(2016,1,8),b)],'Name string,anchor_date date,risk_score double') for a,b in [(.2,.8),(.4,.6),(.6,.4)]]
        return universe,members

    def test_mean_forecast_keeps_unavailable_outcomes(self):
        universe,members=self.frames()
        rows=mean_forecast(universe,members).orderBy('Name').collect()
        self.assertEqual(len(rows),2)
        self.assertEqual(rows[0].risk_score,.4);self.assertFalse(rows[0].label_complete)
        self.assertEqual(rows[1].probability_event,.6)
        reversed_rows=mean_forecast(universe,list(reversed(members))).orderBy('Name').collect()
        self.assertEqual(rows,reversed_rows)

    def test_missing_member_keys_are_rejected(self):
        universe,members=self.frames()
        members[1]=members[1].where("Name='A'")
        with self.assertRaises(ValueError):
            mean_forecast(universe,members)

    def test_duplicate_member_keys_are_rejected(self):
        universe,members=self.frames()
        members[0]=members[0].unionByName(members[0].where("Name='A'"))
        with self.assertRaises(ValueError):
            mean_forecast(universe,members)

    def test_selection_does_not_choose_the_luckiest_seed(self):
        self.assertEqual(selection_options(['D1']),['D1_seed1234','D1_mean3'])
        with self.assertRaises(ValueError):
            universe,members=self.frames()
            mean_forecast(universe,members[:2])


if __name__=='__main__':
    unittest.main()
