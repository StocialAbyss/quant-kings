"""Known path values, decomposition, timing and gap safety for F002-F006."""
from datetime import date,timedelta
from pathlib import Path
import math
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession,functions as F
from batch_features import additions,REGISTRY


class BatchFeatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('batch-feature-tests').config('spark.sql.shuffle.partitions','2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def frame(self, gap=False, future=False, flat=False):
        rows=[]
        for i in range(80):
            if gap and i==50:
                continue
            close=100. if flat else 100.*math.exp(.01*i)
            if future and i>65:
                close*=10
            opening=close if flat else close/math.exp(.004)
            rows.append(('A',date(2015,1,1)+timedelta(days=i),i+1,opening,close if flat else close+2,close if flat else opening-2,close,2000. if i>=75 else 1000.))
        return self.spark.createDataFrame(rows,'Name string,date date,session_id int,open double,high double,low double,close double,volume double')

    def test_known_path_and_day_night_decomposition(self):
        row=additions(self.frame()).orderBy(F.desc('history_date')).first()
        self.assertAlmostEqual(row.path_efficiency_20,1.)
        self.assertAlmostEqual(row.overnight_log_move_20,.12)
        self.assertAlmostEqual(row.intraday_log_move_20,.08)
        self.assertAlmostEqual(row.overnight_log_move_20+row.intraday_log_move_20,.20)
        self.assertAlmostEqual(row.log_volume_persistence_5_20,math.log(2000/1250))
        low=100*math.exp(.20)/math.exp(.004)-2
        high=100*math.exp(.79)+2
        self.assertAlmostEqual(row.range_position_60,(100*math.exp(.79)-low)/(high-low))

    def test_flat_path_and_zero_range_are_explicit(self):
        row=additions(self.frame(flat=True)).orderBy(F.desc('history_date')).first()
        self.assertEqual(row.path_efficiency_20,0.)
        self.assertEqual(row.overnight_log_move_20,0.)
        self.assertEqual(row.intraday_log_move_20,0.)
        self.assertEqual(row.range_position_60,.5)

    def test_gap_is_not_bridged(self):
        frame=additions(self.frame(gap=True)).where(F.col('history_date')==F.lit(date(2015,3,2)))
        row=frame.first()
        for item in REGISTRY:
            self.assertIsNone(row[item['feature']])

    def test_future_mutation_leaves_past_features_unchanged(self):
        cutoff=date(2015,1,1)+timedelta(days=65)
        a=additions(self.frame()).where(F.col('history_date')<=F.lit(cutoff)).orderBy('history_date').collect()
        b=additions(self.frame(future=True)).where(F.col('history_date')<=F.lit(cutoff)).orderBy('history_date').collect()
        self.assertEqual(a,b)


if __name__=='__main__':
    unittest.main()
