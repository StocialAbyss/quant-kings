"""New-feature timing, direct-label mapping and selective-universe safeguards."""
from datetime import date,timedelta
from pathlib import Path
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession,functions as F
from pyspark.ml.linalg import Vectors
from improve_features import daily_additions,score_direct,mark_selective
from run_improvement import feature_names


class ImprovementTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('improvement-checks').config('spark.sql.shuffle.partitions','2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):cls.spark.stop()

    def daily(self,spike=False):
        rows=[]
        for name in ['A','B']:
            for i in range(75):
                close=100.+i*(1. if name=='A' else .4)
                if spike and i>65:close*=10
                rows.append((name,date(2015,1,1)+timedelta(days=i),i+1,close-.5,close+1,close-1,close,1000.))
        return self.spark.createDataFrame(rows,'Name string, date date, session_id int, open double, high double, low double, close double, volume double')

    def test_future_price_mutation_cannot_change_earlier_features(self):
        cutoff=date(2015,1,1)+timedelta(days=65)
        a=daily_additions(self.daily()).where(F.col('history_date')<=F.lit(cutoff)).orderBy('Name','history_date').collect()
        b=daily_additions(self.daily(True)).where(F.col('history_date')<=F.lit(cutoff)).orderBy('Name','history_date').collect()
        self.assertEqual(a,b)

    def test_range_and_scale_neutral_values_are_explicit(self):
        frame=self.daily().withColumn('open',F.lit(100.)).withColumn('close',F.lit(100.)).withColumn('high',F.lit(100.)).withColumn('low',F.lit(100.))
        row=daily_additions(frame).where("Name='A'").orderBy(F.desc('history_date')).first()
        self.assertEqual(row.close_location,.5);self.assertEqual(row.sigma_20,0.)
        self.assertTrue(row.neutral_scale);self.assertTrue(row.neutral_range)

    def test_direct_probability_maps_to_both_continuation_directions(self):
        frame=self.spark.createDataFrame([(1.,Vectors.dense([.2,.8])),(-1.,Vectors.dense([.2,.8]))],['past_direction','probability'])
        class Fixed:
            def transform(self,x):return x
        rows=score_direct(Fixed(),frame).orderBy('past_direction').collect()
        self.assertAlmostEqual(rows[0].score,.8);self.assertAlmostEqual(rows[0].prob_cont,.2);self.assertEqual(rows[0].decision,0.)
        self.assertAlmostEqual(rows[1].score,.8);self.assertAlmostEqual(rows[1].prob_cont,.8);self.assertEqual(rows[1].decision,1.)

    def test_selective_choice_precedes_future_availability(self):
        rows=[(str(i),date(2016,1,8),.9-i*.05,i!=0) for i in range(5)]
        frame=self.spark.createDataFrame(rows,'Name string, anchor_date date, score double, outcome_available boolean')
        selected=mark_selective(frame,.2)
        self.assertEqual([x.Name for x in selected.where('selected').collect()],['0'])
        self.assertEqual(selected.where('selected AND outcome_available').count(),0)

    def test_enhanced_whitelist_excludes_targets_and_has_twenty_inputs(self):
        plan={'price_features':['relative_move_5','relative_move_20','relative_move_60','relative_move_60_skip_5','log_relative_volume_20','daily_range']}
        names=feature_names(plan,True)
        self.assertEqual(len(names),20);self.assertEqual(len(set(names)),20)
        for forbidden in ['target','label','up_label','end_open','source_log_ratio','Name']:self.assertNotIn(forbidden,names)


if __name__=='__main__':unittest.main()
