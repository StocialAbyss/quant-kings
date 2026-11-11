"""Exact target paths, censoring, matured features and tie-aware risk metrics."""
from datetime import date,timedelta
from pathlib import Path
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession,functions as F
from downside_features import forward_labels,historical_features,training
from downside_metrics import rank_metrics,alerts
from run_downside import choose


class DownsideTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('downside-tests').config('spark.sql.shuffle.partitions','2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def prices(self,n=120,drop=None,missing=None,mutation_after=None):
        rows=[]
        for i in range(n):
            if i==missing:
                continue
            close=95. if i==drop else 100.
            if mutation_after is not None and i>mutation_after:
                close=50.
            rows.append(('A',date(2014,1,1)+timedelta(days=i),i+1,100.,max(101.,close),min(94.,close),close,1000.))
        return self.spark.createDataFrame(rows,'Name string,date date,session_id int,open double,high double,low double,close double,volume double')

    def test_event_is_any_close_within_horizon_not_terminal_or_intraday_low(self):
        row=forward_labels(self.prices(drop=10)).where("anchor_date='2014-01-01'").first()
        self.assertTrue(row.label_complete);self.assertEqual(row.downside_label,1.)
        self.assertEqual(row.label_end_date,date(2014,1,20))
        safe=forward_labels(self.prices()).where("anchor_date='2014-01-01'").first()
        self.assertEqual(safe.downside_label,0.)  # lows below 95 do not define the closing-price label

    def test_incomplete_future_and_gaps_are_never_safe_labels(self):
        incomplete=forward_labels(self.prices(n=19,drop=5)).orderBy('anchor_date').first()
        self.assertFalse(incomplete.label_complete);self.assertIsNone(incomplete.downside_label)
        gap=forward_labels(self.prices(n=30,missing=10)).orderBy('anchor_date').first()
        self.assertFalse(gap.label_complete);self.assertIsNone(gap.downside_label)

    def test_future_mutations_do_not_change_matured_history_features(self):
        cutoff=date(2014,1,1)+timedelta(days=90)
        a=historical_features(self.prices()).where(F.col('history_date')<=F.lit(cutoff)).orderBy('history_date').collect()
        b=historical_features(self.prices(mutation_after=90)).where(F.col('history_date')<=F.lit(cutoff)).orderBy('history_date').collect()
        self.assertEqual(a,b)
        last=a[-1]
        self.assertEqual(last.history_event_frequency_60,0.)
        self.assertLessEqual(last.latest_maturity_date,last.history_date)

    def test_training_purges_labels_crossing_year_boundary(self):
        frame=self.spark.createDataFrame([(date(2014,12,1),date(2014,12,30),True),(date(2014,12,15),date(2015,1,15),True)],'anchor_date date,label_end_date date,label_complete boolean')
        self.assertEqual(training(frame,2015).count(),1)

    def test_average_precision_and_auc_handle_ties_exactly(self):
        frame=self.spark.createDataFrame([(.9,1.),(.8,0.),(.7,1.),(.6,0.)],['risk_score','downside_label'])
        r=rank_metrics(frame).first()
        self.assertAlmostEqual(r.average_precision,5/6);self.assertAlmostEqual(r.roc_auc,.75)
        tied=rank_metrics(frame.withColumn('risk_score',F.lit(.5))).first()
        self.assertEqual(tied.average_precision,.5);self.assertEqual(tied.roc_auc,.5)
        absent=rank_metrics(frame.withColumn('downside_label',F.lit(0.))).first()
        self.assertIsNone(absent.average_precision);self.assertIsNone(absent.roc_auc)

    def test_alerts_precede_outcomes_and_selection_ignores_2016(self):
        frame=self.spark.createDataFrame([('A',date(2016,1,1),.9,False),('B',date(2016,1,1),.8,True)],'Name string,anchor_date date,risk_score double,complete boolean')
        marked=alerts(frame,.1)
        self.assertEqual([r.Name for r in marked.where('alert').collect()],['A'])
        self.assertEqual(marked.where('alert and complete').count(),0)
        rows=[{'id':i,'year':y,'metrics':{'mean_weekly_ap':v,'recall_at_alert_budget':.2}} for i,y,v in [('a',2014,.4),('a',2015,.4),('a',2016,0.),('b',2014,.3),('b',2015,.3),('b',2016,1.)]]
        self.assertEqual(choose(rows,['a','b']),'a')


if __name__=='__main__':
    unittest.main()
