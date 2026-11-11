"""Training-window boundaries, maturity purging and early-only policy selection."""
from datetime import date
from pathlib import Path
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession
from downside_windows import BASELINE,WINDOWS,lower_boundary,window_training,select_window


class WindowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('window-tests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):cls.spark.stop()

    def test_calendar_boundaries_are_registered_and_not_approximate_day_counts(self):
        self.assertEqual(lower_boundary(2015,6),date(2014,7,1))
        self.assertEqual(lower_boundary(2015,12),date(2014,1,1))
        self.assertEqual(lower_boundary(2015,24),date(2013,1,1))
        self.assertIsNone(lower_boundary(2015,None))
        with self.assertRaises(ValueError):lower_boundary(2015,9)

    def test_window_is_inclusive_at_start_and_labels_must_mature_before_origin(self):
        frame=self.spark.createDataFrame([
            ('old',date(2013,6,1),date(2013,7,1),True),
            ('before',date(2014,6,30),date(2014,7,30),True),
            ('start',date(2014,7,1),date(2014,7,31),True),
            ('future_label',date(2014,12,15),date(2015,1,2),True),
            ('unknown',date(2014,10,1),None,False)],
            'Name string,anchor_date date,label_end_date date,label_complete boolean')
        names=lambda months:{x.Name for x in window_training(frame,2015,months).collect()}
        self.assertEqual(names(6),{'start'})
        self.assertEqual(names(12),{'before','start'})
        self.assertEqual(names(24),{'old','before','start'})
        self.assertEqual(names(None),names(24))

    def test_short_source_history_can_make_multiple_windows_identical(self):
        frame=self.spark.createDataFrame([(date(2013,8,1),date(2013,8,30),True)],
            'anchor_date date,label_end_date date,label_complete boolean')
        self.assertEqual(window_training(frame,2014,None).collect(),window_training(frame,2014,12).collect())
        self.assertEqual(window_training(frame,2014,None).collect(),window_training(frame,2014,24).collect())

    def records(self):
        return [{'id':identity,'year':year,'metrics':{'mean_weekly_ap':ap,'recall_at_alert_budget':.15,'brier':brier}}
            for identity,ap,brier in [(BASELINE,.4,.2),(WINDOWS[0][0],.404,.199),
                (WINDOWS[1][0],.403,.199),(WINDOWS[2][0],.4,.2)] for year in [2014,2015]]

    def test_selection_is_early_only_and_compares_accepted_policies(self):
        rows=self.records()+[{'id':WINDOWS[1][0],'year':2016,'metrics':{'mean_weekly_ap':1.}}]
        chosen,checks=select_window(rows)
        self.assertEqual(chosen,WINDOWS[0][0]);self.assertEqual(len(checks),3)
        self.assertEqual([c['accepted'] for c in checks],[True,True,False])

    def test_ranking_gain_alone_cannot_force_acceptance_and_default_is_retained(self):
        rows=self.records()
        for r in rows:
            if r['id']!=BASELINE:r['metrics']['brier']=.21
        self.assertEqual(select_window(rows)[0],BASELINE)


if __name__=='__main__':unittest.main()
