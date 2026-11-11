"""Known-at-cutoff context, monthly purging and a self-financing policy ledger."""
from datetime import date
from pathlib import Path
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession,functions as F
from downside_actions import add_context,matured_training,transaction_solution,weekly_policy,execution_quotes
from downside_delayed_policy import delayed_quotes


class ActionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('action-tests').config('spark.sql.shuffle.partitions','2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
        for name in ['downside_actions.py','downside_features.py','downside_refinement.py']:
            cls.spark.sparkContext.addPyFile(str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'/name))

    @classmethod
    def tearDownClass(cls):cls.spark.stop()

    def test_breadth_includes_unavailable_outcomes_and_ignores_future_labels(self):
        frame=self.spark.createDataFrame([('A',date(2015,1,2),date(2014,12,31),-.1,True,1.),
            ('B',date(2015,1,2),date(2014,12,31),.1,False,None)],
            'Name string,anchor_date date,history_date date,raw_move_20 double,label_complete boolean,downside_label double')
        a=add_context(frame).select('Name','basket_negative_fraction_20','basket_names').orderBy('Name').collect()
        b=add_context(frame.withColumn('downside_label',F.lit(0.))).select('Name','basket_negative_fraction_20','basket_names').orderBy('Name').collect()
        self.assertEqual(a,b);self.assertEqual(a[0].basket_negative_fraction_20,.5);self.assertEqual(a[1].basket_names,2)

    def test_monthly_training_excludes_not_yet_matured_labels(self):
        frame=self.spark.createDataFrame([('known',date(2015,1,2),date(2015,1,30),True),
            ('later',date(2015,1,9),date(2015,2,6),True),('same_day',date(2015,2,1),date(2015,2,20),True)],
            'Name string,anchor_date date,label_end_date date,label_complete boolean')
        self.assertEqual([r.Name for r in matured_training(frame,date(2015,2,1)).collect()],['known'])

    def test_fees_use_post_fee_targets_and_include_final_liquidation(self):
        q,turn,res=transaction_solution([{'target':1.,'previous':0.}],10)
        self.assertAlmostEqual(q,1/1.001);self.assertAlmostEqual(turn,q);self.assertLess(res,1e-12)
        q,turn,res=transaction_solution([{'target':0.,'previous':1.}],10)
        self.assertAlmostEqual(q,.999);self.assertEqual(turn,1.);self.assertLess(res,1e-12)

    def toy(self,missing=False):
        dates=[date(2016,1,4),date(2016,1,11),date(2016,1,18)]
        forecasts=self.spark.createDataFrame([(n,d,s,2016,n=='A') for d in dates for s in ['NO_FILTER','CASH_MATCHED','ML'] for n in ['A','B']],
            'Name string,anchor_date date,strategy string,year int,alert boolean')
        rows=[('A',dates[0],100.),('B',dates[0],100.),('A',dates[1],90.),('B',dates[1],110.),('A',dates[2],99.),('B',dates[2],110.)]
        if missing:rows=rows[:-1]
        return forecasts,self.spark.createDataFrame(rows,'Name string,date date,open double')

    def test_single_ledger_compounds_nonoverlapping_intervals_without_costs(self):
        f,p=self.toy();ledger,summary,audit,_=weekly_policy(f,p,(0,10))
        self.assertEqual(audit['status'],'completed_strict_quotes')
        rows={(r.strategy,r.cost_bps):r for r in summary.collect()}
        # Equal weight reset: first week flat, next +5%; no duplicated 20-day trades.
        self.assertAlmostEqual(rows['NO_FILTER',0].net_price_return,.05)
        # ML holds B and cash: first +5%, second flat, then liquidation.
        self.assertAlmostEqual(rows['ML',0].net_price_return,.05)
        self.assertEqual(rows['ML',0].holding_intervals,2)
        self.assertLess(rows['NO_FILTER',10].net_price_return,rows['NO_FILTER',0].net_price_return)
        self.assertLessEqual(rows['ML',10].max_fee_solver_residual,1e-12)
        ledger.unpersist()

    def test_missing_exit_quote_blocks_policy_instead_of_selecting_complete_winners(self):
        f,p=self.toy(True);ledger,summary,audit,_=weekly_policy(f,p,(0,))
        self.assertIsNone(ledger);self.assertIsNone(summary)
        self.assertGreater(audit['missing_execution_rows'],0)

    def test_same_corpus_valid_open_can_recover_rows_rejected_for_other_fields(self):
        clean=self.spark.createDataFrame([('A',date(2016,1,4),100.)],'Name string,date date,open double')
        raw=self.spark.createDataFrame([('A',date(2016,1,4),100.),('B',date(2016,1,4),50.)],'Name string,date date,open double')
        quotes,audit=execution_quotes(clean,raw)
        self.assertEqual(quotes.count(),2);self.assertEqual(audit['raw_only_quote_rows'],1)

    def test_conflicting_execution_price_cannot_be_silently_chosen(self):
        clean=self.spark.createDataFrame([('A',date(2016,1,4),100.)],'Name string,date date,open double')
        raw=clean.withColumn('open',F.lit(101.))
        with self.assertRaises(ValueError):execution_quotes(clean,raw)

    def test_common_execution_delay_does_not_choose_dates_by_stock_availability(self):
        days=[date(2016,1,8),date(2016,1,11),date(2016,1,15),date(2016,1,18),date(2016,1,22)]
        prices=self.spark.createDataFrame([(n,d,100.+i) for i,d in enumerate(days) for n in ['A','B'] if not(n=='A' and i==0)],'Name string,date date,open double')
        signals=self.spark.createDataFrame([(days[0],),(days[2],),(days[4],)],'anchor_date date')
        mapped,schedule=delayed_quotes(prices,signals)
        self.assertEqual([r.execution_date for r in schedule.orderBy('anchor_date').collect()],[days[1],days[3],days[4]])
        self.assertEqual(mapped.where("Name='A' and date='2016-01-08'").first().open,101.)

    def test_yearwise_quote_gate_preserves_complete_year_and_marks_gap_year_unavailable(self):
        good,prices=self.toy()
        bad=self.spark.createDataFrame([('C',date(2015,1,2),'NO_FILTER',2015,False),('C',date(2015,1,9),'NO_FILTER',2015,False)],good.schema)
        quotes=prices.unionByName(self.spark.createDataFrame([('C',date(2015,1,2),100.)],prices.schema))
        all_forecasts=good.unionByName(bad)
        led,summary,audit,_=weekly_policy(all_forecasts.where('year=2015'),quotes,(0,))
        self.assertIsNone(led);self.assertGreater(audit['missing_execution_rows'],0)
        led,summary,audit,_=weekly_policy(all_forecasts.where('year=2016'),quotes,(0,))
        self.assertEqual(audit['missing_execution_rows'],0)
        self.assertAlmostEqual(summary.where("strategy='NO_FILTER'").first().net_price_return,.05)
        led.unpersist()


if __name__=='__main__':unittest.main()
