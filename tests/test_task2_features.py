"""Synthetic Spark checks for session gaps, split purging and explicit interactions."""
import importlib.util
from datetime import date, timedelta
from pathlib import Path
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
from pyspark.sql import SparkSession, functions as F

spec = importlib.util.spec_from_file_location("task2_prepare", Path(__file__).resolve().parents[1] / "scripts/task2/prepare_features.py")
pipeline = importlib.util.module_from_spec(spec); spec.loader.exec_module(pipeline)


class FeatureTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").appName("task2-regressions").config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_missing_market_session_cannot_be_bridged_by_row_offsets(self):
        start = date(2015, 8, 1)
        rows = [(start + timedelta(days=i), "A", 100.0, 101.0, 99.0, 100.0 + i / 100, 1000.0, i + 1) for i in range(65) if i != 30]
        frame = self.spark.createDataFrame(rows, "date date, Name string, open double, high double, low double, close double, volume double, session_id int")
        last = pipeline.historical_features(frame).orderBy(F.desc("session_id")).first()
        self.assertFalse(last.history_complete)

    def test_holiday_bucket_and_split_boundary_are_explicit(self):
        calendar = self.spark.createDataFrame([(date(2015,12,24),1),(date(2015,12,28),2),(date(2015,12,29),3),(date(2016,1,4),4)], "date date,session_id int")
        anchors = pipeline.weekly_anchors(calendar).orderBy("anchor_date").collect()
        row = next(x for x in anchors if x.anchor_date == date(2015,12,28))
        self.assertEqual(row.nominal_friday, date(2015,12,25))
        self.assertEqual(row.end_date, date(2016,1,4))
        split = self.spark.createDataFrame([(date(2015,12,28),date(2016,1,4))], "anchor_date date,end_date date")
        self.assertEqual(split.select(pipeline.split_of(F.col("anchor_date")).alias("a"),pipeline.split_of(F.col("end_date")).alias("b")).first().asDict(), {"a":"train","b":"validation"})

    def test_shared_context_produces_stock_specific_interactions(self):
        prices = self.spark.createDataFrame([("A",date(2016,1,8),-0.2,0.1,0.3),("B",date(2016,1,8),0.2,-0.1,-0.3)], "Name string,anchor_date date,relative_move_5 double,relative_move_60_skip_5 double,log_relative_volume_20 double")
        events = self.spark.createDataFrame([(date(2016,1,8),-2.0,1.0,0.4)], "available_date date,tone_7 double,event_intensity double,conflict_share_7 double")
        result = {r.Name:r for r in pipeline.join_events(prices,events).collect()}
        self.assertAlmostEqual(result["A"].move5_x_tone,0.4)
        self.assertAlmostEqual(result["B"].move5_x_tone,-0.4)
        self.assertEqual(len(result),2)

    def test_future_missing_open_does_not_change_past_feature_centering(self):
        dates = [date(2015,12,31),date(2016,1,4),date(2016,1,7),date(2016,1,8),date(2016,1,14),date(2016,1,15)]
        calendar = self.spark.createDataFrame([(d,i+1) for i,d in enumerate(dates)], "date date,session_id int")
        rows = [(d,name,100.0+i,100.0+i,i+1) for i,d in enumerate(dates) for name in ["A","B","C"] if not (name=="C" and d==date(2016,1,4))]
        clean = self.spark.createDataFrame(rows,"date date,Name string,open double,close double,session_id int")
        histories = self.spark.createDataFrame([(name,dates[0],1,True,m,m,m,m,0.1,0.02,0) for name,m in [("A",-0.1),("B",0.1),("C",0.6)]],
            "Name string,date date,session_id int,history_complete boolean,move_5 double,move_20 double,move_60 double,move_60_skip_5 double,log_relative_volume_20 double,daily_range double,extreme_history_flag int")
        config = {"basket_minimum_coverage":0.5,"basket_minimum_stocks":2,
                  "price_features":["relative_move_5","relative_move_20","relative_move_60","relative_move_60_skip_5","log_relative_volume_20","daily_range"]}
        result = {r.Name:r for r in pipeline.prepare_weekly(clean,calendar,histories,config).where("anchor_date = '2016-01-04'").collect()}
        self.assertAlmostEqual(result["A"].relative_move_5,-0.3)
        self.assertAlmostEqual(result["B"].relative_move_5,-0.1)
        self.assertEqual(result["C"].preparation_status,"unavailable_target")
        self.assertEqual(result["A"].basket_expected_stocks,3)
        self.assertEqual(result["A"].basket_observed_stocks,2)


if __name__ == "__main__":
    unittest.main()
