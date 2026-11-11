"""Synthetic checks for the continuation experiment's labels and metrics."""
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
from datetime import date
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession, functions as F
from features import rank_data, fold_data
from metrics import weekly, summary, block_interval
from review_models import feature_names, score_baseline, score_model


class ContinuationChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('continuation-checks').config('spark.sql.shuffle.partitions','2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def toy(self):
        rows=[]
        for i,(label,prob,target) in enumerate([(1.,.9,.04),(0.,.8,.03),(1.,.7,-.02),(0.,.1,-.03)]):
            rows.append((chr(65+i),date(2016,1,8),date(2016,1,15),target,target,label,prob,prob,float(prob>=.5),prob))
        return self.spark.createDataFrame(rows,'Name string, anchor_date date, end_date date, target double, source_log_ratio double, label double, score double, class_score double, decision double, prob_cont double')

    def test_metrics_have_known_answers(self):
        m=summary(weekly(self.toy()).collect())
        self.assertAlmostEqual(m['accuracy'],.75)
        self.assertAlmostEqual(m['balanced_accuracy'],.75)
        self.assertAlmostEqual(m['mean_weekly_auc'],.75)
        self.assertAlmostEqual(m['brier'],.1875)
        self.assertAlmostEqual(m['top_decile_precision'],1.)
        self.assertAlmostEqual(m['mean_ic'],1.)

    def test_constant_probability_has_chance_auc(self):
        frame=self.toy().withColumn('class_score',F.lit(.5)).withColumn('prob_cont',F.lit(.5)).withColumn('decision',F.lit(1.)).withColumn('score',F.lit(.5))
        m=summary(weekly(frame).collect())
        self.assertAlmostEqual(m['mean_weekly_auc'],.5)
        self.assertAlmostEqual(m['balanced_accuracy'],.5)
        self.assertIsNone(m['mean_ic'])

    def test_rank_model_has_no_fake_classification_accuracy(self):
        frame=self.toy()
        for col in ['class_score','prob_cont','decision']:frame=frame.withColumn(col,F.lit(None).cast('double'))
        m=summary(weekly(frame).collect())
        self.assertIsNone(m['accuracy']);self.assertIsNone(m['mean_weekly_auc'])
        self.assertAlmostEqual(m['mean_ic'],1.)

    def test_missing_future_label_does_not_shift_predictor_rank(self):
        rows=[('A',date(2016,1,8),date(2016,1,15),1.,.1,'accepted'),('B',date(2016,1,8),None,2.,None,'unavailable_target'),('C',date(2016,1,8),date(2016,1,15),3.,-.1,'accepted')]
        frame=self.spark.createDataFrame(rows,'Name string, anchor_date date, end_date date, relative_move_5 double, target double, preparation_status string')
        values={r.Name:r.rank_relative_move_5 for r in rank_data(frame,['relative_move_5']).collect()}
        self.assertEqual(values,{'A':-.5,'C':.5})
        # A middle accepted stock must retain its rank among all three past-eligible names.
        frame=frame.withColumn('preparation_status',F.when(F.col('Name')=='A',F.lit('unavailable_target')).otherwise(F.lit('accepted'))).withColumn('target',F.when(F.col('Name')=='B',F.lit(.05)).otherwise(F.col('target')))
        values={r.Name:r.rank_relative_move_5 for r in rank_data(frame,['relative_move_5']).collect()}
        self.assertEqual(values['B'],0.)

    def test_fold_purges_outcomes_crossing_boundary(self):
        frame=self.spark.createDataFrame([(date(2015,12,25),date(2016,1,4)),(date(2015,12,18),date(2015,12,24)),(date(2016,1,8),date(2016,1,15))],'anchor_date date, end_date date')
        train,val=fold_data(frame,2015,2016)
        self.assertEqual(train.count(),1);self.assertEqual(val.count(),1)

    def test_probability_to_future_direction_changes_with_past_direction(self):
        frame=self.toy().withColumn('past_direction',F.when(F.col('Name')=='A',F.lit(-1.)).otherwise(F.lit(1.)))
        scores={r.Name:r.score for r in score_baseline(frame,'training_majority',.8).collect()}
        self.assertAlmostEqual(scores['A'],.2);self.assertAlmostEqual(scores['B'],.8)
        names=feature_names({'price_features':['relative_move_5']},'classifier')
        self.assertEqual(names,['rank_relative_move_5','direction_relative_move_5','past_direction'])
        self.assertNotIn('target',names)

    def test_block_interval_is_reproducible(self):
        result=block_interval([.1]*12,block=4,replicates=100,seed=1)
        self.assertAlmostEqual(result['lower'],.1);self.assertAlmostEqual(result['upper'],.1)

    def test_classifier_vector_probability_and_direction(self):
        from pyspark.ml.linalg import Vectors
        frame=self.spark.createDataFrame([(1.,Vectors.dense([.1,.9])),(-1.,Vectors.dense([.1,.9]))],['past_direction','probability'])
        class AlreadyScored:
            def transform(self,frame):return frame
        rows=score_model(AlreadyScored(),frame,'classifier').orderBy('past_direction').collect()
        self.assertAlmostEqual(rows[0].score,.1);self.assertAlmostEqual(rows[1].score,.9)
        self.assertAlmostEqual(rows[0].prob_cont,.9)


if __name__=='__main__':
    unittest.main()
