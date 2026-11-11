"""Early-fold-only selection, temporal label safety, rank scope and stopping rule."""
from datetime import date
from pathlib import Path
import sys
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession
from approach_tools import choose,training,blend,good_enough


class ApproachTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('approach-tests').config('spark.sql.shuffle.partitions','2').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_selection_ignores_final_year_and_requires_both_early_folds(self):
        rows=[{'id':i,'year':y,'metrics':{'balanced_accuracy':v,'mean_ic':0.}} for i,y,v in [('a',2014,.52),('a',2015,.52),('b',2014,.51),('b',2015,.51),('a',2016,0.),('b',2016,1.)]]
        self.assertEqual(choose(rows,['a','b']),'a')
        with self.assertRaises(ValueError):
            choose([r for r in rows if r['year']!=2015],['a','b'])

    def test_rolling_training_excludes_old_inputs_and_unavailable_labels(self):
        rows=[('old',date(2013,12,20),date(2013,12,27)),('valid',date(2014,6,1),date(2014,6,8)),('future_label',date(2014,12,26),date(2015,1,2)),('future_row',date(2015,1,2),date(2015,1,9))]
        frame=self.spark.createDataFrame(rows,'Name string,anchor_date date,end_date date')
        self.assertEqual([r.Name for r in training(frame,2015,12).collect()],['valid'])
        self.assertEqual({r.Name for r in training(frame,2015,24).collect()},{'old','valid'})

    def test_blend_ranks_include_cutoff_names_without_future_outcomes(self):
        frame=self.spark.createDataFrame([('A',date(2016,1,8),-2.,.1,1.,False),('B',date(2016,1,8),-1.,.2,1.,True),('C',date(2016,1,8),1.,.3,-1.,True),('D',date(2016,1,8),2.,.4,-1.,True)],'Name string,anchor_date date,relative_move_20 double,_mlscore double,past_direction double,outcome_available boolean')
        scored=blend(frame,.25)
        row=scored.where("Name='B'").first()
        self.assertAlmostEqual(row.score,1/12)
        self.assertIsNone(row.prob_cont)
        dropped=blend(frame.where('outcome_available'),.25).where("Name='B'").first()
        self.assertNotAlmostEqual(row.score,dropped.score)

    def test_gate_rejects_uncertain_gain_or_stronger_rank_control(self):
        candidate={'balanced_accuracy':.56,'mean_ic':.04}
        baseline={'balanced_accuracy':.51,'mean_ic':.035}
        self.assertTrue(good_enough(candidate,baseline,2,{'lower':.001}))
        self.assertFalse(good_enough(candidate,baseline,2,{'lower':-.001}))
        self.assertFalse(good_enough(candidate,baseline,1,{'lower':.001}))
        self.assertFalse(good_enough(candidate,baseline,2,{'lower':.001},{'balanced_accuracy':.57,'mean_ic':.05}))


if __name__=='__main__':
    unittest.main()
