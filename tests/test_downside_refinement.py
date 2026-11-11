"""Guard causal transforms, real pipeline persistence and early-only acceptance."""
from pathlib import Path
import math
import sys
import tempfile
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from downside_refinement import pipeline,decide,EXPRESSIONS


class RefinementTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('refinement-tests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):cls.spark.stop()

    def test_transforms_are_finite_on_flat_history_and_use_only_past_inputs(self):
        frame=self.spark.createDataFrame([(0.,0.,0.,0.),(.02,.01,-.1,1.)],
            'sigma_20 double,downside_deviation_20 double,raw_move_20 double,downside_label double')
        transform=pipeline(list(EXPRESSIONS)).getStages()[0]
        rows=transform.transform(frame).collect()
        self.assertTrue(all(math.isfinite(r[c]) for r in rows for c in EXPRESSIONS))
        self.assertAlmostEqual(rows[1].log_sigma_20,math.log(.02))
        self.assertAlmostEqual(rows[1].downside_sigma_ratio_20,.5)
        self.assertAlmostEqual(rows[1].trend_risk_interaction_20,-.1*math.log(.02))
        changed=transform.transform(frame.drop('downside_label')).collect()
        self.assertEqual([[r[c] for c in EXPRESSIONS] for r in rows],[[r[c] for c in EXPRESSIONS] for r in changed])

    def test_saved_pipeline_includes_transforms_and_reproduces_raw_input_predictions(self):
        frame=self.spark.createDataFrame([(.001+i*.001,.0005+i*.0004,-.1+i*.003,float(i>=10)) for i in range(20)],
            'sigma_20 double,downside_deviation_20 double,raw_move_20 double,downside_label double')
        model=pipeline(['sigma_20']+list(EXPRESSIONS)).fit(frame)
        expected=[r.probability.toArray().tolist() for r in model.transform(frame).collect()]
        with tempfile.TemporaryDirectory() as folder:
            model.write().save(folder+'/model')
            actual=[r.probability.toArray().tolist() for r in PipelineModel.load(folder+'/model').transform(frame).collect()]
        self.assertEqual(expected,actual)

    def records(self,ap=.404,recall=.151,brier=.199):
        return [{'id':identity,'year':year,'metrics':{'mean_weekly_ap':a,'recall_at_alert_budget':r,'brier':b}}
            for identity,a,r,b in [('old',.4,.15,.2),('new',ap,recall,brier)] for year in [2014,2015]]

    def test_acceptance_ignores_later_year_and_requires_meaningful_gain(self):
        records=self.records()+[{'id':'new','year':2016,'metrics':{'mean_weekly_ap':0}}]
        self.assertTrue(decide(records,'old','new')['accepted'])
        self.assertFalse(decide(self.records(ap=.401),'old','new')['accepted'])

    def test_ap_gain_cannot_hide_recall_or_calibration_loss(self):
        self.assertFalse(decide(self.records(recall=.14),'old','new')['accepted'])
        self.assertFalse(decide(self.records(brier=.21),'old','new')['accepted'])
        records=self.records();records[2]['metrics']['mean_weekly_ap']=.39
        records[3]['metrics']['mean_weekly_ap']=.43
        self.assertFalse(decide(records,'old','new')['accepted'])


if __name__=='__main__':unittest.main()
