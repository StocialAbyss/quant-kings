"""Risk-first screening, conservative early gates and real L1 persistence."""
from pathlib import Path
import sys
import tempfile
import unittest
import importlib.util
if importlib.util.find_spec('pyspark') is None:  # Spark-dependent: skip, not error, without a local Spark
    raise unittest.SkipTest('PySpark is not available; run with spark-submit or a PySpark install')
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from downside_sparse import BASE,RISK,baseline,screens,grid,gate,choose,screened_features,spec_key,pipeline


class SparseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('sparse-tests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):cls.spark.stop()

    def records(self,identity='candidate',ap=(.404,.404),brier=(.199,.199),recall=(.15,.15)):
        return [{'id':i,'year':y,'metrics':{'mean_weekly_ap':a,'brier':b,'recall_at_alert_budget':v},'training_converged':True}
            for i,aps,bs,rs in [(BASE,(.4,.4),(.2,.2),(.15,.15)),(identity,ap,brier,recall)]
            for y,a,b,v in zip([2014,2015],aps,bs,rs)]

    def test_screen_adds_exactly_one_existing_predictor_to_risk(self):
        candidates=screens()
        self.assertEqual(len(candidates),8);self.assertEqual(len({s['added_feature'] for s in candidates}),8)
        self.assertTrue(all(s['features']==[RISK,s['added_feature']] for s in candidates))

    def test_one_year_gain_cannot_hide_other_year_loss(self):
        c=gate(self.records(ap=(.42,.39)),'candidate')
        self.assertFalse(c['accepted'])
        self.assertTrue(gate(self.records(),'candidate')['ranking_route'])

    def test_probability_only_gain_requires_unchanged_ranking_and_both_years(self):
        c=gate(self.records(ap=(.4,.4)),'candidate')
        self.assertFalse(c['ranking_route']);self.assertTrue(c['equal_ranking_probability_route'])
        self.assertFalse(gate(self.records(ap=(.4,.4),brier=(.201,.195)),'candidate')['accepted'])

    def test_later_scores_and_unconverged_fit_cannot_force_choice(self):
        rows=self.records()+[{'id':'candidate','year':2016,'metrics':{'mean_weekly_ap':0.}}]
        self.assertEqual(choose(rows,['candidate'])[0],'candidate')
        rows[3]['training_converged']=False
        self.assertEqual(choose(rows,['candidate'])[0],BASE)

    def test_screen_keeps_at_most_two_passing_predictors(self):
        candidates=screens();rows=self.records(candidates[0]['id'])
        for s in candidates[1:]:rows += [r for r in self.records(s['id']) if r['id']!=BASE]
        features,checks=screened_features(rows)
        self.assertEqual(len(features),3);self.assertEqual(features[0],RISK);self.assertEqual(len(checks),8)

    def test_small_grid_has_nine_settings_per_set_and_identical_baseline_key(self):
        specs=grid([RISK]);self.assertEqual(len(specs),18)
        self.assertEqual(len({spec_key(s) for s in specs}),18)
        self.assertEqual(sum(spec_key(s)==spec_key(baseline()) for s in specs),1)
        self.assertEqual({s['elastic_net'] for s in specs},{0.,.5,1.})
        self.assertEqual({s['reg_param'] for s in specs},{.001,.01,.1})

    def test_l1_can_zero_weak_coefficients_and_saved_pipeline_reproduces(self):
        frame=self.spark.createDataFrame([(.001+i*.001,float(i%3),float(i%2)) for i in range(40)],
            'sigma_20 double,raw_move_5 double,downside_label double')
        spec={'features':[RISK,'raw_move_5'],'reg_param':.1,'elastic_net':1.}
        estimator=pipeline(spec)
        self.assertEqual(estimator.getStages()[-1].getMaxIter(),200)
        model=estimator.fit(frame)
        self.assertTrue(all(float(x)==0 for x in model.stages[-1].coefficients))
        expected=[r.probability.toArray().tolist() for r in model.transform(frame).collect()]
        with tempfile.TemporaryDirectory() as folder:
            model.write().save(folder+'/model')
            actual=[r.probability.toArray().tolist() for r in PipelineModel.load(folder+'/model').transform(frame).collect()]
        self.assertEqual(expected,actual)


if __name__=='__main__':unittest.main()
