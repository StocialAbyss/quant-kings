"""Architecture selection, seed ensemble coverage and actual Spark MLP persistence."""
from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from downside_features import SMALL
from downside_neural import specs,choose,mean_scores,estimator

class NeuralTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('neural-tests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
    @classmethod
    def tearDownClass(cls):cls.spark.stop()
    def test_fixed_six_models_two_architectures_and_three_seeds(self):
        candidates=specs();self.assertEqual(len(candidates),6)
        self.assertEqual({s['seed'] for s in candidates},{1234,2026,3407})
        self.assertEqual({tuple(s['layers']) for s in candidates},{(8,8,2),(8,16,2)})
        self.assertTrue(all(s['features']==SMALL for s in candidates))
    def test_architecture_selection_uses_validation_ensembles_not_lucky_seed_or_test(self):
        rows=[{'id':i,'year':y,'fraction':.1,'metrics':{'mean_weekly_ap':ap,'brier':.2,'recall_at_alert_budget':.15}}
            for i,y,ap in [('E8',2016,.4),('E16',2016,.41),('N8_s1234',2016,.99),('E8',2017,.99),('E16',2017,0.)]]
        self.assertEqual(choose(rows),'E16')
    def test_probability_ensemble_mean_and_missing_or_duplicate_members(self):
        frames=[self.spark.createDataFrame([('A',1,x),('B',1,x+.1)],'Name string,anchor_date int,risk_score double') for x in [.1,.2,.3]]
        got={r.Name:r.risk_score for r in mean_scores(frames).collect()}
        self.assertAlmostEqual(got['A'],.2);self.assertAlmostEqual(got['B'],.3)
        with self.assertRaises(ValueError):mean_scores([frames[0],frames[1],frames[2].where("Name='A'")])
        with self.assertRaises(ValueError):mean_scores([frames[0],frames[1],frames[2].unionByName(frames[2])])
    def test_real_neural_pipeline_has_training_summary_and_reloads(self):
        rows=[tuple(float((i+j)%11)/10+.01 for j in range(8))+(float(i%2),) for i in range(64)]
        frame=self.spark.createDataFrame(rows,','.join(c+' double' for c in SMALL)+',downside_label double')
        pipeline=estimator(specs()[0]);pipeline.getStages()[-1].setMaxIter(2)
        model=pipeline.fit(frame);summary=model.stages[-1].summary()
        self.assertTrue(len(summary.objectiveHistory)>0);self.assertEqual(len(model.stages[-1].weights),90)
        expected=[r.probability.toArray().tolist() for r in model.transform(frame).collect()]
        with tempfile.TemporaryDirectory() as folder:
            model.write().save(folder+'/model')
            actual=[r.probability.toArray().tolist() for r in PipelineModel.load(folder+'/model').transform(frame).collect()]
        self.assertEqual(expected,actual)

if __name__=='__main__':unittest.main()
