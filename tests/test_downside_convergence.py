"""Protocol guards, validation selection, and real Spark iteration-budget persistence."""
import json
from pathlib import Path
import sys
import tempfile
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'scripts'/'recovery'))
from convergence_io import candidate_specs,choose,validate
from downside_convergence import estimator
from downside_features import SMALL
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel

class ConvergenceProtocolTests(unittest.TestCase):
    def test_registered_grid_and_reject_changed_protocol(self):
        plan=json.loads((Path(__file__).resolve().parents[1]/'config'/'neural-convergence-plan.json').read_text())
        validate(plan)
        self.assertEqual({(s['max_iter'],s['seed']) for s in candidate_specs()},
                         {(n,s) for n in [300,500] for s in [1234,2026,3407]})
        for key,value in [('width',16),('fit_cap',7),('iteration_budgets',[100,1000]),('primary_fraction',.15)]:
            changed=dict(plan);changed[key]=value
            with self.assertRaises(ValueError):validate(changed)

    def test_selection_ignores_assessment_and_lucky_seed_and_can_keep_original(self):
        def row(identity,year,ap,brier=.2):
            return {'id':identity,'year':year,'fraction':.1,
                    'metrics':{'mean_weekly_ap':ap,'brier':brier,'recall_at_alert_budget':.15}}
        records=[row('E100',2016,.4),row('E300',2016,.39),row('E500',2016,.38),
                 row('E500',2017,.99),row('N8_i500_s1234',2016,.99)]
        self.assertEqual(choose(records),'E100')
        records[1]=row('E300',2016,.41)
        self.assertEqual(choose(records),'E300')
        with self.assertRaises(ValueError):choose(records+[records[1]])
        with self.assertRaises(ValueError):choose(records[1:])
        tied=[row(i,2016,.4) for i in ['E500','E300','E100']]
        self.assertEqual(choose(tied),'E100')

class ConvergenceSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark=SparkSession.builder.master('local[2]').appName('convergence-tests').getOrCreate()
        cls.spark.sparkContext.setLogLevel('ERROR')
    @classmethod
    def tearDownClass(cls):cls.spark.stop()
    def test_budget_changes_only_iteration_limit_and_pipeline_reloads(self):
        specs=candidate_specs()
        left,right=estimator(specs[0]),estimator(specs[3])
        a,b=left.getStages()[-1],right.getStages()[-1]
        self.assertEqual((a.getMaxIter(),b.getMaxIter()),(300,500))
        self.assertEqual(a.getLayers(),b.getLayers())
        self.assertEqual(a.getSeed(),b.getSeed())
        self.assertEqual(a.getSolver(),'l-bfgs')
        self.assertEqual(a.getTol(),1e-6)
        self.assertEqual(left.getStages()[0].getInputCols(),SMALL)
        rows=[tuple(float((i+j)%11)/10+.01 for j in range(8))+(float(i%2),) for i in range(64)]
        frame=self.spark.createDataFrame(rows,','.join(c+' double' for c in SMALL)+',downside_label double')
        a.setMaxIter(2);model=left.fit(frame)
        self.assertTrue(model.stages[-1].summary().objectiveHistory)
        expected=[r.probability.toArray().tolist() for r in model.transform(frame).collect()]
        with tempfile.TemporaryDirectory() as folder:
            model.write().save(folder+'/model')
            actual=[r.probability.toArray().tolist() for r in PipelineModel.load(folder+'/model').transform(frame).collect()]
        self.assertEqual(expected,actual)

if __name__=='__main__':unittest.main()
