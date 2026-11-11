"""Operating-point gates, chronological choices and reduced tree persistence."""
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
from downside_decisions import BUDGETS,FEATURES,grid,policy_gate,policy_choice,tree_gate,tree_choice,tree_pipeline

class DecisionTests(unittest.TestCase):
    def records(self):
        return [{'id':i,'year':y,'metrics':{'mean_weekly_ap':a,'brier':b,'precision_at_alert_budget':p,'recall_at_alert_budget':r}}
            for y in [2014,2015] for i,a,b,p,r in [('P10',.4,.2,.45,.15),('P05',.4,.2,.5,.08),
                ('P15',.4,.2,.435,.19),('P20',.4,.2,.41,.24)]]
    def test_policy_requires_recall_gain_and_precision_guard_in_every_year(self):
        rows=self.records();selected,gates=policy_choice(rows)
        self.assertEqual(selected,'P15');self.assertEqual(sum(g['accepted'] for g in gates),1)
        next(r for r in rows if r['id']=='P15' and r['year']==2015)['metrics']['precision_at_alert_budget']=.42
        self.assertEqual(policy_choice(rows)[0],'P10')
    def test_policy_choice_ignores_later_year(self):
        rows=self.records()+[{'id':'P20','year':2016,'metrics':{'precision_at_alert_budget':1.,'recall_at_alert_budget':1.}}]
        self.assertEqual(policy_choice(rows)[0],'P15')
    def test_tree_grid_is_eight_small_reduced_input_configs(self):
        specs=grid();self.assertEqual(len(specs),8);self.assertEqual(len({s['id'] for s in specs}),8)
        self.assertTrue(all(s['features']==FEATURES for s in specs))
        self.assertEqual({s['max_depth'] for s in specs},{1,2})
    def test_tree_gate_rejects_inconsistent_years_and_bad_brier(self):
        rows=self.records()
        rows += [{'id':'tree','year':y,'metrics':{'mean_weekly_ap':a,'brier':b,'precision_at_alert_budget':.45,'recall_at_alert_budget':.15}}
            for y,a,b in [(2014,.42,.199),(2015,.39,.199)]]
        self.assertFalse(tree_gate(rows,'tree')['accepted'])
        rows[-1]['metrics']['mean_weekly_ap']=.405;self.assertTrue(tree_gate(rows,'tree')['accepted'])
        rows[-1]['metrics']['brier']=.205;self.assertFalse(tree_gate(rows,'tree')['accepted'])
    def test_tree_selection_does_not_use_2016(self):
        rows=self.records()
        for n,s in enumerate(grid()):
            for y in [2014,2015]:rows.append({'id':s['id'],'year':y,'metrics':{'mean_weekly_ap':.405+n*.001,'brier':.199,'recall_at_alert_budget':.151,'precision_at_alert_budget':.45}})
        winner=grid()[-1]['id'];rows.append({'id':winner,'year':2016,'metrics':{'mean_weekly_ap':0}})
        self.assertEqual(tree_choice(rows)[0],winner)
    def test_real_tree_derived_input_pipeline_reloads_identically(self):
        spark=SparkSession.builder.master('local[2]').appName('decision-tree-tests').getOrCreate()
        spark.sparkContext.setLogLevel('ERROR')
        try:
            data=spark.createDataFrame([(.001+i*.0001,(i%10)/10.,float(i%3==0)) for i in range(160)],
                'sigma_20 double,history_event_frequency_60 double,downside_label double')
            spec=dict(grid()[0]);spec['max_iter']=2
            model=tree_pipeline(spec).fit(data)
            expected=[r.probability.toArray().tolist() for r in model.transform(data).collect()]
            with tempfile.TemporaryDirectory() as folder:
                model.write().save(folder+'/model')
                actual=[r.probability.toArray().tolist() for r in PipelineModel.load(folder+'/model').transform(data).collect()]
            self.assertEqual(expected,actual)
        finally:spark.stop()

if __name__=='__main__':unittest.main()
