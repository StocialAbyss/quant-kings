"""Registered alert-budget guardrails and a small reduced-input tree grid."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from downside_refinement import pipeline as logistic_pipeline

FEATURES=['log_sigma_20','history_event_frequency_60']
BUDGETS=[.05,.1,.15,.2]

def budget_id(fraction):return 'P'+str(round(fraction*100)).zfill(2)

def differences(records,candidate,years):
    index={(r['year'],r['id']):r['metrics'] for r in records}
    return {str(y):{k:index[y,candidate][k]-index[y,'P10'][k] for k in
        ['mean_weekly_ap','precision_at_alert_budget','recall_at_alert_budget','brier']} for y in years}

def policy_gate(records,candidate,years=(2014,2015)):
    d=differences(records,candidate,years);values=list(d.values())
    checks={'mean_recall_gain_at_least_02':sum(x['recall_at_alert_budget'] for x in values)/len(values)>=.02,
        'no_year_recall_loss':all(x['recall_at_alert_budget']>=0 for x in values),
        'no_year_precision_loss_over_02':all(x['precision_at_alert_budget']>=-.02 for x in values)}
    return {'candidate':candidate,'baseline':'P10','years':list(years),'differences':d,'checks':checks,'accepted':all(checks.values())}

def policy_choice(records):
    gates=[policy_gate(records,budget_id(f)) for f in BUDGETS if f!=.1]
    accepted=[g['candidate'] for g in gates if g['accepted']]
    def key(i):
        m=[r['metrics'] for r in records if r['year'] in [2014,2015] and r['id']==i]
        return (-sum(x['recall_at_alert_budget'] for x in m)/2,-sum(x['precision_at_alert_budget'] for x in m)/2,i)
    return min(accepted,key=key) if accepted else 'P10',gates

def grid():
    return [{'id':'G_d'+str(depth)+'_s'+str(round(step*100)).zfill(2)+'_n'+str(n),
        'max_depth':depth,'step_size':step,'max_iter':n,'features':FEATURES}
        for depth in [1,2] for step in [.03,.1] for n in [30,60]]

def tree_pipeline(spec):
    stages=logistic_pipeline(FEATURES).getStages()[:-1]
    return Pipeline(stages=stages+[GBTClassifier(featuresCol='features',labelCol='downside_label',
        maxDepth=spec['max_depth'],stepSize=spec['step_size'],maxIter=spec['max_iter'],
        minInstancesPerNode=50,maxBins=32,subsamplingRate=1.,seed=1234)])

def tree_gate(records,candidate,years=(2014,2015)):
    d=differences(records,candidate,years);values=list(d.values());n=len(values)
    checks={'mean_ap_gain_at_least_002':sum(x['mean_weekly_ap'] for x in values)/n>=.002,
        'no_year_ap_loss':all(x['mean_weekly_ap']>=-1e-12 for x in values),
        'mean_recall_loss_at_most_002':sum(x['recall_at_alert_budget'] for x in values)/n>=-.002,
        'mean_brier_no_worse':sum(x['brier'] for x in values)/n<=0}
    return {'candidate':candidate,'baseline':'P10','years':list(years),'differences':d,'checks':checks,'accepted':all(checks.values())}

def tree_choice(records):
    gates=[tree_gate(records,s['id']) for s in grid()]
    eligible=[x['candidate'] for x in gates if x['accepted']]
    def key(i):
        m=[r['metrics'] for r in records if r['year'] in [2014,2015] and r['id']==i]
        return (-round(sum(x['mean_weekly_ap'] for x in m)/2,12),sum(x['brier'] for x in m)/2,
            -sum(x['recall_at_alert_budget'] for x in m)/2,i)
    winner=min(eligible or [s['id'] for s in grid()],key=key)
    return winner,gates,bool(eligible)
