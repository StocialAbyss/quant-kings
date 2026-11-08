"""Risk-first predictor screening and a fixed, small regularisation grid."""
from downside_features import SMALL
from downside_refinement import pipeline as original_pipeline

RISK='log_sigma_20'
BASE='S0_risk_only'
REGS=[.001,.01,.1]
ALPHAS=[0.,.5,1.]


def baseline():
    return {'id':BASE,'family':'risk_only','features':[RISK],'reg_param':.01,'elastic_net':0.}


def screens():
    return [{'id':'S'+str(i+1)+'_plus_'+name,'family':'screen','added_feature':name,
        'features':[RISK,name],'reg_param':.01,'elastic_net':0.} for i,name in enumerate(SMALL)]


def spec_key(spec):
    return (tuple(spec['features']),spec['reg_param'],spec['elastic_net'])


def pipeline(spec):
    p=original_pipeline(spec['features'])
    p.getStages()[-1].setParams(regParam=spec['reg_param'],elasticNetParam=spec['elastic_net'],maxIter=200)
    return p


def early_key(records,identity):
    rows=[r['metrics'] for r in records if r['year'] in [2014,2015] and r['id']==identity]
    if len(rows)!=2:raise ValueError('Both early folds required')
    return (-round(sum(r['mean_weekly_ap'] for r in rows)/2,12),
        sum(r['brier'] for r in rows)/2,-sum(r['recall_at_alert_budget'] for r in rows)/2,identity)


def gate(records,identity):
    rows={(r['year'],r['id']):r for r in records if r['year'] in [2014,2015]}
    pairs=[(rows[y,BASE],rows[y,identity]) for y in [2014,2015]]
    diffs={k:[b['metrics'][k]-a['metrics'][k] for a,b in pairs] for k in
        ['mean_weekly_ap','recall_at_alert_budget','brier']}
    means={k:sum(v)/2 for k,v in diffs.items()}
    converged=all(b.get('training_converged',True) for _,b in pairs)
    recall_ok=means['recall_at_alert_budget']>=-.002
    ranking=(converged and recall_ok and means['mean_weekly_ap']>=.002 and
        all(x>=-1e-12 for x in diffs['mean_weekly_ap']) and means['brier']<=0)
    probability=(converged and recall_ok and all(abs(x)<=1e-12 for x in diffs['mean_weekly_ap']) and
        means['brier']<=-.0005 and all(x<0 for x in diffs['brier']))
    return {'candidate':identity,'baseline':BASE,'selection_years':[2014,2015],
        'per_year_differences':{str(y):{k:diffs[k][i] for k in diffs} for i,y in enumerate([2014,2015])},
        'mean_differences':means,'training_converged':converged,
        'ranking_route':ranking,'equal_ranking_probability_route':probability,'accepted':ranking or probability}


def screened_features(records):
    checks=[gate(records,s['id']) for s in screens()]
    accepted=sorted([c['candidate'] for c in checks if c['accepted']],key=lambda i:early_key(records,i))[:2]
    specs={s['id']:s for s in screens()}
    return [RISK]+[specs[i]['added_feature'] for i in accepted],checks


def grid(features):
    sets={'risk_only':[RISK],'all_available':[RISK]+list(SMALL)}
    if features!=[RISK]:sets['screened']=features
    return [{'id':'T_'+family+'_l'+str(int(reg*10000)).zfill(4)+'_a'+str(int(alpha*10)).zfill(2),
        'family':family,'features':list(columns),'reg_param':reg,'elastic_net':alpha}
        for family,columns in sets.items() for reg in REGS for alpha in ALPHAS]


def choose(records,identities):
    checks=[gate(records,i) for i in identities]
    eligible=[BASE]+[c['candidate'] for c in checks if c['accepted']]
    return min(eligible,key=lambda i:early_key(records,i)),checks
