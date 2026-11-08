"""Fixed causal feature transforms and an early-fold-only acceptance rule."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import SQLTransformer,VectorAssembler,StandardScaler

BASELINE='R0_original8'
CONTROL='B1_log_sigma_only'
STEPS=[('R1_log_sigma','log_sigma_20'),('R2_downside_asymmetry','downside_sigma_ratio_20'),
       ('R3_trend_risk','trend_risk_interaction_20')]
EXPRESSIONS={
    'log_sigma_20':'LOG(GREATEST(sigma_20, 1e-8))',
    'downside_sigma_ratio_20':'downside_deviation_20 / GREATEST(sigma_20, 1e-8)',
    'trend_risk_interaction_20':'raw_move_20 * LOG(GREATEST(sigma_20, 1e-8))'}


def pipeline(features):
    additions=[EXPR+' AS '+name for name,EXPR in EXPRESSIONS.items() if name in features]
    stages=[]
    if additions:
        stages.append(SQLTransformer(statement='SELECT *, '+', '.join(additions)+' FROM __THIS__'))
    stages += [VectorAssembler(inputCols=features,outputCol='assembled',handleInvalid='error'),
        StandardScaler(inputCol='assembled',outputCol='features',withMean=True,withStd=True),
        LogisticRegression(featuresCol='features',labelCol='downside_label',regParam=.01,
            elasticNetParam=0.,maxIter=100,tol=1e-8,standardization=False)]
    return Pipeline(stages=stages)


def decide(records,incumbent,candidate):
    # Deliberately select only the two earlier years, even if later records exist.
    early={(r['year'],r['id']):r['metrics'] for r in records if r['year'] in [2014,2015]}
    pairs=[(early[y,incumbent],early[y,candidate]) for y in [2014,2015]]
    differences={key:sum(b[key]-a[key] for a,b in pairs)/2 for key in
        ['mean_weekly_ap','recall_at_alert_budget','brier']}
    checks={'ap_gain_at_least_002':differences['mean_weekly_ap']>=.002,
        'mean_recall_loss_at_most_002':differences['recall_at_alert_budget']>=-.002,
        'brier_no_worse':differences['brier']<=0,
        'no_fold_ap_loss_over_005':all(b['mean_weekly_ap']-a['mean_weekly_ap']>=-.005 for a,b in pairs)}
    return {'incumbent':incumbent,'candidate':candidate,'differences':differences,
        'checks':checks,'accepted':all(checks.values()),'selection_years':[2014,2015]}
