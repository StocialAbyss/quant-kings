"""Small, predeclared Spark neural-network comparison on existing price features."""
from pyspark.ml import Pipeline
from pyspark.ml.classification import MultilayerPerceptronClassifier
from pyspark.sql import functions as F
from downside_features import SMALL
from downside_refinement import pipeline as logistic_pipeline

from neural_io import arguments,SEEDS,WIDTHS

def specs():
    return [{'id':'N'+str(w)+'_s'+str(seed),'width':w,'seed':seed,'layers':[len(SMALL),w,2],
        'features':list(SMALL)} for w in WIDTHS for seed in SEEDS]

def estimator(spec):
    stages=logistic_pipeline(SMALL).getStages()[:-1]
    learner=MultilayerPerceptronClassifier(featuresCol='features',labelCol='downside_label',
        layers=spec['layers'],seed=spec['seed'],solver='l-bfgs',maxIter=100,tol=1e-6,blockSize=128)
    return Pipeline(stages=stages+[learner])

def logistic_control():
    p=logistic_pipeline(SMALL);p.getStages()[-1].setMaxIter(200)
    return p

def ensemble_id(width):return 'E'+str(width)

def mean_scores(frames):
    if len(frames)!=3:raise ValueError('Exactly three seed members required')
    keys=['Name','anchor_date'];first=frames[0].select(*keys)
    union=None
    for frame in frames:
        if frame.select(*keys).distinct().count()!=frame.count():raise ValueError('Duplicate ensemble member key')
        if first.exceptAll(frame.select(*keys)).limit(1).count() or frame.select(*keys).exceptAll(first).limit(1).count():raise ValueError('Ensemble member coverage differs')
        part=frame.select(*keys,'risk_score');union=part if union is None else union.unionByName(part)
    result=union.groupBy(*keys).agg(F.count('*').alias('_members'),F.round(F.avg('risk_score'),12).alias('risk_score'))
    if result.where('_members!=3').limit(1).count():raise ValueError('Incomplete ensemble')
    return result.drop('_members').withColumn('probability_event',F.col('risk_score'))

def choose(results):
    candidates={r['id']:r['metrics'] for r in results if r['year']==2016 and r['fraction']==.1 and r['id'] in ['E8','E16']}
    if set(candidates)!={'E8','E16'}:raise ValueError('Both architecture ensembles must have validation scores')
    return min(candidates,key=lambda i:(-round(candidates[i]['mean_weekly_ap'],12),candidates[i]['brier'],
        -candidates[i]['recall_at_alert_budget'],i))
