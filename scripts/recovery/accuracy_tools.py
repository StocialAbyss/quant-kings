"""Complete-coverage mean forecasts and predeclared benchmark strategy names."""
from functools import reduce
from pyspark.sql import functions as F

SEEDS=[1234,2026,3407]


def member_id(config,seed):
    return config+'_seed'+str(seed)


def ensemble_id(config):
    return config+'_mean3'


def mean_forecast(universe,members):
    if len(members)!=3:
        raise ValueError('Exactly three predeclared seed members required')
    keys=['Name','anchor_date']
    expected=universe.select(*keys)
    if expected.distinct().count()!=expected.count():
        raise ValueError('Duplicate forecast universe')
    for frame in members:
        actual=frame.select(*keys)
        if actual.distinct().count()!=actual.count() or actual.exceptAll(expected).limit(1).count() or expected.exceptAll(actual).limit(1).count():
            raise ValueError('Ensemble member does not cover identical cutoff names')
    scores=reduce(lambda a,b:a.unionByName(b),[x.select(*keys,'risk_score') for x in members])
    mean=scores.groupBy(*keys).agg(F.avg('risk_score').alias('risk_score'),F.count('*').alias('_members'))
    if mean.where('_members!=3').limit(1).count():
        raise ValueError('Incomplete ensemble')
    # Fix numerical tie resolution across shuffle orders, far below source-data precision.
    return universe.join(mean.drop('_members'),keys).withColumn('risk_score',F.round('risk_score',12)).withColumn('probability_event',F.col('risk_score'))


def selection_options(configs):
    # Never select the luckiest stochastic seed after seeing validation metrics.
    return [name for config in configs for name in [member_id(config,1234),ensemble_id(config)]]
