"""Predeclared feature sets, temporal training filters, selection and rank blending."""
from datetime import date
from pyspark.sql import functions as F
from features import add_percentile

REGISTERED_UTC='2026-11-02T13:56:52Z'
SMALL_SETS={
    'small3':['relative_move_20','log_relative_volume_20','daily_range'],
    'raw6':['relative_move_5','relative_move_20','relative_move_60','relative_move_60_skip_5','log_relative_volume_20','daily_range'],
    'rank6':['rank_'+x for x in ['relative_move_5','relative_move_20','relative_move_60','relative_move_60_skip_5','log_relative_volume_20','daily_range']],
    'compact6':['relative_move_5','relative_move_20','relative_move_60_skip_5','overnight_log_move_20','intraday_log_move_20','range_position_60'],
}
INTERACTIONS=['trend20_range60','trend5_volume_persistence','trend55_intraday20']


def interaction_columns(frame):
    return (frame.withColumn('trend20_range60',F.col('relative_move_20')*(F.col('range_position_60')-.5))
        .withColumn('trend5_volume_persistence',F.col('relative_move_5')*F.col('log_volume_persistence_5_20'))
        .withColumn('trend55_intraday20',F.col('relative_move_60_skip_5')*F.col('intraday_log_move_20')))


def training(frame,year,months=None):
    p=frame.where((F.col('anchor_date')<F.lit(date(year,1,1)))&(F.col('end_date')<F.lit(date(year,1,1))))
    if months is not None:
        if months not in [12,24]:
            raise ValueError('Only predeclared annual windows')
        p=p.where(F.col('anchor_date')>=F.lit(date(year-months//12,1,1)))
    return p


def choose(records,identities):
    """2016 is deliberately ignored, even if supplied to this function."""
    options=[]
    for identity in identities:
        rows=[x for x in records if x['id']==identity and x['year'] in [2014,2015]]
        if {x['year'] for x in rows}!={2014,2015} or len(rows)!=2:
            raise ValueError('Selection requires both early chronological folds')
        balanced=sum(x['metrics']['balanced_accuracy'] for x in rows)/2
        ic=sum(x['metrics']['mean_ic'] for x in rows)/2
        options.append((-balanced,-ic,identity))
    return min(options)[2]


def blend(frame,alpha):
    """Cross-sectional scores, not calibrated probabilities; ranks use cutoff names."""
    if alpha not in [0.,.1,.25,.5,.75,1.]:
        raise ValueError('Undeclared blend weight')
    p=frame.withColumn('_base_raw',-F.col('relative_move_20'))
    p=add_percentile(p,'_base_raw','_base_rank')
    p=add_percentile(p,'_mlscore','_ml_rank')
    score=(1-alpha)*(F.col('_base_rank')-.5)+alpha*(F.col('_ml_rank')-.5)
    return (p.withColumn('score',score).withColumn('class_score',F.col('past_direction')*F.col('score'))
        .withColumn('decision',(F.col('class_score')>=0).cast('double'))
        .withColumn('prob_cont',F.lit(None).cast('double')))


def good_enough(candidate,baseline,positive_folds,balanced_interval,rank_baseline=None):
    result=(candidate['balanced_accuracy']>baseline['balanced_accuracy']
        and candidate['mean_ic']>baseline['mean_ic'] and positive_folds>=2
        and balanced_interval['lower'] is not None and balanced_interval['lower']>0)
    if rank_baseline is not None:
        result=result and candidate['balanced_accuracy']>rank_baseline['balanced_accuracy'] and candidate['mean_ic']>rank_baseline['mean_ic']
    return bool(result)
