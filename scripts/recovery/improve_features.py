"""Past-only daily feature additions and cutoff-universe scoring helpers."""
from pyspark.sql import Window, functions as F
from features import add_percentile

EXTRA=['relative_move_1','relative_move_10','sigma_20','scaled_move_5','scaled_move_20',
       'intraday_log_move','close_location','move5_volume']


def daily_additions(prices):
    w=Window.partitionBy('Name').orderBy('session_id')
    p=prices
    for k in [1,10,20,60]:
        p=p.withColumn('_close'+str(k),F.lag('close',k).over(w)).withColumn('_sid'+str(k),F.lag('session_id',k).over(w))
    p=p.withColumn('_r1',F.when(F.col('session_id')-F.col('_sid1')==1,F.log(F.col('close')/F.col('_close1'))))
    p=p.withColumn('_r10',F.log(F.col('close')/F.col('_close10')))
    p=p.withColumn('sigma_20',F.stddev_samp('_r1').over(w.rowsBetween(-19,0)))
    p=p.withColumn('_preceding_volume',F.avg('volume').over(w.rowsBetween(-20,-1)))
    p=p.withColumn('_past_eligible',(F.col('session_id')-F.col('_sid60')==60)&(F.col('volume')>0)&(F.col('_preceding_volume')>0))
    cross=Window.partitionBy('date')
    for n in ['1','10']:
        p=p.withColumn('relative_move_'+n,F.col('_r'+n)-F.avg(F.when(F.col('_past_eligible'),F.col('_r'+n))).over(cross))
    p=p.withColumn('intraday_log_move',F.log(F.col('close')/F.col('open')))
    p=p.withColumn('close_location',F.when(F.col('high')>F.col('low'),(F.col('close')-F.col('low'))/(F.col('high')-F.col('low'))).otherwise(.5))
    p=p.withColumn('neutral_range',F.col('high')==F.col('low'))
    p=p.withColumn('neutral_scale',F.col('sigma_20')<=1e-12)
    return p.select('Name',F.col('date').alias('history_date'),'relative_move_1','relative_move_10','sigma_20',
                    'intraday_log_move','close_location','neutral_range','neutral_scale')


def feature_universe(audit,prices,original_features):
    p=audit.where(F.col('preparation_status')!='history_warmup_gap_or_missing')
    # Original ranks are computed before outcome availability is inspected.
    for name in original_features:p=add_percentile(p,name,'rank_'+name)
    p=p.where(F.col('relative_move_5')!=0)
    p=p.withColumn('past_direction',F.when(F.col('relative_move_5')>0,1.).otherwise(-1.))
    for name in original_features:
        p=p.withColumn('rank_'+name,F.col('rank_'+name)-.5)
        p=p.withColumn('direction_'+name,F.col('past_direction')*F.col('rank_'+name))
    p=p.join(daily_additions(prices),['Name','history_date'],'left')
    for k in [5,20]:
        p=p.withColumn('scaled_move_'+str(k),F.when(F.col('sigma_20')>1e-12,F.col('relative_move_'+str(k))/(F.col('sigma_20')*F.sqrt(F.lit(float(k))))).otherwise(0.))
    p=p.withColumn('move5_volume',F.col('relative_move_5')*F.col('log_relative_volume_20'))
    p=p.withColumn('label',(F.col('past_direction')*F.col('target')>0).cast('double'))
    return p.withColumn('up_label',(F.col('target')>0).cast('double'))


def observed(frame,year=None):
    p=frame.where((F.col('preparation_status')=='accepted')&(F.col('target')!=0))
    if year is not None:p=p.where(F.year('end_date')<=year)
    return p


def score_direct(model,frame):
    p=model.transform(frame)
    extract=F.udf(lambda value:float(value[1]),'double')
    p=p.withColumn('score',extract('probability'))
    p=p.withColumn('prob_cont',F.when(F.col('past_direction')>0,F.col('score')).otherwise(1-F.col('score')))
    return p.withColumn('class_score',F.col('prob_cont')).withColumn('decision',(F.col('prob_cont')>=.5).cast('double'))


def mark_selective(frame,fraction=.2,baseline=False):
    # Apply to the cutoff-eligible universe, including unavailable outcomes.
    conviction=F.abs('score') if baseline else F.abs(F.col('score')-.5)
    w=Window.partitionBy('anchor_date')
    p=frame.withColumn('_conviction',conviction)
    return p.withColumn('selected',F.row_number().over(w.orderBy(F.desc('_conviction'),F.asc('Name')))<=F.ceil(F.count('*').over(w)*fraction))
