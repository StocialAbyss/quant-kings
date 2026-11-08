"""Closing-price downside labels and strictly matured historical risk features."""
from pyspark.sql import Window,functions as F

REGISTERED_UTC='2026-11-02T15:01:11Z'
HORIZON=20
LOSS=-.05
SMALL=['raw_move_5','raw_move_20','sigma_20','downside_deviation_20','drawdown_60',
       'log_relative_volume_20','daily_range','history_event_frequency_60']
EXPANDED=SMALL+['raw_move_60','relative_move_5','relative_move_20','negative_day_fraction_20',
                'intraday_log_move','overnight_gap']


def forward_labels(prices):
    w=Window.partitionBy('Name').orderBy('session_id')
    future=w.rowsBetween(0,HORIZON-1)
    p=prices.withColumn('label_end_date',F.lead('date',HORIZON-1).over(w))
    p=p.withColumn('label_end_session_id',F.lead('session_id',HORIZON-1).over(w))
    complete=(F.count('close').over(future)==HORIZON)&(F.col('label_end_session_id')-F.col('session_id')==HORIZON-1)&(F.col('open')>0)
    p=p.withColumn('label_complete',complete)
    p=p.withColumn('minimum_close_ratio',F.when(complete,F.min('close').over(future)/F.col('open')-1))
    p=p.withColumn('downside_label',F.when(complete,(F.col('minimum_close_ratio')<=LOSS).cast('double')))
    prior=F.lag('close').over(w)
    prior_sid=F.lag('session_id').over(w)
    p=p.withColumn('_jump',F.when(F.col('session_id')-prior_sid==1,(F.abs(F.col('close')/prior-1)>.4).cast('int')).otherwise(0))
    p=p.withColumn('source_jump_window',F.max('_jump').over(future).cast('boolean'))
    return p.select('Name',F.col('date').alias('anchor_date'),'label_end_date','label_end_session_id',
                    'label_complete','downside_label','minimum_close_ratio','source_jump_window')


def historical_features(prices):
    w=Window.partitionBy('Name').orderBy('session_id')
    p=prices
    for lag in [1,5,20,60]:
        p=p.withColumn('_c'+str(lag),F.lag('close',lag).over(w)).withColumn('_sid'+str(lag),F.lag('session_id',lag).over(w))
    p=p.withColumn('_r',F.when(F.col('session_id')-F.col('_sid1')==1,F.log(F.col('close')/F.col('_c1'))))
    for lag in [5,20,60]:
        p=p.withColumn('raw_move_'+str(lag),F.when(F.col('session_id')-F.col('_sid'+str(lag))==lag,F.log(F.col('close')/F.col('_c'+str(lag)))))
    past20=w.rowsBetween(-19,0)
    valid20=F.count('_r').over(past20)==20
    p=p.withColumn('sigma_20',F.when(valid20,F.stddev_samp('_r').over(past20)))
    p=p.withColumn('downside_deviation_20',F.when(valid20,F.sqrt(F.avg(F.least(F.col('_r'),F.lit(0.))**2).over(past20))))
    p=p.withColumn('negative_day_fraction_20',F.when(valid20,F.avg((F.col('_r')<0).cast('double')).over(past20)))
    p=p.withColumn('drawdown_60',F.when(F.col('session_id')-F.col('_sid60')==60,F.col('close')/F.max('close').over(w.rowsBetween(-59,0))-1))
    p=p.withColumn('intraday_log_move',F.log(F.col('close')/F.col('open')))
    p=p.withColumn('overnight_gap',F.when(F.col('session_id')-F.col('_sid1')==1,F.log(F.col('open')/F.col('_c1'))))
    # One historical event becomes observable on its full 20-session end date.
    matured=forward_labels(prices).where('label_complete').select('Name',F.col('label_end_session_id').alias('session_id'),
        F.col('label_end_date').alias('_maturity_date'),F.col('downside_label').alias('_matured_event'))
    p=p.join(matured,['Name','session_id'],'left')
    recent=w.rowsBetween(-59,0)
    p=p.withColumn('history_event_count_60',F.count('_matured_event').over(recent))
    p=p.withColumn('history_event_frequency_60',F.when(F.col('history_event_count_60')>=20,F.avg('_matured_event').over(recent)))
    p=p.withColumn('latest_maturity_date',F.max('_maturity_date').over(recent))
    return p.select('Name',F.col('date').alias('history_date'),'raw_move_5','raw_move_20','raw_move_60',
        'sigma_20','downside_deviation_20','negative_day_fraction_20','drawdown_60','intraday_log_move','overnight_gap',
        'history_event_frequency_60','history_event_count_60','latest_maturity_date')


def make_universe(audit,prices):
    # Reuse only known-at-cutoff audit fields. Old future labels/acceptance do not select this task.
    eligible=audit.where(F.col('preparation_status')!='history_warmup_gap_or_missing').select(
        'Name','anchor_date','history_date','relative_move_5','relative_move_20','log_relative_volume_20','daily_range')
    return (eligible.join(historical_features(prices),['Name','history_date'],'left')
        .join(forward_labels(prices),['Name','anchor_date'],'left'))


def realised(frame,year):
    return frame.where(F.col('label_complete')&(F.col('label_end_date')<F.lit(str(year+1)+'-01-01').cast('date')))


def training(frame,validation_year):
    boundary=F.lit(str(validation_year)+'-01-01').cast('date')
    return frame.where(F.col('label_complete')&(F.col('anchor_date')<boundary)&(F.col('label_end_date')<boundary))
