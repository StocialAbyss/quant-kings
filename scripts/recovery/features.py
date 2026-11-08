"""Cutoff-safe feature ranks and continuation/reversal development labels."""
from pyspark.sql import Window, functions as F


def add_percentile(frame, column, output):
    week=Window.partitionBy('anchor_date')
    ordered=week.orderBy(column)
    ties=Window.partitionBy('anchor_date',column)
    return frame.withColumn(output,(F.rank().over(ordered)+(F.count('*').over(ties)-1)/2.-1)/
                            (F.count('*').over(week)-1))


def rank_data(frame, features):
    # History eligibility is known at cutoff. Missing future labels must not move feature ranks.
    result=frame.where(F.col('preparation_status')!='history_warmup_gap_or_missing')
    for name in features:
        result=add_percentile(result,name,'rank_'+name)
    result=result.where(F.col('preparation_status')=='accepted')
    result=result.where((F.col('relative_move_5')!=0)&(F.col('target')!=0))
    result=add_percentile(result,'target','rank_label')
    result=result.withColumn('past_direction',F.when(F.col('relative_move_5')>0,1.).otherwise(-1.))
    result=result.withColumn('label',(F.col('past_direction')*F.col('target')>0).cast('double'))
    for name in features:
        result=result.withColumn('rank_'+name,F.col('rank_'+name)-.5)
        result=result.withColumn('direction_'+name,F.col('past_direction')*F.col('rank_'+name))
    return result


def fold_data(frame, train_end, validation_year):
    train=frame.where((F.year('anchor_date')<=train_end)&(F.year('end_date')<=train_end))
    validation=frame.where((F.year('anchor_date')==validation_year)&(F.year('end_date')==validation_year))
    return train,validation
