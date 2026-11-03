"""A single common market-session execution delay, never a stock-specific fill."""
from pyspark.sql import Window,functions as F


def delayed_quotes(prices,signal_dates):
    calendar=prices.where(F.col('open').isNotNull()&(~F.isnan('open'))&(F.col('open')>0)&(F.abs('open')!=float('inf'))).select('date').distinct()
    calendar=calendar.withColumn('_next_session',F.lead('date').over(Window.orderBy('date')))
    signals=signal_dates.select('anchor_date').distinct().withColumn('year',F.year('anchor_date'))
    signals=signals.withColumn('_last_signal',F.max('anchor_date').over(Window.partitionBy('year')))
    schedule=(signals.join(calendar,signals.anchor_date==calendar.date,'left')
        .withColumn('execution_date',F.when(F.col('anchor_date')==F.col('_last_signal'),F.col('anchor_date')).otherwise(F.col('_next_session')))
        .select('year','anchor_date','execution_date'))
    if schedule.where(F.col('execution_date').isNull()|(F.year('execution_date')!=F.col('year'))|(F.col('execution_date')<F.col('anchor_date'))).limit(1).count():
        raise ValueError('Invalid common execution calendar')
    quotes=(schedule.join(prices,schedule.execution_date==prices.date,'inner')
        .select('Name',F.col('anchor_date').alias('date'),'open'))
    return quotes,schedule
