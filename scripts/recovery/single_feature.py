"""One scalar addition at a time; historical consistency has no target dependency."""
from pyspark.sql import Window, functions as F

FEATURE = 'positive_day_fraction_20'


def consistency(prices):
    w = Window.partitionBy('Name').orderBy('session_id')
    p = prices.withColumn('_prior_close', F.lag('close').over(w))
    p = p.withColumn('_prior_sid', F.lag('session_id').over(w))
    valid = (F.col('session_id') - F.col('_prior_sid') == 1) & (F.col('close') > 0) & (F.col('_prior_close') > 0)
    p = p.withColumn('_positive', F.when(valid, (F.col('close') > F.col('_prior_close')).cast('double')))
    recent = w.rowsBetween(-19, 0)
    # Flat days count in the denominator but are not positive. Gaps are never bridged.
    p = p.withColumn(FEATURE, F.when(F.count('_positive').over(recent) == 20, F.avg('_positive').over(recent)))
    return p.select('Name', F.col('date').alias('history_date'), FEATURE)
