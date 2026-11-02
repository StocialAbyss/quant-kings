"""Five predeclared, independent scalar additions using completed price history."""
from pyspark.sql import Window, functions as F

REGISTERED_UTC = '2026-11-02T12:30:48Z'
REGISTRY = [
    {'id': 'F002', 'feature': 'path_efficiency_20', 'definition': 'Sum of 20 daily close log changes divided by sum of their absolute values; zero for a flat path.', 'hypothesis': 'Steady trends and choppy paths may have different continuation behaviour.'},
    {'id': 'F003', 'feature': 'overnight_log_move_20', 'definition': 'Sum of log(open / previous close) over 20 consecutive completed sessions.', 'hypothesis': 'Overnight and daytime components may have different persistence.'},
    {'id': 'F004', 'feature': 'intraday_log_move_20', 'definition': 'Sum of log(close / open) over 20 consecutive completed sessions.', 'hypothesis': 'Persistent daytime movement may differ from the latest session alone.'},
    {'id': 'F005', 'feature': 'range_position_60', 'definition': '(Latest close - minimum low over 60 sessions) / (maximum high - minimum low); .5 for zero range.', 'hypothesis': 'The position within a historical range may distinguish trends from stretched moves.'},
    {'id': 'F006', 'feature': 'log_volume_persistence_5_20', 'definition': 'Log(mean volume over 5 completed sessions / mean volume over 20 completed sessions).', 'hypothesis': 'Sustained participation may differ from a one-session volume spike.'},
]


def additions(prices):
    w = Window.partitionBy('Name').orderBy('session_id')
    w20, w60 = w.rowsBetween(-19, 0), w.rowsBetween(-59, 0)
    p = prices.withColumn('_close_lag', F.lag('close').over(w))
    p = p.withColumn('_sid_lag', F.lag('session_id').over(w))
    p = p.withColumn('_sid59', F.lag('session_id', 59).over(w))
    consecutive = (F.col('session_id')-F.col('_sid_lag') == 1) & (F.col('_close_lag') > 0)
    p = p.withColumn('_r', F.when(consecutive & (F.col('close') > 0), F.log(F.col('close')/F.col('_close_lag'))))
    p = p.withColumn('_overnight', F.when(consecutive & (F.col('open') > 0), F.log(F.col('open')/F.col('_close_lag'))))
    p = p.withColumn('_intraday', F.when((F.col('close') > 0) & (F.col('open') > 0), F.log(F.col('close')/F.col('open'))))
    valid20 = F.count('_r').over(w20) == 20
    absolute = F.sum(F.abs('_r')).over(w20)
    p = p.withColumn('path_efficiency_20', F.when(valid20, F.when(absolute > 0, F.sum('_r').over(w20)/absolute).otherwise(0.)))
    p = p.withColumn('overnight_log_move_20', F.when(valid20 & (F.count('_overnight').over(w20) == 20), F.sum('_overnight').over(w20)))
    # The common return guard deliberately requires 21 closes for all 20-session additions.
    p = p.withColumn('intraday_log_move_20', F.when(valid20 & (F.count('_intraday').over(w20) == 20), F.sum('_intraday').over(w20)))
    low, high = F.min('low').over(w60), F.max('high').over(w60)
    valid60 = (F.count('close').over(w60) == 60) & (F.col('session_id')-F.col('_sid59') == 59)
    p = p.withColumn('range_position_60', F.when(valid60, F.when(high > low, (F.col('close')-low)/(high-low)).otherwise(.5)))
    v5, v20 = F.avg('volume').over(w.rowsBetween(-4,0)), F.avg('volume').over(w20)
    p = p.withColumn('log_volume_persistence_5_20', F.when(valid20 & (v5 > 0) & (v20 > 0) & (F.count('volume').over(w20) == 20), F.log(v5/v20)))
    return p.select('Name', F.col('date').alias('history_date'), *[x['feature'] for x in REGISTRY])
