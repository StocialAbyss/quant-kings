"""Causal basket context, monthly maturity guards and a fixed weekly cash policy."""
from datetime import date
import math
from pyspark.ml import Pipeline
from pyspark.ml.feature import SQLTransformer
from pyspark.sql import Window,functions as F,types as T
from downside_features import SMALL
from downside_refinement import pipeline as original_pipeline

BASE='A0_original8'
CONTEXT='A1_basket_stress'
CONTROL='B1_log_sigma_only'
MONTHLY='M1_monthly_expanding'
INTERACTION='sigma_x_basket_negative20'


def add_context(frame):
    w=Window.partitionBy('anchor_date')
    return (frame.withColumn('basket_negative_fraction_20',F.avg((F.col('raw_move_20')<0).cast('double')).over(w))
        .withColumn('basket_names',F.count('*').over(w))
        .withColumn('basket_latest_history',F.max('history_date').over(w)))


def pipeline(features):
    stages=original_pipeline(features).getStages()
    if INTERACTION in features:
        stages=[SQLTransformer(statement='SELECT *, sigma_20 * basket_negative_fraction_20 AS '+INTERACTION+' FROM __THIS__')]+stages
    return Pipeline(stages=stages)


def matured_training(frame,origin):
    boundary=F.lit(origin).cast('date')
    return frame.where(F.col('label_complete')&(F.col('anchor_date')<boundary)&(F.col('label_end_date')<boundary))


def transaction_solution(positions,bps):
    """Exact self-financing post-fee target weights, using a contraction solver."""
    rate=float(bps)/10000.;q=1.
    weights=[(float(p['target']),float(p['previous'])) for p in positions]
    for _ in range(10):q=1.-rate*math.fsum(abs(q*t-p) for t,p in weights)
    turnover=math.fsum(abs(q*t-p) for t,p in weights)
    return (float(q),float(turnover),float(abs(q-(1-rate*turnover))))


def execution_quotes(cleaned,raw):
    """Recover valid opens from the same corpus without requiring valid high/low."""
    raw=raw.select('Name','date','open')
    valid=F.col('Name').isNotNull()&F.col('date').isNotNull()&F.col('open').isNotNull()&(~F.isnan('open'))&(F.col('open')>0)&(F.abs('open')!=float('inf'))
    rejected=raw.where(~valid).count();raw=raw.where(valid)
    if raw.groupBy('Name','date').agg(F.countDistinct('open').alias('n')).where('n>1').limit(1).count():raise ValueError('Conflicting raw execution opens')
    raw=raw.dropDuplicates(['Name','date'])
    joined=cleaned.select('Name','date',F.col('open').alias('clean_open')).join(raw.withColumnRenamed('open','raw_open'),['Name','date'],'full')
    mismatch=joined.where(F.col('clean_open').isNotNull()&F.col('raw_open').isNotNull()&(F.abs(F.col('clean_open')-F.col('raw_open'))>1e-8))
    if mismatch.limit(1).count():raise ValueError('Execution source prices disagree')
    audit={'invalid_raw_open_rows':rejected,'raw_only_quote_rows':joined.where('clean_open is null and raw_open is not null').count(),
        'rule':'Use cleaned open where present; otherwise valid opening quote from the exact same raw corpus CSV. No external source, label-based selection or invented quote.'}
    return joined.select('Name','date',F.coalesce('clean_open','raw_open').alias('open')),audit


def weekly_policy(forecasts,prices,costs=(0,5,10,25)):
    """Single long-only ledger per strategy/year; missing execution quotes block it."""
    keys=['strategy','year','anchor_date']
    calendar=forecasts.select('year','anchor_date').distinct()
    order=Window.partitionBy('year').orderBy('anchor_date')
    calendar=calendar.withColumn('next_date',F.lead('anchor_date').over(order))
    week=Window.partitionBy(*keys)
    targets=(forecasts.join(calendar,['year','anchor_date'])
        .withColumn('_n',F.count('*').over(week))
        .withColumn('target',F.when(F.col('next_date').isNull(),0.)
            .when(F.col('strategy')=='NO_FILTER',1./F.col('_n'))
            .when(F.col('strategy')=='CASH_MATCHED',(1.-F.ceil(.1*F.col('_n'))/F.col('_n'))/F.col('_n'))
            .otherwise(F.when(F.col('alert'),0.).otherwise(1./F.col('_n')))))
    quotes=prices.select('Name',F.col('date').alias('_date'),F.col('open').alias('_open'))
    if quotes.groupBy('Name','_date').count().where('count>1').limit(1).count():raise ValueError('Duplicate execution quotes')
    holdings=targets.where(F.col('next_date').isNotNull())
    holdings=(holdings.join(quotes.select('Name',F.col('_date').alias('anchor_date'),F.col('_open').alias('entry_open')),['Name','anchor_date'],'left')
        .join(quotes.select('Name',F.col('_date').alias('next_date'),F.col('_open').alias('exit_open')),['Name','next_date'],'left')).cache()
    bad=F.lit(False)
    for column in ['entry_open','exit_open']:
        bad=bad|F.col(column).isNull()|F.isnan(column)|(F.abs(column)==float('inf'))|(F.col(column)<=0)
    missing=holdings.where(bad)
    nmissing=missing.count()
    audit={'required_holding_rows':holdings.count(),'missing_execution_rows':nmissing,
        'price_jump_rows':holdings.where(F.abs(F.col('exit_open')/F.col('entry_open')-1)>.4).count(),
        'policy':'Weekly rebalance at recorded opens; top-10% alerts held as zero-yield cash; no redistribution. Last annual cutoff liquidates. No future-outcome filtering.',
        'valuation':'Non-overlapping open-to-next-open intervals; weekly observed drawdown including costs; no dividends, financing or intraperiod drawdown',
        'primary_cost_bps':10,'cost_sensitivities_bps':list(costs)}
    if nmissing:
        audit['status']='blocked_missing_execution_quotes_no_silent_row_deletion'
        audit['missing_by_year']=[x.asDict() for x in missing.groupBy('year').count().collect()]
        holdings.unpersist()
        return None,None,audit,missing
    quoted_holdings=holdings
    holdings=holdings.withColumn('_ratio',F.col('exit_open')/F.col('entry_open'))
    factors=holdings.groupBy(*keys).agg((1.-F.sum('target')+F.sum(F.col('target')*F.col('_ratio'))).alias('gross_factor'),F.sum('target').alias('equity_weight'))
    previous=(holdings.join(factors,keys).select('strategy','year',F.col('next_date').alias('anchor_date'),'Name',
        (F.col('target')*F.col('_ratio')/F.col('gross_factor')).alias('previous')))
    desired=targets.select(*keys,'Name','target')
    positions=(desired.join(previous,keys+['Name'],'full').fillna({'target':0.,'previous':0.})).cache()
    totals=positions.groupBy(*keys).agg(F.sum('target').alias('equity_weight'),F.sum('previous').alias('previous_equity'),
        F.collect_list(F.struct('target','previous')).alias('_positions'))
    if totals.where('(equity_weight < -1e-10) or (equity_weight>1.0000000001) or (previous_equity>1.0000000001)').limit(1).count():raise ValueError('Invalid portfolio weights')
    spark=forecasts.sparkSession
    cost_frame=spark.createDataFrame([(int(x),) for x in costs],'cost_bps int')
    schema=T.StructType([T.StructField('q',T.DoubleType()),T.StructField('turnover',T.DoubleType()),T.StructField('residual',T.DoubleType())])
    solve=F.udf(transaction_solution,schema)
    ledger=(totals.crossJoin(F.broadcast(cost_frame)).withColumn('_cost',solve('_positions','cost_bps'))
        .select(*keys,'cost_bps','equity_weight','_cost.*')
        .join(factors.select(*keys,'gross_factor'),keys,'left').fillna({'gross_factor':1.})
        .join(calendar,['year','anchor_date']))
    if ledger.where((F.col('q')<=0)|(F.col('q')>1.0000000001)|(F.col('residual')>1e-12)|(F.col('gross_factor')<=0)).limit(1).count():raise ValueError('Invalid portfolio factors or fee solution')
    order=Window.partitionBy('strategy','year','cost_bps').orderBy('anchor_date')
    past=order.rowsBetween(Window.unboundedPreceding,-1)
    ledger=(ledger.withColumn('_factor',F.col('q')*F.col('gross_factor'))
        .withColumn('wealth_before',F.exp(F.coalesce(F.sum(F.log('_factor')).over(past),F.lit(0.))))
        .withColumn('wealth_after_cost',F.col('wealth_before')*F.col('q'))
        .withColumn('wealth_end',F.col('wealth_after_cost')*F.col('gross_factor'))
        .withColumn('net_interval_return',F.col('_factor')-1)
        .withColumn('_past_peak',F.greatest(F.lit(1.),F.max('wealth_end').over(past)))
        .withColumn('_end_peak',F.greatest(F.lit(1.),F.max('wealth_end').over(order.rowsBetween(Window.unboundedPreceding,Window.currentRow))))
        .withColumn('drawdown_after_cost',F.col('wealth_after_cost')/F.col('_past_peak')-1)
        .withColumn('drawdown_end',F.col('wealth_end')/F.col('_end_peak')-1)).cache()
    summary=ledger.groupBy('strategy','year','cost_bps').agg(
        F.max(F.struct('anchor_date','wealth_end')).alias('_last'),
        F.min('anchor_date').alias('first_rebalance'),F.max('anchor_date').alias('last_rebalance'),
        F.min(F.least('drawdown_after_cost','drawdown_end')).alias('weekly_observed_max_drawdown'),
        F.min(F.when(F.col('next_date').isNotNull(),F.col('net_interval_return'))).alias('worst_week'),
        F.sum(F.when(F.col('next_date').isNotNull()&(F.col('net_interval_return')<=-.05),1).otherwise(0)).alias('weeks_losing_at_least_5pct'),
        F.sum('turnover').alias('one_way_turnover_sum'),
        F.avg(F.when(F.col('next_date').isNotNull(),F.col('equity_weight'))).alias('mean_equity_weight'),
        F.sum(F.col('next_date').isNotNull().cast('long')).alias('holding_intervals'),
        F.max('residual').alias('max_fee_solver_residual')).withColumn('net_price_return',F.col('_last.wealth_end')-1).drop('_last')
    audit.update({'status':'completed_strict_quotes','strategies':[r.strategy for r in forecasts.select('strategy').distinct().collect()],
        'max_fee_solver_residual':ledger.agg(F.max('residual')).first()[0]})
    positions.unpersist();quoted_holdings.unpersist()
    return ledger,summary,audit,None
