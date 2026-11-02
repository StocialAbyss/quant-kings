"""Cutoff-selected source-price and first-order cost diagnostics, not verified investment returns."""
import json
import math
import time
from pyspark.sql import SparkSession,Window,functions as F
from review_io import arguments,client,now,uri,put_json


def portfolio_weeks(audit,forecasts,fraction=.1):
    week=Window.partitionBy('anchor_date')
    f=forecasts.select('Name','anchor_date','score')
    f=f.withColumn('_n',F.count('*').over(week)).withColumn('_k',F.ceil(F.col('_n')*fraction))
    f=f.withColumn('_position',F.row_number().over(week.orderBy(F.desc('score'),F.asc('Name'))))
    f=f.withColumn('weight',F.when(F.col('_position')<=F.col('_k'),1/F.col('_k')).otherwise(0.))
    f=f.withColumn('benchmark_weight',1/F.col('_n'))
    grid=audit.select('Name','anchor_date','end_date','source_log_ratio').join(f.select('Name','anchor_date','weight','benchmark_weight'),['Name','anchor_date'],'left')
    grid=grid.fillna({'weight':0.,'benchmark_weight':0.}).withColumn('_r',F.exp('source_log_ratio')-1)
    current=grid.groupBy('anchor_date').agg(F.first('end_date').alias('end_date'),
        F.sum(F.when(F.col('weight')>0,F.col('weight')*F.col('_r')).otherwise(0.)).alias('_gross'),
        F.sum(F.when(F.col('benchmark_weight')>0,F.col('benchmark_weight')*F.col('_r')).otherwise(0.)).alias('_bench'),
        F.sum(((F.col('weight')>0)&F.col('_r').isNull()).cast('int')).alias('unpriced_holdings'),
        F.sum(((F.col('benchmark_weight')>0)&F.col('_r').isNull()).cast('int')).alias('unpriced_benchmark'))
    current=current.withColumn('gross',F.when(F.col('unpriced_holdings')==0,F.col('_gross')))
    current=current.withColumn('benchmark_gross',F.when(F.col('unpriced_benchmark')==0,F.col('_bench')))
    dates=Window.orderBy('anchor_date')
    current=current.withColumn('_prev_gross',F.lag('gross').over(dates)).withColumn('_prev_bench',F.lag('benchmark_gross').over(dates))
    grid=grid.join(current.select('anchor_date','_prev_gross','_prev_bench'),'anchor_date')
    stock=Window.partitionBy('Name').orderBy('anchor_date')
    grid=grid.withColumn('_prev_r',F.lag('_r').over(stock))
    for weight,prior,output in [('weight','_prev_gross','gross_traded_notional'),('benchmark_weight','_prev_bench','benchmark_traded_notional')]:
        p='_previous_'+weight;d='_drift_'+weight
        grid=grid.withColumn(p,F.coalesce(F.lag(weight).over(stock),F.lit(0.)))
        grid=grid.withColumn(d,F.when(F.col(p)==0,F.lit(0.)).otherwise(F.col(p)*(1+F.col('_prev_r'))/(1+F.col(prior))))
        agg=grid.groupBy('anchor_date').agg(F.sum(F.abs(F.col(weight)-F.col(d))).alias('_turn'),F.sum(F.col(d).isNull().cast('int')).alias('_bad'))
        current=current.join(agg.select('anchor_date',F.when(F.col('_bad')==0,F.col('_turn')).alias(output)),'anchor_date')
    return current.select('anchor_date','end_date','gross','benchmark_gross','gross_traded_notional',
                          'benchmark_traded_notional','unpriced_holdings','unpriced_benchmark')


def main():
    args,plan=arguments(__doc__);s3=client(plan);start=time.monotonic()
    response=s3.get_object(Bucket=plan['bucket'],Key='evidence/improvement/'+args.run_id+'/develop.json')
    with response['Body'] as body:development=json.loads(body.read())
    if development['status']!='completed_development_no_2017':raise ValueError('Development must finish first')
    spark=SparkSession.builder.appName('QuantKings-SourcePrice-Diagnostics').config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    audit=spark.read.parquet(uri(plan,plan['price_audit_prefix'])).where((F.year('anchor_date')==2016)&(F.year('end_date')==2016)).cache()
    ids=sorted({r['id'] for r in development['results'] if r['year']==2016})
    weeks=[]
    for identity in ids:
        forecast=spark.read.parquet(uri(plan,'outputs/improvement/'+args.run_id+'/develop/reference/'+identity)).join(audit.select('Name','anchor_date'),['Name','anchor_date'])
        rows=portfolio_weeks(audit,forecast,plan['shortlist_fraction']).orderBy('anchor_date').collect()
        weeks += [{'id':identity,**r.asDict()} for r in rows]
    def complete(r):return all(r[k] is not None and math.isfinite(r[k]) for k in ['gross','benchmark_gross','gross_traded_notional','benchmark_traded_notional'])
    common=set.intersection(*[{str(r['anchor_date']) for r in weeks if r['id']==identity and complete(r)} for identity in ids])
    summaries=[]
    for identity in ids:
        rows=[r for r in weeks if r['id']==identity and str(r['anchor_date']) in common]
        for bps in [0,5,10,25]:
            rate=bps/10000.
            summaries.append({'id':identity,'one_way_assumed_cost_bps':bps,'common_priced_weeks':len(rows),
                'mean_source_price_change':sum(r['gross'] for r in rows)/len(rows) if rows else None,
                'mean_gross_traded_notional':sum(r['gross_traded_notional'] for r in rows)/len(rows) if rows else None,
                'mean_first_order_cost_adjusted_excess':sum((r['gross']-rate*r['gross_traded_notional'])-(r['benchmark_gross']-rate*r['benchmark_traded_notional']) for r in rows)/len(rows) if rows else None})
    record={'source_commit':args.source_commit,'run_id':args.run_id,'application_id':spark.sparkContext.applicationId,
        'completed_utc':now(),'elapsed_seconds':time.monotonic()-start,'year':2016,'test_2017_evaluated':False,
        'policy':'Equal weight ceil(top 10 percent) of cutoff-eligible forecasts; fully invested long-only; ticker ties; no selection by future availability.',
        'cost_convention':'Assumed cost times gross absolute stock notional bought plus sold; initial entry counted; previous weights drift by observed source-price changes. First-order fee deduction, not a fully self-financing execution simulation.',
        'limitations':'Source-price diagnostics only; dividends, full corporate-action adjustment, investability and actual execution costs are unverified. No wealth compounding or profitability claim. Missing held/benchmark outcomes and subsequent unknown drift are retained as unpriced; all comparisons use common fully priced weeks.',
        'common_priced_dates':sorted(common),'summaries':summaries,'weekly':weeks}
    put_json(s3,plan,'evidence/improvement/'+args.run_id+'/price-diagnostics.json',record)
    spark.stop()


if __name__=='__main__':main()
