"""Audit/evaluate one preregistered next-session policy, without model refits."""
import argparse
from functools import reduce
import json
from pathlib import Path
from pyspark.sql import SparkSession,Window,functions as F
from review_io import client,verify_inputs,uri,put_json,export_tree,now
from downside_actions import BASE,weekly_policy,execution_quotes
from downside_delayed_policy import delayed_quotes


def main():
    p=argparse.ArgumentParser();p.add_argument('--plan',required=True);p.add_argument('--run-id',required=True)
    p.add_argument('--source-commit',required=True);p.add_argument('--audit-only',action='store_true');p.add_argument('--original-by-year',action='store_true');a=p.parse_args()
    if a.audit_only and a.original_by_year:p.error('Choose audit or original yearly evaluation')
    if not a.run_id.replace('-','').isalnum():p.error('Invalid run id')
    plan=json.loads(Path(a.plan).read_text());s3=client(plan);verify_inputs(s3,plan)
    suffix='policy-yearwise' if a.original_by_year else 'policy-delayed'
    prefix='evidence/downside-actions/'+a.run_id;output='outputs/downside-actions/'+a.run_id+'/'+suffix
    root='/user/hadoop/quant-kings/downside-actions/'+a.run_id+'/'+suffix
    spark=(SparkSession.builder.appName('QuantKings-DelayedPolicy-'+('audit' if a.audit_only else 'evaluate'))
        .config('spark.sql.shuffle.partitions','8').getOrCreate());spark.sparkContext.setLogLevel('WARN')
    response=s3.get_object(Bucket=plan['bucket'],Key=prefix+'/develop.json')
    with response['Body'] as body:frozen=json.loads(body.read())
    selected=frozen['early_selection']['selected'];parts=[];signal_parts=[]
    for year in [2014,2015,2016]:
        for identity in dict.fromkeys([BASE,selected,'historical_sigma']):
            df=spark.read.parquet(uri(plan,'outputs/downside-actions/'+a.run_id+'/develop/reference/'+str(year)+'/'+identity))
            parts.append(df.select('Name','anchor_date','alert').withColumn('strategy',F.lit(identity)).withColumn('year',F.lit(year)))
        base=spark.read.parquet(uri(plan,'outputs/downside-actions/'+a.run_id+'/develop/reference/'+str(year)+'/'+BASE))
        signal_parts.append(base.select('anchor_date'))
        for identity in ['NO_FILTER','CASH_MATCHED']:
            parts.append(base.select('Name','anchor_date').withColumn('alert',F.lit(False)).withColumn('strategy',F.lit(identity)).withColumn('year',F.lit(year)))
    forecasts=reduce(lambda x,y:x.unionByName(y),parts)
    signals=reduce(lambda x,y:x.unionByName(y),signal_parts).distinct()
    clean=spark.read.parquet(uri(plan,plan['cleaned_prices_prefix'])).where((F.year('date')>=2013)&(F.year('date')<=2016))
    raw=(spark.read.option('header','true').schema('date string,open double,high double,low double,close double,volume double,Name string')
        .csv(uri(plan,plan['raw_prices_key'])).withColumn('date',F.to_date('date')).where((F.year('date')>=2013)&(F.year('date')<=2016)))
    prices,quote_audit=execution_quotes(clean,raw)
    if a.original_by_year:
        mapped=prices
        schedule=signals.withColumn('year',F.year('anchor_date')).withColumn('execution_date',F.col('anchor_date'))
    else:mapped,schedule=delayed_quotes(prices,signals)
    report={'run_id':a.run_id,'policy_source_commit':a.source_commit,'model_source_commit':frozen['source_commit'],
        'started_utc':now(),'application_id':spark.sparkContext.applicationId,'audit_only':a.audit_only,
        'original_open_policy_status':frozen['business_audit']['status'],'execution_quote_audit':quote_audit,
        'selection_unchanged':frozen['early_selection'],'new_model_fits':0,
        'rule':'All active signals execute at next common market session open; final annual cutoff liquidates at that cutoff open. No stock-specific date selection, price filling or future-outcome deletion.',
        'execution_schedule':[r.asDict() for r in schedule.orderBy('anchor_date').collect()]}
    # Availability audit performs no return/fee/wealth calculations.
    nexts=schedule.select('anchor_date',F.lead('anchor_date').over(Window.partitionBy('year').orderBy('anchor_date')).alias('next_date'))
    required=(forecasts.join(nexts,'anchor_date').where(F.col('next_date').isNotNull()).select('Name','anchor_date','next_date').distinct())
    q=mapped.select('Name',F.col('date').alias('anchor_date'),F.col('open').alias('entry'))
    z=mapped.select('Name',F.col('date').alias('next_date'),F.col('open').alias('exit'))
    needed=required.join(q,['Name','anchor_date'],'left').join(z,['Name','next_date'],'left')
    bad=F.lit(False)
    for c in ['entry','exit']:bad=bad|F.col(c).isNull()|F.isnan(c)|(F.col(c)<=0)|(F.abs(c)==float('inf'))
    missing=needed.where(bad)
    report['required_distinct_holding_keys']=needed.count();report['missing_distinct_holding_keys']=missing.count()
    if a.audit_only:
        report['status']='completed_delayed_quote_availability_audit'
        report['scope']='Availability only; portfolio returns not computed'
        put_json(s3,plan,prefix+'/delayed-quote-audit.json',report)
    elif a.original_by_year:
        report['rule']='Original recorded-open policy, one independent ledger per study year. Quote-incomplete years explicitly unavailable; no stock or interval removed from any reported yearly ledger.'
        all_results=[];all_weekly=[];year_audits={}
        for year in [2014,2015,2016]:
            ledger,summary,audit,missing=weekly_policy(forecasts.where(F.col('year')==year),mapped)
            year_audits[str(year)]=audit
            if ledger is None:
                missing.write.parquet(root+'/unavailable/'+str(year))
                continue
            ledger=ledger.withColumn('execution_date',F.col('anchor_date'))
            summary=summary.withColumn('first_execution',F.col('first_rebalance')).withColumn('last_execution',F.col('last_rebalance'))
            ledger.write.parquet(root+'/ledger/'+str(year));summary.write.parquet(root+'/summary/'+str(year))
            all_results += [r.asDict() for r in summary.orderBy('strategy','cost_bps').collect()]
            all_weekly += [r.asDict() for r in ledger.select('strategy','year','anchor_date','execution_date','next_date','cost_bps','net_interval_return','wealth_before','wealth_after_cost','wealth_end','equity_weight','turnover','q','gross_factor').orderBy('strategy','cost_bps','anchor_date').collect()]
            ledger.unpersist()
        available=[int(y) for y,v in year_audits.items() if v['missing_execution_rows']==0]
        blocked=[int(y) for y,v in year_audits.items() if v['missing_execution_rows']>0]
        report['business_audit']={'status':'completed_original_policy_with_explicit_blocked_years','available_years':available,'blocked_years':blocked,
            'required_holding_rows':sum(v['required_holding_rows'] for v in year_audits.values()),
            'missing_execution_rows':sum(v['missing_execution_rows'] for v in year_audits.values()),
            'price_jump_rows':sum(v['price_jump_rows'] for v in year_audits.values()),'year_audits':year_audits,
            'policy':report['rule'],'primary_cost_bps':10,'cost_sensitivities_bps':[0,5,10,25],
            'scope':'Available years reported separately; no pooled all-years performance claim. 2016 remains the prespecified main comparison.'}
        report['business_results']=all_results;report['business_weekly']=all_weekly
        report['status']='completed_original_policy_available_years_no_model_refits'
        report['exported_files']=export_tree(s3,plan,root,output)
        put_json(s3,plan,prefix+'/policy-supplement.json',report)
    else:
        if report['missing_distinct_holding_keys']:
            raise ValueError('Delayed policy still lacks required quotes; no results computed')
        ledger,summary,audit,missing=weekly_policy(forecasts,mapped)
        if ledger is None:raise ValueError('Strict policy failed despite preaudit')
        audit.update({'status':'completed_strict_next_session_quotes',
            'policy':report['rule'],'valuation':'Non-overlapping next-session open intervals; weekly observed drawdown including costs; no dividends or intraperiod drawdown',
            'original_open_policy_status':frozen['business_audit']['status']})
        ledger=ledger.join(schedule.select('anchor_date','execution_date'),'anchor_date')
        periods=schedule.groupBy('year').agg(F.min('execution_date').alias('first_execution'),F.max('execution_date').alias('last_execution'))
        summary=summary.join(periods,'year')
        schedule.write.mode('overwrite').parquet(root+'/execution_schedule')
        ledger.write.parquet(root+'/weekly_ledger');summary.write.parquet(root+'/summary')
        report['business_audit']=audit
        report['business_results']=[r.asDict() for r in summary.orderBy('year','strategy','cost_bps').collect()]
        report['business_weekly']=[r.asDict() for r in ledger.select('strategy','year','anchor_date','execution_date','next_date','cost_bps','net_interval_return','wealth_before','wealth_after_cost','wealth_end','equity_weight','turnover','q','gross_factor').orderBy('year','strategy','cost_bps','anchor_date').collect()]
        report['exported_files']=export_tree(s3,plan,root,output)
        report['status']='completed_fixed_delayed_policy_no_model_refits'
        put_json(s3,plan,prefix+'/policy-supplement.json',report)
    verify_inputs(s3,plan);print(json.dumps({k:v for k,v in report.items() if k not in ['business_weekly','business_results','execution_schedule','exported_files']}));spark.stop()


if __name__=='__main__':main()
