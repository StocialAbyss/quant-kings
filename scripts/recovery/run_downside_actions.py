"""Final bounded context/frequency experiment and fixed business-policy evaluation."""
from datetime import date
import json
import time
from functools import reduce
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession,functions as F
from review_io import arguments,client,now,uri,verify_inputs,put_json,export_tree
from downside_features import SMALL,EXPANDED,HORIZON,LOSS,realised
from downside_metrics import alerts,weekly,summary,rank_metrics
from run_downside import HEURISTICS,score_model,score_baseline
from downside_refinement import decide
from downside_actions import BASE,CONTEXT,CONTROL,MONTHLY,INTERACTION,add_context,pipeline,matured_training,weekly_policy,execution_quotes
from metrics import block_interval


def main():
    args,plan=arguments(__doc__);s3=client(plan);verify_inputs(s3,plan);clock=time.monotonic()
    if HORIZON!=20 or LOSS!=-.05 or plan['fit_cap']!=42 or plan['review_fraction']!=.1:
        raise ValueError('Registered action protocol changed')
    spark=(SparkSession.builder.appName('QuantKings-DownsideActions-'+args.phase)
        .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence='evidence/downside-actions/'+args.run_id;prefix='outputs/downside-actions/'+args.run_id+'/'+args.phase
    root='/user/hadoop/quant-kings/downside-actions/'+args.run_id+'/'+args.phase
    report={'run_id':args.run_id,'source_commit':args.source_commit,'started_utc':now(),'phase':args.phase,
        'application_id':spark.sparkContext.applicationId,'plan':plan,'results':[],'weekly':[],'fits':[],
        'fit_cases':[],'models':{},'monthly_schedules':{},'calibration':{},'test_2017_evaluated':False,
        'default_model_changed':False,'scope':plan['scope']}
    raw=spark.read.parquet(uri(plan,plan['prepared_prefix']))
    n=raw.count()
    if n!=plan['expected_forecast_rows'] or raw.select('Name','anchor_date').distinct().count()!=n:raise ValueError('Prepared cohort differs')
    invalid=F.lit(False)
    for name in EXPANDED:invalid=invalid|F.col(name).isNull()|F.isnan(name)|(F.abs(name)==float('inf'))
    if raw.where(invalid|(F.col('history_date')>=F.col('anchor_date'))|(F.col('latest_maturity_date')>F.col('history_date'))).limit(1).count():raise ValueError('Invalid or future predictor')
    universe=add_context(raw).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
    if universe.count()!=n or universe.where((F.col('basket_latest_history')>=F.col('anchor_date'))|(F.col('basket_negative_fraction_20')<0)|(F.col('basket_negative_fraction_20')>1)).limit(1).count():raise ValueError('Invalid context')
    report['context_audit']={'rows':n,'minimum_basket_names':universe.agg(F.min('basket_names')).first()[0],
        'rule':'Fraction of all cutoff-eligible corpus names with negative known raw_move_20; calculated before any label availability filtering'}
    validations={y:universe.where(F.year('anchor_date')==y).cache() for y in [2014,2015,2016]}
    for c in plan['cohorts']:
        stat=realised(validations[c['year']],c['year']).agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events')).first()
        if validations[c['year']].count()!=c['cutoff_forecasts'] or stat.rows!=c['rows'] or stat.events!=c['events']:raise ValueError('Evaluation labels differ')
    fitted={};model_paths={};policy_forecasts={}

    def remember(scored,identity,year):
        return alerts(scored).select('Name','anchor_date','risk_score','probability_event','alert')

    def evaluate(scored,identity,year,constant=False):
        scored=alerts(scored,.1,not constant).cache();count=scored.count()
        if scored.where(F.col('risk_score').isNull()|F.isnan('risk_score')|(F.abs('risk_score')==float('inf'))).limit(1).count():raise ValueError('Invalid score')
        known=realised(scored,year).cache();rows=[x.asDict() for x in weekly(known).orderBy('anchor_date').collect()]
        m=summary(rows);p=rank_metrics(known).first();m.update({'pooled_ap':p.average_precision,'pooled_auc':p.roc_auc})
        flags=scored.where('alert').count()
        report['results'].append({'id':identity,'year':year,'metrics':m,'cutoff_forecasts':count,'cutoff_alerts':flags,
            'unavailable_outcomes':count-m['rows'],'unavailable_alert_outcomes':flags-m['alerts']})
        report['weekly'] += [{'id':identity,'year':year,**x} for x in rows]
        reference=scored.select('Name','anchor_date','risk_score','probability_event','alert')
        if not constant:
            reference.write.parquet(root+'/reference/'+str(year)+'/'+identity)
            policy_forecasts[year,identity]=root+'/reference/'+str(year)+'/'+identity
        if identity not in ['historical_sigma','recent_loss','never_event']:
            bins=(known.withColumn('bin',F.least(F.lit(9),F.floor(F.col('probability_event')*10)))
                .groupBy('bin').agg(F.count('*').alias('rows'),F.avg('probability_event').alias('mean_probability'),F.avg('downside_label').alias('event_rate')).orderBy('bin'))
            report['calibration'][str(year)+'/'+identity]=[x.asDict() for x in bins.collect()]
        known.unpersist();scored.unpersist()

    def fit(identity,features,year,origin,frame,model_key):
        train=matured_training(universe,origin).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
        stat=train.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events'),F.max('label_end_date').alias('maturity'),F.min('anchor_date').alias('first')).first()
        if not 0<stat.events<stat.rows or stat.maturity>=origin:raise ValueError('Invalid training maturity')
        if origin.month==1:
            p=next(x for x in plan['training_priors'] if x['year']==year)
            if stat.rows!=p['rows'] or stat.events!=p['events']:raise ValueError('Annual training cohort differs')
        key=(tuple(features),origin.isoformat());started=now();tick=time.monotonic();reuse=None
        if key in fitted:
            model,reuse=fitted[key];path=model_paths[reuse];seconds=0.
        else:
            if len(report['fits'])>=42:raise ValueError('42-fit cap exceeded')
            model=pipeline(features).fit(train);seconds=time.monotonic()-tick
            path=root+'/models/'+model_key;model.write().save(path)
            fitted[key]=(model,model_key);model_paths[model_key]=path
        scored=score_model(model,frame)
        record={'id':identity,'model_key':model_key,'year':year,'origin':origin.isoformat(),'features':features,
            'train_rows':stat.rows,'train_events':stat.events,'training_prior':float(stat.events/stat.rows),
            'first_training_anchor':str(stat.first),'latest_training_label':str(stat.maturity),
            'started_utc':started,'completed_utc':now(),'fit_seconds':seconds,'reused_from':reuse,
            'uri':uri(plan,prefix+'/models/'+(reuse or model_key)),
            'scaled_coefficients':dict(zip(features,map(float,model.stages[-1].coefficients))),
            'intercept':float(model.stages[-1].intercept)}
        report['fit_cases'].append(record)
        if reuse is None:report['fits'].append(record)
        if year==2016:report['models'][model_key]={'uri':record['uri'],'features':features,'origin':origin.isoformat(),
            'month':origin.month if identity==MONTHLY else None,'identity':identity,'reused_from':reuse}
        train.unpersist()
        put_json(s3,plan,evidence+'/progress.json',{'updated_utc':now(),'fits':len(report['fits']),
            'cases':len(report['fit_cases']),'latest_fit':record,'phase':'model development'})
        print('FITTED',model_key,'reuse',reuse,flush=True)
        return scored,record['training_prior']

    def annual(identity,features,year):
        scored,_=fit(identity,features,year,date(year,1,1),validations[year],str(year)+'/'+identity)
        evaluate(scored,identity,year)

    def monthly(features,year):
        parts=[];priors=[];schedule=[]
        for month in range(1,13):
            frame=validations[year].where(F.month('anchor_date')==month)
            if not frame.limit(1).count():raise ValueError('Missing forecast month')
            scored,prior=fit(MONTHLY,features,year,date(year,month,1),frame,str(year)+'/'+MONTHLY+'/'+str(month).zfill(2))
            piece=root+'/monthly_parts/'+str(year)+'/'+str(month).zfill(2)
            scored.select('Name','anchor_date','risk_score','probability_event').write.parquet(piece)
            parts.append(piece);schedule.append({'month':month,'model_key':report['fit_cases'][-1]['model_key'],'uri':report['fit_cases'][-1]['uri']})
            priors.append(frame.select('Name','anchor_date').withColumn('prior',F.lit(prior)))
        predictions=reduce(lambda a,b:a.unionByName(b),[spark.read.parquet(p) for p in parts])
        scored=validations[year].join(predictions,['Name','anchor_date'],'inner')
        if scored.count()!=validations[year].count():raise ValueError('Monthly forecast coverage differs')
        evaluate(scored,MONTHLY,year)
        prior_frame=reduce(lambda a,b:a.unionByName(b),priors)
        prior_scores=validations[year].join(prior_frame,['Name','anchor_date']).withColumn('risk_score',F.col('prior')).withColumn('probability_event',F.col('prior'))
        evaluate(prior_scores,'monthly_frequency',year,True)
        report['monthly_schedules'][str(year)]=schedule

    if args.phase=='develop':
        universe.write.parquet(root+'/prepared/context')
        for year in [2014,2015]:
            prior=next(x['prior'] for x in plan['training_priors'] if x['year']==year)
            for i in ['global_frequency','never_event']+HEURISTICS:evaluate(score_baseline(validations[year],i,prior),i,year,i in ['global_frequency','never_event'])
            for i,features in [(BASE,list(SMALL)),(CONTEXT,list(SMALL)+[INTERACTION]),(CONTROL,['log_sigma_20'])]:annual(i,features,year)
        context_check=decide(report['results'],BASE,CONTEXT)
        annual_choice=CONTEXT if context_check['accepted'] else BASE
        features=list(SMALL)+([INTERACTION] if annual_choice==CONTEXT else [])
        report['context_selection']={'check':context_check,'annual_choice':annual_choice,'features':features,'frozen_utc':now()}
        put_json(s3,plan,evidence+'/context-selection.json',report['context_selection'])
        for year in [2014,2015]:monthly(features,year)
        frequency_check=decide(report['results'],annual_choice,MONTHLY)
        selected=MONTHLY if frequency_check['accepted'] else annual_choice
        report['early_selection']={'selected':selected,'annual_choice':annual_choice,'features':features,
            'context_check':context_check,'frequency_check':frequency_check,'frozen_utc':now(),
            'scope':'All feature/frequency choices fixed on 2014/2015 before 2016 fits; no selection by portfolio outcomes'}
        put_json(s3,plan,evidence+'/early-selection.json',report['early_selection'])
        prior=next(x['prior'] for x in plan['training_priors'] if x['year']==2016)
        for i in ['global_frequency','never_event']+HEURISTICS:evaluate(score_baseline(validations[2016],i,prior),i,2016,i in ['global_frequency','never_event'])
        configs={BASE:list(SMALL),CONTROL:['log_sigma_20'],annual_choice:features}
        for i,cols in configs.items():annual(i,cols,2016)
        if selected==MONTHLY:monthly(features,2016)
        values={(x['year'],x['id']):x['metrics'] for x in report['results']}
        left={str(x['anchor_date']):x for x in report['weekly'] if x['year']==2016 and x['id']==selected}
        report['paired_differences']=[]
        for baseline in sorted(set([BASE,CONTROL,'global_frequency','historical_sigma',annual_choice]+(['monthly_frequency'] if selected==MONTHLY else []))-{selected}):
            right={str(x['anchor_date']):x for x in report['weekly'] if x['year']==2016 and x['id']==baseline}
            if set(left)!=set(right):raise ValueError('Paired weeks differ')
            intervals={k:block_interval([left[d][k]-right[d][k] for d in sorted(left) if left[d].get(k) is not None and right[d].get(k) is not None],block=8) for k in ['average_precision','precision','recall','brier']}
            report['paired_differences'].append({'baseline':baseline,'intervals':intervals})
        chosen=values[2016,selected];sigma=values[2016,'historical_sigma']
        ci=next(x['intervals']['average_precision'] for x in report['paired_differences'] if x['baseline']=='historical_sigma')
        report['assessment']={'selected':selected,'beats_risk_rule_ap':chosen['mean_weekly_ap']>sigma['mean_weekly_ap'],
            'recall_matches_risk_rule':chosen['recall_at_alert_budget']>=sigma['recall_at_alert_budget'],
            'brier_no_worse_than_global':chosen['brier']<=values[2016,'global_frequency']['brier'],
            'positive_ap_interval':ci['lower'] is not None and ci['lower']>0,
            'scope':'Conditional exposed-year development; no independent validation or verified profit'}
        report['assessment']['passes_all_checks']=all(report['assessment'][k] for k in ['beats_risk_rule_ap','recall_matches_risk_rule','brier_no_worse_than_global','positive_ap_interval'])
        old=spark.read.parquet(uri(plan,plan['pilot_reference_prefix'])).alias('b')
        original=spark.read.parquet(policy_forecasts[2016,BASE]).alias('a')
        joined=original.join(old,['Name','anchor_date']);error=float(joined.agg(F.max(F.abs(F.col('a.risk_score')-F.col('b.risk_score')))).first()[0]);changed=joined.where(F.col('a.alert')!=F.col('b.alert')).count()
        if joined.count()!=validations[2016].count() or error>1e-10 or changed:raise ValueError('Original predictions differ')
        report['original_refit']={'max_probability_error':error,'different_alerts':changed}
        clean=spark.read.parquet(uri(plan,plan['cleaned_prices_prefix'])).where((F.year('date')>=2013)&(F.year('date')<=2016))
        raw_quotes=(spark.read.option('header','true').schema('date string,open double,high double,low double,close double,volume double,Name string')
            .csv(uri(plan,plan['raw_prices_key'])).withColumn('date',F.to_date('date')).where((F.year('date')>=2013)&(F.year('date')<=2016)))
        prices,report['execution_quote_audit']=execution_quotes(clean,raw_quotes)
        forecast_parts=[]
        for year in [2014,2015,2016]:
            for i in dict.fromkeys([BASE,selected,'historical_sigma']):
                p=spark.read.parquet(policy_forecasts[year,i]).select('Name','anchor_date','alert')
                forecast_parts.append(p.withColumn('strategy',F.lit(i)).withColumn('year',F.lit(year)))
            p=spark.read.parquet(policy_forecasts[year,BASE]).select('Name','anchor_date').withColumn('alert',F.lit(False))
            for i in ['NO_FILTER','CASH_MATCHED']:forecast_parts.append(p.withColumn('strategy',F.lit(i)).withColumn('year',F.lit(year)))
        forecasts=reduce(lambda a,b:a.unionByName(b),forecast_parts)
        ledger,policy_summary,audit,missing=weekly_policy(forecasts,prices)
        report['business_audit']=audit
        if ledger is not None:
            ledger.write.parquet(root+'/business/weekly_ledger')
            policy_summary.write.parquet(root+'/business/summary')
            report['business_results']=[x.asDict() for x in policy_summary.orderBy('year','strategy','cost_bps').collect()]
            report['business_weekly']=[x.asDict() for x in ledger.select('strategy','year','anchor_date','next_date','cost_bps','net_interval_return','wealth_before','wealth_after_cost','wealth_end','equity_weight','turnover','q','gross_factor').orderBy('year','strategy','cost_bps','anchor_date').collect()]
            ledger.unpersist()
        else:missing.write.parquet(root+'/business/missing_execution_quotes')
        put_json(s3,plan,evidence+'/business-audit.json',audit)
        report['exported_files']=export_tree(s3,plan,root,prefix)
        report['status']='completed_downside_actions_no_2017'
    else:
        with s3.get_object(Bucket=plan['bucket'],Key=evidence+'/develop.json')['Body'] as body:frozen=json.loads(body.read())
        report['reload_checks']=[];monthly_parts=[]
        for key,record in frozen['models'].items():
            model=PipelineModel.load(record['uri']);frame=validations[2016]
            if record['month'] is not None:frame=frame.where(F.month('anchor_date')==record['month'])
            actual=remember(score_model(model,frame),record['identity'],2016)
            expected=spark.read.parquet(uri(plan,'outputs/downside-actions/'+args.run_id+'/develop/reference/2016/'+record['identity']))
            if record['month'] is not None:expected=expected.where(F.month('anchor_date')==record['month'])
            keys=['Name','anchor_date'];a=actual.select(*keys,F.col('risk_score').alias('actual'),F.col('alert').alias('actual_alert'))
            if a.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(a.select(*keys)).limit(1).count():raise ValueError('Reload keys differ')
            joined=a.join(expected,keys);error=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('risk_score')))).first()[0]);changed=joined.where('actual_alert!=alert').count()
            if error>1e-10 or changed:raise ValueError('Reload predictions differ')
            report['reload_checks'].append({'model_key':key,'max_probability_error':error,'different_alerts':changed})
        report['status']='completed_fresh_downside_actions_reload_no_2017'
    report['completed_utc']=now();report['elapsed_seconds']=time.monotonic()-clock
    verify_inputs(s3,plan);put_json(s3,plan,evidence+'/'+args.phase+'.json',report);spark.stop()


if __name__=='__main__':main()
