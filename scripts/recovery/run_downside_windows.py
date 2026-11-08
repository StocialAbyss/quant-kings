"""Bounded annual-origin rolling-history experiment on fixed downside features."""
import json
import time
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession,functions as F
from review_io import arguments,client,now,uri,verify_inputs,put_json,export_tree
from downside_features import SMALL,EXPANDED,HORIZON,LOSS,realised
from downside_metrics import alerts,weekly,summary,rank_metrics
from run_downside import HEURISTICS,score_model,score_baseline
from downside_refinement import pipeline
from downside_windows import BASELINE,CONTROL,WINDOWS,lower_boundary,window_training,select_window
from metrics import block_interval


def main():
    args,plan=arguments(__doc__);s3=client(plan);verify_inputs(s3,plan);clock=time.monotonic()
    if HORIZON!=20 or LOSS!=-.05 or plan['fit_cap']!=13 or plan['window_months']!=[6,12,24]:
        raise ValueError('Registered window protocol changed')
    spark=(SparkSession.builder.appName('QuantKings-DownsideWindows-'+args.phase)
        .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence='evidence/downside-windows/'+args.run_id
    prefix='outputs/downside-windows/'+args.run_id+'/'+args.phase
    root='/user/hadoop/quant-kings/downside-windows/'+args.run_id+'/'+args.phase
    report={'run_id':args.run_id,'source_commit':args.source_commit,'started_utc':now(),
        'phase':args.phase,'application_id':spark.sparkContext.applicationId,'plan':plan,
        'results':[],'weekly':[],'fits':[],'fit_cases':[],'models':{},'window_checks':[],
        'test_2017_evaluated':False,'default_model_changed':False,'scope':plan['scope']}
    universe=spark.read.parquet(uri(plan,plan['prepared_prefix'])).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
    count=universe.count()
    if count!=plan['expected_forecast_rows'] or universe.select('Name','anchor_date').distinct().count()!=count:
        raise ValueError('Prepared universe differs')
    invalid=F.lit(False)
    for name in EXPANDED:invalid=invalid|F.col(name).isNull()|F.isnan(name)|(F.abs(name)==float('inf'))
    if universe.where(invalid|(F.col('history_date')>=F.col('anchor_date'))|(F.col('latest_maturity_date')>F.col('history_date'))).limit(1).count():
        raise ValueError('Invalid or future predictor')
    validations={y:universe.where(F.year('anchor_date')==y).cache() for y in [2014,2015,2016]}
    for cohort in plan['cohorts']:
        frame=validations[cohort['year']]
        stat=realised(frame,cohort['year']).agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events')).first()
        if frame.count()!=cohort['cutoff_forecasts'] or stat.rows!=cohort['rows'] or stat.events!=cohort['events']:
            raise ValueError('Evaluation cohort differs')
    fitted={}

    def evaluate(scored,identity,year,constant=False):
        scored=alerts(scored,.1,not constant).cache();n=scored.count()
        if scored.where(F.col('risk_score').isNull()|F.isnan('risk_score')|(F.abs('risk_score')==float('inf'))).limit(1).count():
            raise ValueError('Invalid risk forecast')
        known=realised(scored,year).cache()
        rows=[x.asDict() for x in weekly(known).orderBy('anchor_date').collect()]
        metrics=summary(rows);pooled=rank_metrics(known).first()
        metrics.update({'pooled_ap':pooled.average_precision,'pooled_auc':pooled.roc_auc})
        flags=scored.where('alert').count()
        report['results'].append({'id':identity,'year':year,'metrics':metrics,'cutoff_forecasts':n,
            'cutoff_alerts':flags,'unavailable_outcomes':n-metrics['rows'],'unavailable_alert_outcomes':flags-metrics['alerts']})
        report['weekly'] += [{'id':identity,'year':year,**x} for x in rows]
        if not constant and identity not in HEURISTICS:
            scored.select('Name','anchor_date','risk_score','probability_event','alert').write.parquet(root+'/reference/'+str(year)+'/'+identity)
        if year==2016 and not constant and identity not in HEURISTICS:
            bins=(known.withColumn('bin',F.least(F.lit(9),F.floor(F.col('probability_event')*10)))
                .groupBy('bin').agg(F.count('*').alias('rows'),F.avg('probability_event').alias('mean_probability'),
                    F.avg('downside_label').alias('event_rate')).orderBy('bin'))
            report.setdefault('calibration',{})[identity]=[x.asDict() for x in bins.collect()]
        known.unpersist();scored.unpersist()

    def fit(identity,features,year,months=None):
        train=window_training(universe,year,months).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
        stat=train.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events'),
            F.min('anchor_date').alias('first'),F.max('anchor_date').alias('last'),F.max('label_end_date').alias('maturity')).first()
        if not 0<stat.events<stat.rows or str(stat.maturity)>=str(year)+'-01-01':raise ValueError('Invalid window or label purge')
        lower=lower_boundary(year,months)
        if lower is not None and stat.first<lower:raise ValueError('Training precedes window')
        if months is None:
            expected=next(x for x in plan['training_priors'] if x['year']==year)
            if stat.rows!=expected['rows'] or stat.events!=expected['events']:raise ValueError('Expanding cohort differs')
        # Windows are nested subsets of the same immutable frame. Equal row counts
        # therefore identify identical histories; feature lists distinguish controls.
        key=(year,tuple(features),stat.rows)
        started=now();tick=time.monotonic();reused_from=None
        if key in fitted:
            model,reused_from=fitted[key];seconds=0.
        else:
            if len(report['fits'])>=plan['fit_cap']:raise ValueError('13-fit cap exceeded')
            model=pipeline(features).fit(train);seconds=time.monotonic()-tick
            fitted[key]=(model,identity)
        evaluate(score_model(model,validations[year]),identity,year)
        learner=model.stages[-1]
        record={'id':identity,'year':year,'features':features,'window_months':months,'window_start':str(lower) if lower else None,
            'train_rows':stat.rows,'train_events':stat.events,'training_prior':float(stat.events/stat.rows),
            'first_training_anchor':str(stat.first),'last_training_anchor':str(stat.last),'latest_training_label':str(stat.maturity),
            'started_utc':started,'completed_utc':now(),'fit_seconds':seconds,'reused_from':reused_from,
            'scaled_coefficients':dict(zip(features,map(float,learner.coefficients))),'intercept':float(learner.intercept)}
        report['fit_cases'].append(record)
        if reused_from is None:report['fits'].append(record)
        if months is not None:
            evaluate(score_baseline(validations[year],'global_frequency',record['training_prior']),
                'window_frequency_'+str(months)+'m',year,True)
        if year==2016:
            model.write().save(root+'/models/'+identity)
            report['models'][identity]={'uri':uri(plan,prefix+'/models/'+identity),'features':features,'window_months':months}
        train.unpersist()
        put_json(s3,plan,evidence+'/progress.json',{'updated_utc':now(),'fits':len(report['fits']),
            'evaluated_fit_cases':len(report['fit_cases']),'latest_fit_case':record,'latest_result':report['results'][-1]})
        print('COMPLETED',identity,year,'reused_from',reused_from,flush=True)

    if args.phase=='develop':
        for year in [2014,2015]:
            prior=next(x['prior'] for x in plan['training_priors'] if x['year']==year)
            for identity in ['global_frequency','never_event']+HEURISTICS:
                evaluate(score_baseline(validations[year],identity,prior),identity,year,identity in ['global_frequency','never_event'])
            fit(BASELINE,list(SMALL),year)
            for identity,months in WINDOWS:fit(identity,list(SMALL),year,months)
            fit(CONTROL,['log_sigma_20'],year)
            put_json(s3,plan,evidence+'/after-'+str(year)+'.json',report)
        selected,report['window_checks']=select_window(report['results'])
        months=dict(WINDOWS).get(selected)
        report['early_selection']={'selected':selected,'window_months':months,'features':list(SMALL),'frozen_utc':now(),
            'scope':'Choose history using 2014/2015 only; frozen before all 2016 fits; annual refit frequency unchanged'}
        put_json(s3,plan,evidence+'/early-selection.json',report['early_selection'])
        put_json(s3,plan,evidence+'/window-checks.json',report['window_checks'])
        prior=next(x['prior'] for x in plan['training_priors'] if x['year']==2016)
        for identity in ['global_frequency','never_event']+HEURISTICS:
            evaluate(score_baseline(validations[2016],identity,prior),identity,2016,identity in ['global_frequency','never_event'])
        configs={BASELINE:(list(SMALL),None),CONTROL:(['log_sigma_20'],None),selected:(list(SMALL),months)}
        for identity,(features,window) in configs.items():fit(identity,features,2016,window)
        values={(x['year'],x['id']):x['metrics'] for x in report['results']}
        matched='window_frequency_'+str(months)+'m' if months is not None else 'global_frequency'
        report['paired_differences']=[]
        left={str(x['anchor_date']):x for x in report['weekly'] if x['year']==2016 and x['id']==selected}
        for baseline in sorted(set([BASELINE,CONTROL,'global_frequency',matched]+HEURISTICS)-{selected}):
            right={str(x['anchor_date']):x for x in report['weekly'] if x['year']==2016 and x['id']==baseline}
            if set(left)!=set(right):raise ValueError('Paired comparison weeks differ')
            intervals={k:block_interval([left[d][k]-right[d][k] for d in sorted(left)
                if left[d].get(k) is not None and right[d].get(k) is not None],block=8)
                for k in ['average_precision','precision','recall','brier']}
            report['paired_differences'].append({'baseline':baseline,'intervals':intervals})
        strongest=max(HEURISTICS+[CONTROL],key=lambda i:values[2016,i]['mean_weekly_ap'])
        chosen,base=values[2016,selected],values[2016,strongest]
        ci=next(x['intervals']['average_precision'] for x in report['paired_differences'] if x['baseline']==strongest)
        report['assessment']={'selected':selected,'strongest_comparator':strongest,'matched_frequency_control':matched,
            'beats_comparator_ap':chosen['mean_weekly_ap']>base['mean_weekly_ap'],
            'recall_matches_comparator':chosen['recall_at_alert_budget']>=base['recall_at_alert_budget'],
            'brier_no_worse_than_global':chosen['brier']<=values[2016,'global_frequency']['brier'],
            'brier_no_worse_than_matched_frequency':chosen['brier']<=values[2016,matched]['brier'],
            'positive_ap_interval':ci['lower'] is not None and ci['lower']>0,
            'scope':'Conditional development evidence on exposed years; no independent validation, monthly refitting or profit test'}
        report['assessment']['passes_all_checks']=all(report['assessment'][k] for k in
            ['beats_comparator_ap','recall_matches_comparator','brier_no_worse_than_global','brier_no_worse_than_matched_frequency','positive_ap_interval'])
        original=spark.read.parquet(root+'/reference/2016/'+BASELINE)
        old=spark.read.parquet(uri(plan,plan['pilot_reference_prefix']))
        keys=['Name','anchor_date']
        if original.select(*keys).exceptAll(old.select(*keys)).limit(1).count() or old.select(*keys).exceptAll(original.select(*keys)).limit(1).count():raise ValueError('Original reference keys differ')
        joined=original.alias('a').join(old.alias('b'),keys)
        error=float(joined.agg(F.max(F.abs(F.col('a.risk_score')-F.col('b.risk_score')))).first()[0])
        changes=joined.where(F.col('a.alert')!=F.col('b.alert')).count()
        if error>1e-10 or changes:raise ValueError('Original refit did not reproduce')
        report['original_refit']={'max_probability_error':error,'different_alerts':changes}
        report['exported_files']=export_tree(s3,plan,root,prefix)
        report['status']='completed_downside_windows_no_2017'
    else:
        with s3.get_object(Bucket=plan['bucket'],Key=evidence+'/develop.json')['Body'] as body:frozen=json.loads(body.read())
        report['reload_checks']=[]
        for identity,record in frozen['models'].items():
            actual=alerts(score_model(PipelineModel.load(record['uri']),validations[2016])).select('Name','anchor_date',F.col('risk_score').alias('actual'),F.col('alert').alias('actual_alert'))
            expected=spark.read.parquet(uri(plan,'outputs/downside-windows/'+args.run_id+'/develop/reference/2016/'+identity))
            keys=['Name','anchor_date']
            if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():raise ValueError('Reload keys differ')
            joined=actual.join(expected,keys)
            error=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('risk_score')))).first()[0]);changed=joined.where('actual_alert!=alert').count()
            if error>1e-10 or changed:raise ValueError('Reload forecasts differ')
            report['reload_checks'].append({'id':identity,'max_probability_error':error,'different_alerts':changed})
        report['status']='completed_fresh_downside_windows_reload_no_2017'
    report['completed_utc']=now();report['elapsed_seconds']=time.monotonic()-clock
    verify_inputs(s3,plan);put_json(s3,plan,evidence+'/'+args.phase+'.json',report);spark.stop()


if __name__=='__main__':main()
