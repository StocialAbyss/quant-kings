"""Fixed-model downside accuracy benchmark: 36 fits, seed stability and ensembles."""
import json
import statistics
import time
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession,functions as F
from review_io import arguments,client,now,uri,verify_inputs,get_json,put_json,export_tree
from downside_features import HORIZON,LOSS,EXPANDED,training,realised
from downside_metrics import alerts,weekly,summary,rank_metrics
from run_downside import SPECS,HEURISTICS,pipeline,score_model,score_baseline,choose
from accuracy_tools import SEEDS,member_id,ensemble_id,mean_forecast,selection_options
from metrics import block_interval


def main():
    args,plan=arguments(__doc__);s3=client(plan);verify_inputs(s3,plan);clock=time.monotonic()
    if HORIZON!=20 or LOSS!=-.05 or plan['seeds']!=SEEDS or plan['fit_cap']!=36 or plan['years']!=[2014,2015,2016]:
        raise ValueError('Benchmark protocol differs from frozen target')
    frozen=get_json(s3,plan,plan['pilot_report'])
    if frozen['cohorts']!=plan['cohorts'] or frozen['feature_audit']['forecast_rows']!=plan['expected_forecast_rows']:
        raise ValueError('Frozen pilot metadata differs')
    spark=(SparkSession.builder.appName('QuantKings-AccuracyBenchmark-'+args.phase)
        .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence='evidence/accuracy-benchmark/'+args.run_id
    prefix='outputs/accuracy-benchmark/'+args.run_id+'/'+args.phase
    root='/user/hadoop/quant-kings/accuracy-benchmark/'+args.run_id+'/'+args.phase
    report={'run_id':args.run_id,'source_commit':args.source_commit,'started_utc':now(),'phase':args.phase,
        'application_id':spark.sparkContext.applicationId,'plan':plan,'results':[],'weekly':[],'fits':[],
        'models':{},'ensemble_rules':{},'test_2017_evaluated':False,'scope':plan['scope']}
    universe=spark.read.parquet(uri(plan,plan['prepared_prefix'])).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
    n=universe.count()
    if n!=plan['expected_forecast_rows'] or universe.select('Name','anchor_date').distinct().count()!=n:
        raise ValueError('Prepared forecast universe differs')
    invalid=F.lit(False)
    for name in EXPANDED:
        invalid=invalid|F.col(name).isNull()|F.isnan(name)|(F.abs(name)==float('inf'))
    if universe.where(invalid|(F.col('history_date')>=F.col('anchor_date'))|(F.col('latest_maturity_date')>F.col('history_date'))).limit(1).count():
        raise ValueError('Invalid or future predictor')
    validations={y:universe.where(F.year('anchor_date')==y).cache() for y in plan['years']}
    for cohort in plan['cohorts']:
        frame=validations[cohort['year']];known=realised(frame,cohort['year'])
        stat=known.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events')).first()
        if frame.count()!=cohort['cutoff_forecasts'] or stat.rows!=cohort['rows'] or stat.events!=cohort['events']:
            raise ValueError('Changed evaluation cohort or labels')

    def compare(scored,expected,identity):
        actual=alerts(scored).select('Name','anchor_date',F.col('risk_score').alias('actual'),F.col('alert').alias('actual_alert'))
        keys=['Name','anchor_date']
        if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():
            raise ValueError('Prediction keys differ')
        joined=actual.join(expected,keys)
        diff=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('risk_score')))).first()[0])
        changed=joined.where('actual_alert!=alert').count()
        if diff>1e-10 or changed:
            raise ValueError('Saved predictions or alerts differ')
        return {'id':identity,'max_probability_error':diff,'different_alerts':changed}

    frozen_reference=spark.read.parquet(uri(plan,plan['pilot_reference_prefix']))
    report['frozen_pilot_reproduction']=compare(score_model(PipelineModel.load(plan['pilot_model_uri']),validations[2016]),frozen_reference,'original_D1_logistic8')

    def evaluate(scored,identity,year,constant=False):
        scored=alerts(scored,plan['review_fraction'],not constant).cache();count=scored.count()
        if scored.where(F.col('risk_score').isNull()|F.isnan('risk_score')|(F.abs('risk_score')==float('inf'))).limit(1).count():
            raise ValueError('Invalid risk score')
        known=realised(scored,year).cache()
        rows=[r.asDict() for r in weekly(known).orderBy('anchor_date').collect()]
        metrics=summary(rows);pooled=rank_metrics(known).first().asDict()
        metrics.update({'pooled_ap':pooled['average_precision'],'pooled_auc':pooled['roc_auc']})
        report['results'].append({'id':identity,'year':year,'metrics':metrics,'cutoff_forecasts':count,
            'cutoff_alerts':scored.where('alert').count(),'unavailable_outcomes':count-metrics['rows']})
        report['weekly'] += [{'id':identity,'year':year,**r} for r in rows]
        if not constant and identity not in HEURISTICS:
            scored.select('Name','anchor_date','risk_score','probability_event','alert').write.parquet(root+'/reference/'+str(year)+'/'+identity)
        known.unpersist();scored.unpersist()

    def references(config,year):
        return [spark.read.parquet(root+'/reference/'+str(year)+'/'+member_id(config,seed)) for seed in SEEDS]

    if args.phase=='develop':
        for year in plan['years']:
            train=training(universe,year).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
            stat=train.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events'),F.max('label_end_date').alias('latest_label')).first()
            expected=next(x for x in plan['training_priors'] if x['year']==year)
            if stat.rows!=expected['rows'] or stat.events!=expected['events'] or str(stat.latest_label)>=str(year)+'-01-01':
                raise ValueError('Training cohort or purge differs')
            prior=float(stat.events/stat.rows)
            for baseline in ['global_frequency','never_event']+HEURISTICS:
                evaluate(score_baseline(validations[year],baseline,prior),baseline,year,baseline in ['global_frequency','never_event'])
            for spec in SPECS:
                for seed in SEEDS:
                    if len(report['fits'])>=plan['fit_cap']:
                        raise ValueError('36-fit cap exceeded')
                    identity=member_id(spec['id'],seed);started=now();tick=time.monotonic()
                    model=pipeline(spec,seed).fit(train);fit_seconds=time.monotonic()-tick
                    inference_clock=time.monotonic();evaluate(score_model(model,validations[year]),identity,year)
                    record={'id':identity,'config':spec['id'],'seed':seed,'year':year,'family':spec['family'],
                        'features':spec['features'],'train_rows':stat.rows,'train_events':stat.events,'latest_training_label':str(stat.latest_label),
                        'started_utc':started,'completed_utc':now(),'fit_seconds':fit_seconds,
                        'scoring_evaluation_seconds':time.monotonic()-inference_clock}
                    report['fits'].append(record)
                    if year==2016:
                        model.write().save(root+'/models/'+identity)
                        report['models'][identity]={'uri':uri(plan,prefix+'/models/'+identity),'features':spec['features'],'seed':seed,'config':spec['id']}
                        if spec['id']=='D1_logistic8' and seed==1234:
                            actual=spark.read.parquet(root+'/reference/2016/'+identity)
                            report['refitted_pilot_prediction_error']=float(actual.join(frozen_reference,['Name','anchor_date']).select(
                                F.abs(actual.risk_score-frozen_reference.risk_score).alias('difference')).agg(F.max('difference')).first()[0])
                    put_json(s3,plan,evidence+'/progress.json',{'updated_utc':now(),'fit_count':len(report['fits']),
                        'latest_fit':record,'latest_result':report['results'][-1]})
                    print('COMPLETED',year,identity,'fits',len(report['fits']),flush=True)
                ensemble=ensemble_id(spec['id'])
                evaluate(mean_forecast(validations[year],references(spec['id'],year)),ensemble,year)
                if year==2016:
                    report['ensemble_rules'][ensemble]={'members':[member_id(spec['id'],seed) for seed in SEEDS],
                        'method':'Equal arithmetic mean of three event probabilities, rounded to 12 decimals for stable tie resolution, on identical cutoff names'}
            train.unpersist()
            if year==2015:
                options=selection_options([x['id'] for x in SPECS])
                selected=choose(report['results'],options);baseline=choose(report['results'],HEURISTICS)
                report['early_selection']={'selected':selected,'heuristic':baseline,'options':options,
                    'frozen_utc':now(),'scope':'2014/2015 only; written before any 2016 model evaluation'}
                put_json(s3,plan,evidence+'/early-selection.json',report['early_selection'])
            if year in [2014,2015]:
                report.setdefault('fold_exports',{})[str(year)]=export_tree(s3,plan,root,prefix)
                put_json(s3,plan,evidence+'/after-'+str(year)+'.json',report)
        metrics={(x['year'],x['id']):x['metrics'] for x in report['results']}
        report['seed_summaries']=[]
        for year in plan['years']:
            for spec in SPECS:
                rows=[metrics[year,member_id(spec['id'],seed)] for seed in SEEDS]
                stats={}
                for key in ['mean_weekly_ap','precision_at_alert_budget','recall_at_alert_budget','mean_weekly_auc','brier','accuracy','mean_weekly_balanced_accuracy']:
                    values=[x[key] for x in rows]
                    stats[key]={'median':statistics.median(values),'min':min(values),'max':max(values),'sample_std':statistics.stdev(values)}
                report['seed_summaries'].append({'year':year,'config':spec['id'],'metrics':stats})
        selected=report['early_selection']['selected']
        best=max(HEURISTICS,key=lambda x:metrics[2016,x]['mean_weekly_ap']);report['strongest_2016_heuristic']=best
        left={str(x['anchor_date']):x for x in report['weekly'] if x['year']==2016 and x['id']==selected}
        report['paired_differences']=[]
        for baseline in sorted({best,report['early_selection']['heuristic'],'global_frequency'}):
            right={str(x['anchor_date']):x for x in report['weekly'] if x['year']==2016 and x['id']==baseline}
            if set(left)!=set(right):
                raise ValueError('Paired weeks differ')
            intervals={key:block_interval([left[d][key]-right[d][key] for d in sorted(left)
                if left[d].get(key) is not None and right[d].get(key) is not None],block=8)
                for key in ['average_precision','precision','recall','balanced_accuracy','brier']}
            report['paired_differences'].append({'baseline':baseline,'intervals':intervals})
        ci=next(x['intervals']['average_precision'] for x in report['paired_differences'] if x['baseline']==best)
        chosen,heuristic=metrics[2016,selected],metrics[2016,best]
        positive_folds=sum(metrics[y,selected]['mean_weekly_ap']>max(metrics[y,b]['mean_weekly_ap'] for b in HEURISTICS) for y in plan['years'])
        report['target_check']={'ap_beats_strongest_heuristic':chosen['mean_weekly_ap']>heuristic['mean_weekly_ap'],
            'recall_matches_or_beats_heuristic':chosen['recall_at_alert_budget']>=heuristic['recall_at_alert_budget'],
            'brier_no_worse_than_global':chosen['brier']<=metrics[2016,'global_frequency']['brier'],
            'positive_paired_ap_interval':ci['lower'] is not None and ci['lower']>0,
            'folds_beating_strongest_heuristic_ap':positive_folds,
            'scope':'Only the early-selected strategy is assessed for readiness; alternative 2016 winners remain exploratory'}
        report['target_check']['ready_for_bounded_tuning']=all(report['target_check'][key] for key in [
            'ap_beats_strongest_heuristic','recall_matches_or_beats_heuristic','brier_no_worse_than_global','positive_paired_ap_interval']) and positive_folds>=2
        report['exported_files']=export_tree(s3,plan,root,prefix);report['status']='completed_accuracy_benchmark_no_2017'
    else:
        with s3.get_object(Bucket=plan['bucket'],Key=evidence+'/develop.json')['Body'] as body:
            development=json.loads(body.read())
        if development['status']!='completed_accuracy_benchmark_no_2017':
            raise ValueError('Missing completed benchmark')
        report['reload_checks']=[];predictions={}
        for identity,record in development['models'].items():
            scored=score_model(PipelineModel.load(record['uri']),validations[2016])
            expected=spark.read.parquet(uri(plan,'outputs/accuracy-benchmark/'+args.run_id+'/develop/reference/2016/'+identity))
            report['reload_checks'].append(compare(scored,expected,identity))
            predictions[identity]=scored.select('Name','anchor_date','risk_score').cache();predictions[identity].count()
        for identity,rule in development['ensemble_rules'].items():
            actual=mean_forecast(validations[2016],[predictions[x] for x in rule['members']])
            expected=spark.read.parquet(uri(plan,'outputs/accuracy-benchmark/'+args.run_id+'/develop/reference/2016/'+identity))
            report['reload_checks'].append(compare(actual,expected,identity))
        report['status']='completed_fresh_accuracy_reload_no_2017'
    report['completed_utc']=now();report['elapsed_seconds']=time.monotonic()-clock
    verify_inputs(s3,plan);put_json(s3,plan,evidence+'/'+args.phase+'.json',report);spark.stop()


if __name__=='__main__':
    main()
