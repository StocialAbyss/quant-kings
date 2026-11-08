"""Bounded risk-first feature selection and L1/elastic-net experiment."""
from copy import deepcopy
import json
import math
import time
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession,functions as F
from review_io import arguments,client,now,uri,verify_inputs,put_json,export_tree
from downside_features import EXPANDED,HORIZON,LOSS,training,realised
from downside_metrics import alerts,weekly,summary,rank_metrics
from run_downside import HEURISTICS,score_model,score_baseline
from downside_sparse import BASE,baseline,screens,grid,screened_features,choose,spec_key,pipeline
from metrics import block_interval


def main():
    a,p=arguments(__doc__);s3=client(p);verify_inputs(s3,p);clock=time.monotonic()
    if HORIZON!=20 or LOSS!=-.05 or p['fit_cap']!=72 or p['max_iter']!=200:raise ValueError('Registered study changed')
    spark=(SparkSession.builder.appName('QuantKings-RiskFirst-'+a.phase)
        .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence='evidence/downside-sparse/'+a.run_id;prefix='outputs/downside-sparse/'+a.run_id+'/'+a.phase
    root='/user/hadoop/quant-kings/downside-sparse/'+a.run_id+'/'+a.phase
    r={'run_id':a.run_id,'source_commit':a.source_commit,'phase':a.phase,'started_utc':now(),
        'application_id':spark.sparkContext.applicationId,'plan':p,'results':[],'weekly':[],
        'fit_cases':[],'fits':[],'models':{},'calibration':{},'test_2017_evaluated':False,
        'default_model_changed':False,'scope':p['scope']}
    u=spark.read.parquet(uri(p,p['prepared_prefix'])).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
    n=u.count()
    if n!=p['expected_forecast_rows'] or u.select('Name','anchor_date').distinct().count()!=n:raise ValueError('Forecast universe differs')
    invalid=F.lit(False)
    for c in EXPANDED:invalid=invalid|F.col(c).isNull()|F.isnan(c)|(F.abs(c)==float('inf'))
    if u.where(invalid|(F.col('history_date')>=F.col('anchor_date'))|(F.col('latest_maturity_date')>F.col('history_date'))).limit(1).count():raise ValueError('Invalid/future predictor')
    vals={y:u.where(F.year('anchor_date')==y).cache() for y in [2014,2015,2016]};trains={}
    for c in p['cohorts']:
        y=c['year'];stat=realised(vals[y],y).agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events')).first()
        if vals[y].count()!=c['cutoff_forecasts'] or stat.rows!=c['rows'] or stat.events!=c['events']:raise ValueError('Evaluation labels/cohort differ')
        train=training(u,y).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
        stat=train.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events'),F.max('label_end_date').alias('maturity')).first()
        expected=next(x for x in p['training_priors'] if x['year']==y)
        if stat.rows!=expected['rows'] or stat.events!=expected['events'] or str(stat.maturity)>=str(y)+'-01-01':raise ValueError('Training purge differs')
        trains[y]=(train,stat)
    fitted={};case_results={};case_weekly={};case_records={};reference_paths={}

    def evaluate(scored,identity,year,constant=False,converged=True):
        scored=alerts(scored,.1,not constant).cache();count=scored.count()
        if scored.where(F.col('risk_score').isNull()|F.isnan('risk_score')|(F.abs('risk_score')==float('inf'))).limit(1).count():raise ValueError('Invalid score')
        known=realised(scored,year).cache();rows=[x.asDict() for x in weekly(known).orderBy('anchor_date').collect()]
        m=summary(rows);q=rank_metrics(known).first();m.update({'pooled_ap':q.average_precision,'pooled_auc':q.roc_auc})
        flags=scored.where('alert').count();record={'id':identity,'year':year,'metrics':m,'cutoff_forecasts':count,
            'cutoff_alerts':flags,'unavailable_outcomes':count-m['rows'],'unavailable_alert_outcomes':flags-m['alerts'],'training_converged':converged}
        r['results'].append(record);r['weekly'] += [{'id':identity,'year':year,**x} for x in rows]
        case_results[year,identity]=record;case_weekly[year,identity]=rows
        if identity not in ['global_frequency','never_event']+HEURISTICS:
            path=root+'/reference/'+str(year)+'/'+identity
            scored.select('Name','anchor_date','risk_score','probability_event','alert').write.parquet(path)
            reference_paths[year,identity]=path
        if year==2016 and identity not in ['never_event','historical_sigma','recent_loss']:
            bins=(known.withColumn('bin',F.least(F.lit(9),F.floor(F.col('probability_event')*10)))
                .groupBy('bin').agg(F.count('*').alias('rows'),F.avg('probability_event').alias('mean_probability'),F.avg('downside_label').alias('event_rate')).orderBy('bin'))
            r['calibration'][identity]=[x.asDict() for x in bins.collect()]
        known.unpersist();scored.unpersist()

    def fit(spec,year):
        key=(year,)+spec_key(spec);started=now();tick=time.monotonic();reuse=None
        train,stat=trains[year]
        if key in fitted:
            model,reuse=fitted[key];seconds=0.
        else:
            if len(r['fits'])>=72:raise ValueError('72-fit cap exceeded')
            model=pipeline(spec).fit(train);seconds=time.monotonic()-tick;fitted[key]=(model,spec['id'])
        learner=model.stages[-1];iterations=int(learner.summary.totalIterations)
        objective=[float(x) for x in learner.summary.objectiveHistory]
        if not objective or not all(math.isfinite(x) for x in objective):raise ValueError('Non-finite training objective')
        converged=iterations<200
        if spec['id']==BASE and not converged:raise ValueError('Baseline did not converge')
        record={'id':spec['id'],'year':year,'features':spec['features'],'family':spec['family'],
            'reg_param':spec['reg_param'],'elastic_net':spec['elastic_net'],'max_iter':200,
            'train_rows':stat.rows,'train_events':stat.events,'latest_training_label':str(stat.maturity),
            'started_utc':started,'completed_utc':now(),'fit_seconds':seconds,'reused_from':reuse,
            'iterations':iterations,'training_converged':converged,'final_training_objective':objective[-1],
            'scaled_coefficients':dict(zip(spec['features'],map(float,learner.coefficients))),
            'active_coefficients':sum(abs(float(x))>1e-10 for x in learner.coefficients),'intercept':float(learner.intercept)}
        if reuse is None:
            r['fits'].append(record);evaluate(score_model(model,vals[year]),spec['id'],year,converged=converged)
        else:
            copied=deepcopy(case_results[year,reuse]);copied['id']=spec['id'];r['results'].append(copied)
            r['weekly'] += [{'id':spec['id'],'year':year,**x} for x in case_weekly[year,reuse]]
            case_results[year,spec['id']]=copied;case_weekly[year,spec['id']]=case_weekly[year,reuse]
            reference_paths[year,spec['id']]=reference_paths[year,reuse]
            if year==2016:r['calibration'][spec['id']]=r['calibration'][reuse]
        r['fit_cases'].append(record);case_records[year,spec['id']]=record
        if year==2016:
            path=root+'/models/'+(reuse or spec['id'])
            if reuse is None:model.write().save(path)
            r['models'][spec['id']]={'uri':uri(p,prefix+'/models/'+(reuse or spec['id'])),'features':spec['features'],
                'reg_param':spec['reg_param'],'elastic_net':spec['elastic_net'],'reference':uri(p,prefix+reference_paths[year,spec['id']][len(root):])}
        put_json(s3,p,evidence+'/progress.json',{'updated_utc':now(),'actual_fits':len(r['fits']),'model_cases':len(r['fit_cases']),
            'latest_fit':record,'latest_metrics':case_results[year,spec['id']]['metrics']})
        print('COMPLETED',year,spec['id'],'reused',reuse,'fits',len(r['fits']),flush=True)

    def compare(actual,expected,identity):
        actual=alerts(actual).select('Name','anchor_date',F.col('risk_score').alias('actual'),F.col('alert').alias('actual_alert'))
        keys=['Name','anchor_date']
        if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():raise ValueError('Reference keys differ')
        joined=actual.join(expected,keys);error=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('risk_score')))).first()[0]);changed=joined.where('actual_alert!=alert').count()
        if error>1e-10 or changed:raise ValueError('Reproduction mismatch')
        return {'id':identity,'max_probability_error':error,'different_alerts':changed}

    if a.phase=='develop':
        for year in [2014,2015]:
            prior=next(x['prior'] for x in p['training_priors'] if x['year']==year)
            for name in ['global_frequency','never_event']+HEURISTICS:evaluate(score_baseline(vals[year],name,prior),name,year,name in ['global_frequency','never_event'])
            for spec in [baseline()]+screens():fit(spec,year)
        features,checks=screened_features(r['results'])
        r['screening']={'features':features,'checks':checks,'frozen_utc':now(),'maximum_additions':2}
        put_json(s3,p,evidence+'/screening.json',r['screening'])
        specs=grid(features)
        for spec in specs:
            for year in [2014,2015]:fit(spec,year)
        ids=[s['id'] for s in screens()]+[s['id'] for s in specs]
        selected,gates=choose(r['results'],ids)
        spec_map={s['id']:s for s in [baseline()]+screens()+specs}
        r['early_selection']={'selected':selected,'spec':spec_map[selected],'checks':gates,'eligible_ids':ids,
            'frozen_utc':now(),'scope':'All screening and regularisation choices use 2014/2015 only; frozen before 2016 fits. Exposed periods remain development evidence.'}
        put_json(s3,p,evidence+'/early-selection.json',r['early_selection'])
        prior=next(x['prior'] for x in p['training_priors'] if x['year']==2016)
        for name in ['global_frequency','never_event']+HEURISTICS:evaluate(score_baseline(vals[2016],name,prior),name,2016,name in ['global_frequency','never_event'])
        for identity in dict.fromkeys([BASE,selected]):fit(spec_map[identity],2016)
        old=PipelineModel.load(p['pilot_model_uri'])
        expected=spark.read.parquet(uri(p,p['pilot_reference_prefix']))
        r['original_eight_reproduction']=compare(score_model(old,vals[2016]),expected,'C0_original8')
        evaluate(score_model(old,vals[2016]),'C0_original8',2016)
        r['models']['C0_original8']={'uri':p['pilot_model_uri'],'source':'existing frozen pilot; no refit',
            'reference':uri(p,prefix+'/reference/2016/C0_original8')}
        current=fitted[(2016,)+spec_key(baseline())][0]
        risk_expected=spark.read.parquet(uri(p,p['risk_reference_prefix']))
        r['risk_baseline_reproduction']=compare(score_model(current,vals[2016]),risk_expected,BASE)
        values={(x['year'],x['id']):x['metrics'] for x in r['results']};chosen=values[2016,selected]
        r['paired_differences']=[]
        left={str(x['anchor_date']):x for x in r['weekly'] if x['year']==2016 and x['id']==selected}
        for other in sorted(set([BASE,'C0_original8','historical_sigma','global_frequency'])-{selected}):
            right={str(x['anchor_date']):x for x in r['weekly'] if x['year']==2016 and x['id']==other}
            if set(left)!=set(right):raise ValueError('Paired weeks differ')
            intervals={k:block_interval([left[d][k]-right[d][k] for d in sorted(left) if left[d].get(k) is not None and right[d].get(k) is not None],block=8) for k in ['average_precision','precision','recall','brier']}
            r['paired_differences'].append({'baseline':other,'intervals':intervals})
        sigma=values[2016,'historical_sigma'];risk=values[2016,BASE]
        ci=next(x['intervals']['average_precision'] for x in r['paired_differences'] if x['baseline']=='historical_sigma')
        r['assessment']={'selected':selected,'ap_beats_risk_rule':chosen['mean_weekly_ap']>sigma['mean_weekly_ap'],
            'recall_matches_risk_rule':chosen['recall_at_alert_budget']>=sigma['recall_at_alert_budget'],
            'brier_beats_risk_probability_baseline':chosen['brier']<risk['brier'],
            'positive_paired_ap_interval':ci['lower'] is not None and ci['lower']>0,
            'scope':'Ranking and probability error are distinct; this is exposed-year exploratory evidence, not independent validation or a portfolio-profit test.'}
        r['exported_files']=export_tree(s3,p,root,prefix);r['status']='completed_risk_first_regularisation_no_2017'
    else:
        with s3.get_object(Bucket=p['bucket'],Key=evidence+'/develop.json')['Body'] as body:development=json.loads(body.read())
        r['reload_checks']=[]
        for identity,record in development['models'].items():
            expected=spark.read.parquet(record['reference'])
            r['reload_checks'].append(compare(score_model(PipelineModel.load(record['uri']),vals[2016]),expected,identity))
        r['status']='completed_fresh_risk_first_reload_no_2017'
    r['completed_utc']=now();r['elapsed_seconds']=time.monotonic()-clock
    verify_inputs(s3,p);put_json(s3,p,evidence+'/'+a.phase+'.json',r);spark.stop()


if __name__=='__main__':main()
