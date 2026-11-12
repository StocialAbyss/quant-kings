"""Compare 100/300/500 iterations with frozen features, architecture and seeds."""
import json
import math
import time
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession,Window,functions as F
from review_io import client,now,uri,verify_inputs,put_json,export_tree
from downside_features import EXPANDED,SMALL,HORIZON,LOSS,training,realised
from downside_metrics import alerts,weekly,summary,rank_metrics
from downside_convergence import arguments,specs,estimator,mean_scores,choose,ensemble_id,BUDGETS,SEEDS
from run_downside import score_model,score_baseline
from metrics import block_interval

def main():
    a,p=arguments(__doc__);s3=client(p);verify_inputs(s3,p);clock=time.monotonic()
    if HORIZON!=20 or LOSS!=-.05:raise ValueError('Target changed')
    spark=(SparkSession.builder.appName('QuantKings-Convergence-'+a.phase).config('spark.sql.shuffle.partitions','8')
        .config('spark.sql.session.timeZone','UTC').getOrCreate());spark.sparkContext.setLogLevel('WARN')
    root='/user/hadoop/quant-kings/downside-convergence/'+a.run_id+'/'+a.phase
    prefix='outputs/downside-convergence/'+a.run_id+'/'+a.phase;evidence='evidence/downside-convergence/'+a.run_id
    r={'run_id':a.run_id,'source_commit':a.source_commit,'phase':a.phase,'started_utc':now(),
        'application_id':spark.sparkContext.applicationId,'spark_version':spark.version,'plan':p,'results':[],
        'weekly':[],'fits':[],'models':{},'ensembles':{},'default_model_changed':False,
        'scope':'Iteration-budget follow-up after prior 2016/2017 exposure: exploratory, not independent confirmation'}
    u=spark.read.parquet(uri(p,p['prepared_prefix'])).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
    if u.count()!=92803 or u.select('Name','anchor_date').distinct().count()!=92803:raise ValueError('Frozen cohort differs')
    keys=['Name','anchor_date'];frames={2016:u.where(F.year('anchor_date')==2016).cache()}
    invalid=F.lit(False)
    for c in EXPANDED:invalid=invalid|F.col(c).isNull()|F.isnan(c)|(F.abs(c)==float('inf'))
    if u.where(invalid|(F.col('history_date')>=F.col('anchor_date'))|(F.col('latest_maturity_date')>F.col('history_date'))).limit(1).count():raise ValueError('Invalid or future feature')

    def check_cohort(frame,year):
        c=p['cohorts'][str(year)];stat=realised(frame,year).agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events')).first()
        if frame.count()!=c['forecasts'] or stat.rows!=c['rows'] or stat.events!=c['events']:raise ValueError('Forecast/outcome cohort differs')
        if frame.select(*keys).distinct().count()!=frame.count():raise ValueError('Duplicate key')
        if frame.where(invalid|(F.col('history_date')>=F.col('anchor_date'))|(F.col('latest_maturity_date')>F.col('history_date'))).limit(1).count():raise ValueError('Future/invalid test feature')

    def compare(scored,expected,fraction):
        actual=alerts(scored,fraction).select(*keys,F.col('risk_score').alias('actual'),F.col('alert').alias('actual_alert'))
        if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():raise ValueError('Reference keys differ')
        j=actual.join(expected,keys);error=float(j.agg(F.max(F.abs(F.col('actual')-F.col('risk_score')))).first()[0]);changed=j.where('actual_alert!=alert').count()
        if error>1e-10 or changed:raise ValueError('Reload/reference mismatch')
        return {'max_probability_error':error,'different_alerts':changed,'fraction':fraction,'rows':actual.count()}

    def evaluate(scored,identity,year,fraction=.1,constant=False):
        scored=alerts(scored,fraction,not constant).cache();count=scored.count();flags=scored.where('alert').count()
        if scored.where(F.col('risk_score').isNull()|F.isnan('risk_score')|(F.abs('risk_score')==float('inf'))).limit(1).count():raise ValueError('Invalid score')
        known=realised(scored,year).cache();rows=[x.asDict() for x in weekly(known).orderBy('anchor_date').collect()]
        m=summary(rows);q=rank_metrics(known).first();m.update({'pooled_ap':q.average_precision,'pooled_auc':q.roc_auc})
        r['results'].append({'id':identity,'year':year,'fraction':fraction,'metrics':m,'cutoff_forecasts':count,
            'cutoff_alerts':flags,'unavailable_outcomes':count-m['rows'],'unavailable_alert_outcomes':flags-m['alerts']})
        r['weekly'] += [{'id':identity,'year':year,'fraction':fraction,**x} for x in rows]
        if identity in r['models'] or identity in r['ensembles']:
            path=root+'/reference/'+str(year)+'/'+identity+'_p'+str(round(fraction*100))
            scored.select(*keys,'risk_score','probability_event','alert').write.parquet(path)
            entry=r['models'].get(identity,r['ensembles'].get(identity));entry.setdefault('references',[]).append(
                {'year':year,'fraction':fraction,'uri':uri(p,prefix+path[len(root):])})
            if year==2017 and fraction==.15 and identity in ['RISK',r.get('selection',{}).get('selected')]:
                w=Window.partitionBy('anchor_date')
                scored.withColumn('research_weight',F.when(F.col('alert'),1./F.sum(F.col('alert').cast('long')).over(w)).otherwise(0.)).select(
                    *keys,'risk_score','probability_event','alert','research_weight').write.parquet(root+'/watchlist/'+identity+'_p15')
        known.unpersist();scored.unpersist()

    check_cohort(frames[2016],2016)
    if a.phase=='develop':
        train=training(u,2016).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
        stat=train.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events'),F.max('label_end_date').alias('maturity')).first()
        if stat.rows!=64528 or stat.events!=18497 or str(stat.maturity)>='2016-01-01':raise ValueError('Training purge/count differs')
        risk=PipelineModel.load(p['risk_model_uri']);r['models']['RISK']={'uri':p['risk_model_uri'],'features':['log_sigma_20'],'source':'frozen benchmark, no refit'}
        r['risk_reproduction']={'2016':compare(score_model(risk,frames[2016]),spark.read.parquet(uri(p,p['risk_references']['2016'])),.1)}
        for frac in [.1,.15]:evaluate(score_model(risk,frames[2016]),'RISK',2016,frac)
        for identity in ['history_frequency','historical_sigma','global_frequency','never_event']:
            evaluate(score_baseline(frames[2016],identity,18497/64528),identity,2016,constant=identity in ['global_frequency','never_event'])
        def fit(identity,model_spec):
            if len(r['fits'])>=p['fit_cap']:raise ValueError('Fit cap exceeded')
            started=now();tick=time.monotonic();model=estimator(model_spec).fit(train)
            learner=model.stages[-1];s=learner.summary()
            objective=list(map(float,s.objectiveHistory));weights=list(map(float,learner.weights))
            if not all(math.isfinite(x) for x in objective+weights):raise ValueError('Nonfinite fitted model')
            record={'id':identity,'spec':model_spec,'features':list(SMALL),'started_utc':started,'completed_utc':now(),
                'fit_seconds':time.monotonic()-tick,'train_rows':stat.rows,'train_events':stat.events,
                'latest_training_label':str(stat.maturity),'iterations':int(s.totalIterations),
                'iteration_cap':model_spec['max_iter'],'initial_objective':objective[0],
                'final_objective':objective[-1],'objective_history':objective,'weights_count':len(weights)}
            record['reached_iteration_cap']=record['iterations']>=record['iteration_cap'];r['fits'].append(record)
            path=root+'/models/'+identity;model.write().save(path)
            r['models'][identity]={'uri':uri(p,prefix+'/models/'+identity),'features':list(SMALL),'spec':model_spec}
            evaluate(score_model(model,frames[2016]),identity,2016)
            put_json(s3,p,evidence+'/progress.json',{'updated_utc':now(),'actual_fits':len(r['fits']),'latest_fit':record,'latest_metrics':r['results'][-1]['metrics']})
            return model
        models={}
        r['baseline_reproduction']=[]
        for identity,model_uri in sorted(p['baseline_models'].items()):
            model=PipelineModel.load(model_uri);models[identity]=model
            learner=model.stages[-1]
            if identity!='LR8' and (learner.getLayers()!=[8,8,2] or learner.getMaxIter()!=100):
                raise ValueError('Original neural architecture or budget differs')
            r['models'][identity]={'uri':model_uri,'features':list(SMALL),'source':'Original saved model; no refit'}
            r['baseline_reproduction'].append({'id':identity,**compare(score_model(model,frames[2016]),
                spark.read.parquet(uri(p,p['baseline_references'][identity])),.1)})
            evaluate(score_model(model,frames[2016]),identity,2016)
        for spec in specs():models[spec['id']]=fit(spec['id'],spec)
        if len(r['fits'])!=p['fit_cap']:raise ValueError('Expected exactly six new fits')
        for budget in BUDGETS:
            identity=ensemble_id(budget)
            members=['N8_s'+str(seed) if budget==100 else 'N8_i'+str(budget)+'_s'+str(seed) for seed in SEEDS]
            r['ensembles'][identity]={'members':members,'aggregation':'equal probability mean rounded to 12 decimals'}
            scored=frames[2016].join(mean_scores([score_model(models[i],frames[2016]) for i in members]),keys)
            evaluate(scored,identity,2016)
        selected=choose(r['results']);r['selection']={'selected':selected,'members':r['ensembles'][selected]['members'],
            'selection_year':2016,'primary_fraction':.1,'frozen_utc':now(),
            'rule':p['selection']}
        put_json(s3,p,evidence+'/selection.json',r['selection'])
        # No 2017 frame is read in this experiment until architecture selection is saved.
        r['assessment_started_utc']=now();put_json(s3,p,evidence+'/assessment-started.json',{'started_utc':r['assessment_started_utc'],'scope':r['scope']})
        frames[2017]=spark.read.parquet(uri(p,p['test_frame_prefix'])).cache();check_cohort(frames[2017],2017)
        r['risk_reproduction']['2017']=compare(score_model(risk,frames[2017]),spark.read.parquet(uri(p,p['risk_references']['2017'])),.1)
        for identity,model in [('RISK',risk),('LR8',models['LR8'])]+[(i,models[i]) for i in r['selection']['members']]:
            evaluate(score_model(model,frames[2017]),identity,2017)
        for identity in ['history_frequency','historical_sigma','global_frequency','never_event']:
            evaluate(score_baseline(frames[2017],identity,18497/64528),identity,2017,constant=identity in ['global_frequency','never_event'])
        members=r['selection']['members'];scored=frames[2017].join(mean_scores([score_model(models[i],frames[2017]) for i in members]),keys)
        evaluate(scored,selected,2017)
        if selected!='E100':
            baseline=frames[2017].join(mean_scores([score_model(models[i],frames[2017]) for i in r['ensembles']['E100']['members']]),keys)
            evaluate(baseline,'E100',2017)
        for year in [2016,2017]:
            evaluate(score_model(risk,frames[year]),'RISK',year,.15) if year==2017 else None
            members=r['selection']['members'];evaluate(frames[year].join(mean_scores([score_model(models[i],frames[year]) for i in members]),keys),selected,year,.15)
            evaluate(score_baseline(frames[year],'history_frequency',18497/64528),'history_frequency',year,.15)
        rows={(x['year'],x['id'],x['fraction']):x['metrics'] for x in r['results']}
        r['paired_differences']=[]
        for other in ['RISK','history_frequency','LR8','global_frequency','E100']:
            groups={i:{str(x['anchor_date']):x for x in r['weekly'] if x['year']==2017 and x['fraction']==.1 and x['id']==i} for i in [selected,other]}
            if set(groups[selected])!=set(groups[other]):raise ValueError('Paired week keys differ')
            r['paired_differences'].append({'baseline':other,'intervals':{k:block_interval([groups[selected][day][k]-groups[other][day][k] for day in sorted(groups[selected]) if groups[selected][day].get(k) is not None and groups[other][day].get(k) is not None],block=8) for k in ['average_precision','precision','recall','brier']}})
        chosen=rows[2017,selected,.1]
        def better(other):
            base=rows[2017,other,.1];ci=next(x['intervals']['average_precision'] for x in r['paired_differences'] if x['baseline']==other)
            return {'ap_gain':chosen['mean_weekly_ap']-base['mean_weekly_ap'],'brier_change':chosen['brier']-base['brier'],
                'recall_change':chosen['recall_at_alert_budget']-base['recall_at_alert_budget'],
                'positive_ap_interval':ci['lower']>0}
        r['assessment']={'selected':selected,'against':{i:better(i) for i in ['RISK','history_frequency','LR8','E100']},'scope':r['scope']}
        validation={x['id']:x['metrics'] for x in r['results'] if x['year']==2016 and x['fraction']==.1}
        best,base=validation[selected],validation['E100']
        r['validation_improvement']={'selected':selected,
            'ap_gain':best['mean_weekly_ap']-base['mean_weekly_ap'],
            'brier_change':best['brier']-base['brier'],
            'recall_change':best['recall_at_alert_budget']-base['recall_at_alert_budget'],
            'scope':'Descriptive validation comparison; no automatic default-model replacement'}
        r['exported_files']=export_tree(s3,p,root,prefix);r['status']='completed_exploratory_convergence_comparison'
    else:
        with s3.get_object(Bucket=p['bucket'],Key=evidence+'/develop.json')['Body'] as body:d=json.loads(body.read())
        frames[2017]=spark.read.parquet(uri(p,p['test_frame_prefix'])).cache();check_cohort(frames[2017],2017)
        r['reload_checks']=[];loaded={}
        for identity,record in d['models'].items():
            model=PipelineModel.load(record['uri']);loaded[identity]=model
            for ref in record.get('references',[]):
                r['reload_checks'].append({'id':identity,'year':ref['year'],**compare(score_model(model,frames[ref['year']]),spark.read.parquet(ref['uri']),ref['fraction'])})
        for identity,record in d['ensembles'].items():
            for ref in record.get('references',[]):
                frame=frames[ref['year']];scored=frame.join(mean_scores([score_model(loaded[i],frame) for i in record['members']]),keys)
                r['reload_checks'].append({'id':identity,'year':ref['year'],**compare(scored,spark.read.parquet(ref['uri']),ref['fraction'])})
        r['status']='completed_fresh_neural_reload'
    r['completed_utc']=now();r['elapsed_seconds']=time.monotonic()-clock
    verify_inputs(s3,p);put_json(s3,p,evidence+'/'+a.phase+'.json',r);spark.stop()

if __name__=='__main__':main()
