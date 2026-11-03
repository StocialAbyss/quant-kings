"""Sequential alert-budget study, then conditional shallow boosting study."""
import json
import time
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession,functions as F
from review_io import arguments,client,now,uri,verify_inputs,put_json,export_tree
from downside_features import EXPANDED,HORIZON,LOSS,training,realised
from downside_metrics import alerts,weekly,summary,rank_metrics
from run_downside import score_model
from downside_decisions import BUDGETS,budget_id,policy_choice,policy_gate,grid,tree_pipeline,tree_choice,tree_gate
from metrics import block_interval

def main():
    a,p=arguments(__doc__);s3=client(p);verify_inputs(s3,p);clock=time.monotonic()
    if HORIZON!=20 or LOSS!=-.05 or p['fit_cap']!=17:raise ValueError('Registered target/cap differs')
    spark=(SparkSession.builder.appName('QuantKings-DecisionStudy-'+a.phase)
        .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence='evidence/downside-decisions/'+a.run_id;prefix='outputs/downside-decisions/'+a.run_id+'/'+a.phase
    root='/user/hadoop/quant-kings/downside-decisions/'+a.run_id+'/'+a.phase
    r={'run_id':a.run_id,'source_commit':a.source_commit,'phase':a.phase,'started_utc':now(),
        'application_id':spark.sparkContext.applicationId,'plan':p,'results':[],'weekly':[],'fits':[],
        'models':{},'test_2017_evaluated':False,'default_model_changed':False}
    u=spark.read.parquet(uri(p,p['prepared_prefix'])).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
    n=u.count()
    if n!=p['expected_forecast_rows'] or u.select('Name','anchor_date').distinct().count()!=n:raise ValueError('Forecast universe differs')
    invalid=F.lit(False)
    for c in EXPANDED:invalid=invalid|F.col(c).isNull()|F.isnan(c)|(F.abs(c)==float('inf'))
    if u.where(invalid|(F.col('history_date')>=F.col('anchor_date'))|(F.col('latest_maturity_date')>F.col('history_date'))).limit(1).count():raise ValueError('Invalid/future feature')
    vals={y:u.where(F.year('anchor_date')==y).cache() for y in [2014,2015,2016]}
    for c in p['cohorts']:
        y=c['year'];v=realised(vals[y],y).agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events')).first()
        if vals[y].count()!=c['cutoff_forecasts'] or v.rows!=c['rows'] or v.events!=c['events']:raise ValueError('Cohort differs')
    keys=['Name','anchor_date'];scored_refs={};refs={}

    def compare(actual,expected,fraction=.1):
        actual=alerts(actual,fraction).select(*keys,F.col('risk_score').alias('actual'),F.col('alert').alias('actual_alert'))
        if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():raise ValueError('Reference keys differ')
        joined=actual.join(expected,keys);error=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('risk_score')))).first()[0])
        changed=joined.where('actual_alert!=alert').count()
        if error>1e-10 or changed:raise ValueError('Reference predictions differ')
        return {'max_probability_error':error,'different_alerts':changed,'fraction':fraction,'rows':actual.count()}

    def evaluate(frame,identity,year,fraction):
        scored=alerts(frame,fraction).cache();count=scored.count();flags=scored.where('alert').count()
        if scored.where(F.col('risk_score').isNull()|F.isnan('risk_score')|(F.abs('risk_score')==float('inf'))).limit(1).count():raise ValueError('Invalid score')
        known=realised(scored,year).cache();rows=[x.asDict() for x in weekly(known).orderBy('anchor_date').collect()]
        m=summary(rows);q=rank_metrics(known).first();m.update({'pooled_ap':q.average_precision,'pooled_auc':q.roc_auc,
            'f2':5*m['tp']/(5*m['tp']+4*m['fn']+m['fp'])})
        r['results'].append({'id':identity,'year':year,'fraction':fraction,'metrics':m,'cutoff_forecasts':count,
            'cutoff_alerts':flags,'unavailable_outcomes':count-m['rows'],'unavailable_alert_outcomes':flags-m['alerts']})
        r['weekly'] += [{'id':identity,'year':year,**x} for x in rows]
        path=root+'/reference/'+str(year)+'/'+identity
        scored.select(*keys,'risk_score','probability_event','alert').write.parquet(path);refs[year,identity]=path
        known.unpersist();scored.unpersist()

    if a.phase=='develop':
        for y in [2014,2015,2016]:
            ref=spark.read.parquet(uri(p,p['risk_references'][str(y)]))
            expected=vals[y].select(*keys)
            if ref.select(*keys).distinct().count()!=ref.count() or ref.select(*keys).exceptAll(expected).limit(1).count() or expected.exceptAll(ref.select(*keys)).limit(1).count():raise ValueError('Risk cohort keys differ')
            scored_refs[y]=vals[y].join(ref.select(*keys,'risk_score','probability_event'),keys).cache()
        for y in [2014,2015]:
            for fraction in BUDGETS:evaluate(scored_refs[y],budget_id(fraction),y,fraction)
        choice,checks=policy_choice(r['results'])
        fraction=next(f for f in BUDGETS if budget_id(f)==choice)
        r['policy_selection']={'selected':choice,'fraction':fraction,'checks':checks,'frozen_utc':now(),
            'scope':'Guardrails are research assumptions, not verified analyst costs or investment utility'}
        put_json(s3,p,evidence+'/policy-selection.json',r['policy_selection'])
        for f in BUDGETS:evaluate(scored_refs[2016],budget_id(f),2016,f)
        metrics={(x['year'],x['id']):x['metrics'] for x in r['results']}
        for y in [2014,2015,2016]:
            for f in BUDGETS:
                for k in ['mean_weekly_ap','mean_weekly_auc','brier']:
                    if abs(metrics[y,budget_id(f)][k]-metrics[y,'P10'][k])>1e-12:raise ValueError('Threshold changed ranking/probability metrics')
        confirmation=policy_gate(r['results'],choice,(2016,))
        r['policy_assessment']={'confirmation':confirmation,'passed':choice!='P10' and confirmation['accepted'],
            'ranking_score_improved':False,'decision_utc':now()}
        put_json(s3,p,evidence+'/policy-assessment.json',r['policy_assessment'])
        # This branch is fixed before any tree fit; no tree search if policy passes.
        r['tree_experiment_triggered']=not r['policy_assessment']['passed'] or p.get('continue_for_ranking',False)
        r['tree_trigger_reason']='Predictive-score goal remains unmet because threshold changes preserve AP' if p.get('continue_for_ranking',False) else 'Original conditional operating-point protocol'
        risk=PipelineModel.load(p['risk_model_uri'])
        r['risk_reproduction']=compare(score_model(risk,vals[2016]),spark.read.parquet(uri(p,p['risk_references']['2016'])))
        chosen_fraction=fraction if r['policy_assessment']['passed'] else .1
        riskref=root+'/reference/2016/RISK'
        alerts(scored_refs[2016],chosen_fraction).select(*keys,'risk_score','probability_event','alert').write.parquet(riskref)
        r['models']['RISK']={'uri':p['risk_model_uri'],'reference':uri(p,prefix+riskref[len(root):]),'fraction':chosen_fraction,'source':'existing frozen risk-only pipeline; no refit'}
        if r['tree_experiment_triggered']:
            trains={}
            for y in [2014,2015,2016]:
                train=training(u,y).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
                stat=train.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events'),F.max('label_end_date').alias('maturity')).first()
                expected=next(x for x in p['training_priors'] if x['year']==y)
                if stat.rows!=expected['rows'] or stat.events!=expected['events'] or str(stat.maturity)>=str(y)+'-01-01':raise ValueError('Training purge differs')
                trains[y]=(train,stat)
            def fit(spec,year):
                if len(r['fits'])>=17:raise ValueError('Fit cap exceeded')
                train,stat=trains[year];started=now();tick=time.monotonic();model=tree_pipeline(spec).fit(train)
                learner=model.stages[-1]
                record={'id':spec['id'],'year':year,'spec':spec,'train_rows':stat.rows,'train_events':stat.events,
                    'latest_training_label':str(stat.maturity),'started_utc':started,'completed_utc':now(),
                    'fit_seconds':time.monotonic()-tick,'trees':int(learner.getNumTrees),
                    'feature_importances':dict(zip(spec['features'],map(float,learner.featureImportances)))}
                r['fits'].append(record);evaluate(score_model(model,vals[year]),spec['id'],year,.1)
                if year==2016:
                    path=root+'/models/'+spec['id'];model.write().save(path)
                    r['models'][spec['id']]={'uri':uri(p,prefix+'/models/'+spec['id']),
                        'reference':uri(p,prefix+refs[year,spec['id']][len(root):]),'fraction':.1}
                put_json(s3,p,evidence+'/progress.json',{'updated_utc':now(),'actual_fits':len(r['fits']),
                    'latest_fit':record,'latest_metrics':r['results'][-1]['metrics']})
                print('COMPLETED',year,spec['id'],len(r['fits']),flush=True)
            specs=grid()
            for spec in specs:
                for y in [2014,2015]:fit(spec,y)
            selected,gates,eligible=tree_choice(r['results'])
            chosen=next(s for s in specs if s['id']==selected)
            r['tree_selection']={'selected':selected,'spec':chosen,'checks':gates,'early_eligible':eligible,'frozen_utc':now(),
                'scope':'If none passes, assess best early configuration once in 2016 as diagnostic; no promotion'}
            put_json(s3,p,evidence+'/tree-selection.json',r['tree_selection'])
            fit(chosen,2016)
            r['tree_confirmation']=tree_gate(r['results'],selected,(2016,))
            pairs={i:{str(x['anchor_date']):x for x in r['weekly'] if x['year']==2016 and x['id']==i} for i in [selected,'P10']}
            if set(pairs[selected])!=set(pairs['P10']):raise ValueError('Paired weeks differ')
            r['paired_differences']={k:block_interval([pairs[selected][day][k]-pairs['P10'][day][k] for day in sorted(pairs[selected])],block=8)
                for k in ['average_precision','precision','recall','brier']}
            r['tree_assessment']={'passed':eligible and r['tree_confirmation']['accepted'] and r['paired_differences']['average_precision']['lower']>0,
                'scope':'Exposed-year development evidence; no independent confirmation or portfolio-profit claim'}
        r['exported_files']=export_tree(s3,p,root,prefix);r['status']='completed_sequential_policy_and_tree_study_no_2017'
    else:
        with s3.get_object(Bucket=p['bucket'],Key=evidence+'/develop.json')['Body'] as body:d=json.loads(body.read())
        r['reload_checks']=[]
        for identity,m in d['models'].items():
            check=compare(score_model(PipelineModel.load(m['uri']),vals[2016]),spark.read.parquet(m['reference']),m['fraction'])
            r['reload_checks'].append({'id':identity,**check})
        r['status']='completed_fresh_decision_model_reload_no_2017'
    r['completed_utc']=now();r['elapsed_seconds']=time.monotonic()-clock
    verify_inputs(s3,p);put_json(s3,p,evidence+'/'+a.phase+'.json',r);spark.stop()

if __name__=='__main__':main()
