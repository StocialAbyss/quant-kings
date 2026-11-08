"""Sequential five-approach search with an explicit early-stop rule and 37-fit cap."""
from datetime import date
import json
import time
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession,functions as F
from review_io import arguments,client,now,uri,verify_inputs,put_json,export_tree
from improve_features import feature_universe,observed,score_direct
from run_improvement import feature_names
from run_single_feature import estimator
from batch_features import additions
from approach_tools import REGISTERED_UTC,SMALL_SETS,INTERACTIONS,interaction_columns,training,choose,blend,good_enough
from review_models import score_baseline
from metrics import weekly,summary,block_interval


def main():
    args,plan=arguments(__doc__)
    s3=client(plan);verify_inputs(s3,plan);clock=time.monotonic()
    spark=(SparkSession.builder.appName('QuantKings-FiveApproaches-'+args.phase)
        .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence='evidence/approaches/'+args.run_id
    prefix='outputs/approaches/'+args.run_id+'/'+args.phase
    root='/user/hadoop/quant-kings/approaches/'+args.run_id+'/'+args.phase
    report={'run_id':args.run_id,'source_commit':args.source_commit,'registered_utc':REGISTERED_UTC,'started_utc':now(),
        'phase':args.phase,'application_id':spark.sparkContext.applicationId,'results':[],'weekly':[],
        'fits':[],'models':{},'approaches':[],'reload_checks':[],'test_2017_evaluated':False,
        'selection_policy':'Mean 2014/2015 weekly balanced accuracy, then IC, then ID; never select using 2016',
        'gate_policy':'2016 balanced accuracy and IC beat reversal20; balanced accuracy beats reversal20 in >=2 folds; paired 2016 weekly balanced-accuracy interval lower >0; blends also beat rank-only reversal control'}
    audit=spark.read.parquet(uri(plan,plan['price_audit_prefix'])).where(F.year('anchor_date')<=2016)
    prices=spark.read.parquet(uri(plan,plan['cleaned_prices_prefix'])).where(F.year('date')<=2016)
    universe=interaction_columns(feature_universe(audit,prices,plan['price_features']).join(additions(prices),['Name','history_date'],'left'))
    universe=universe.repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
    required=set(feature_names(plan,True)+[x for names in SMALL_SETS.values() for x in names]+INTERACTIONS)
    invalid=F.lit(False)
    for name in required:
        invalid=invalid|F.col(name).isNull()|F.isnan(name)|(F.abs(name)==float('inf'))
    n=universe.count()
    if universe.select('Name','anchor_date').distinct().count()!=n or universe.where(invalid|(F.col('history_date')>=F.col('anchor_date'))).limit(1).count():
        raise ValueError('Invalid forecast universe; never silently reduce cohorts')
    report['forecast_rows']=n
    validations={y:universe.where(F.year('anchor_date')==y).cache() for y in [2014,2015,2016]}
    for year,frame in validations.items():
        if observed(frame,year).count()!=plan['expected_validation_rows'][str(year)]:
            raise ValueError('Changed evaluation cohort')
    full_train={y:training(observed(universe),y).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache() for y in [2014,2015,2016]}
    for year,frame in full_train.items():
        if frame.count()!=plan['expected_train_rows'][str(year)]:
            raise ValueError('Changed expanding training cohort')
    spec_map={}

    def save_progress(message):
        put_json(s3,plan,evidence+'/progress.json',{'updated_utc':now(),'message':message,'fit_count':len(report['fits']),
            'approaches':report['approaches'],'latest_result':report['results'][-1] if report['results'] else None})

    def evaluate(scored,identity,year,save=True):
        scored=scored.cache();scored.count()
        bad=F.col('score').isNull()|F.isnan('score')|(F.abs('score')==float('inf'))
        if scored.where(bad).limit(1).count():
            raise ValueError('Invalid predictions')
        data=[r.asDict() for r in weekly(observed(scored,year),plan['shortlist_fraction'],plan['source_action_dates']).orderBy('anchor_date').collect()]
        report['results'].append({'id':identity,'year':year,'metrics':summary(data),'cutoff_forecasts':scored.count()})
        report['weekly'] += [{'id':identity,'year':year,**r} for r in data]
        if save:
            scored.select('Name','anchor_date','score','decision').write.parquet(root+'/reference/'+str(year)+'/'+identity)
        scored.unpersist()

    def fit_predict(identity,year,names,family,train=None):
        if len(report['fits'])>=37:
            raise ValueError('Predeclared 37-fit budget exceeded')
        train=full_train[year] if train is None else train
        train=train.repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
        count=train.count();started=now();tick=time.monotonic()
        model=estimator(names,family,plan['seed']).fit(train)
        path=root+'/models/'+str(year)+'/'+identity
        model.write().save(path)
        record={'id':identity,'year':year,'features':names,'family':family,'train_rows':count,
            'started_utc':started,'fit_seconds':time.monotonic()-tick,'path':path,
            'uri':uri(plan,prefix+'/models/'+str(year)+'/'+identity)}
        report['models'][str(year)+'/'+identity]=record
        evaluate(score_direct(model,validations[year]),identity,year)
        record['completed_utc']=now();report['fits'].append(record.copy())
        save_progress('Completed '+str(year)+' '+identity)
        print('COMPLETED',year,identity,'fits',len(report['fits']),flush=True)
        # Do not unpersist a shared full_train cache through this derived frame.
        train.unpersist()
        return model

    def metric(identity,year):
        return next(x['metrics'] for x in report['results'] if x['id']==identity and x['year']==year)

    def rows(identity,year):
        return {str(x['anchor_date']):x for x in report['weekly'] if x['id']==identity and x['year']==year}

    def gate(identity,rank_control=None):
        positive=sum(metric(identity,y)['balanced_accuracy']>metric('reversal20',y)['balanced_accuracy'] for y in [2014,2015,2016])
        left,right=rows(identity,2016),rows('reversal20',2016)
        if set(left)!=set(right):
            raise ValueError('Gate weeks mismatch')
        intervals={k:block_interval([left[d][k]-right[d][k] for d in sorted(left)
            if left[d].get(k) is not None and right[d].get(k) is not None]) for k in ['balanced_accuracy','accuracy','ic']}
        result={'id':identity,'positive_folds_vs_reversal20':positive,'paired_2016_vs_reversal20':intervals,
            'passed':good_enough(metric(identity,2016),metric('reversal20',2016),positive,intervals['balanced_accuracy'],
                metric(rank_control,2016) if rank_control else None)}
        return result

    def finish_stage(stage):
        stage['completed_utc']=now();report['approaches'].append(stage)
        report.setdefault('stage_exports',{})[stage['id']]=export_tree(s3,plan,root,prefix)
        put_json(s3,plan,evidence+'/after-'+stage['id']+'.json',report)
        save_progress('Finished '+stage['id'])

    if args.phase=='develop':
        for year in [2014,2015,2016]:
            for baseline in ['reversal20','reversal5','momentum55']:
                evaluate(score_baseline(validations[year],baseline,.5),baseline,year,False)
        # A1: choices are frozen using the early folds before the selected 2016 fit.
        stage={'id':'A1','name':'Smaller feature sets','started_utc':now()}
        for name,names in {**SMALL_SETS,'reference20':feature_names(plan,True)}.items():
            for family in ['logistic','boost']:
                identity='A1_'+name+'_'+family;spec_map[identity]={'features':names,'family':family}
                for year in [2014,2015]:
                    fit_predict(identity,year,names,family)
        a1=choose(report['results'],[x for x in spec_map if 'reference20' not in x])
        for identity in [a1,'A1_reference20_logistic','A1_reference20_boost']:
            spec=spec_map[identity];fit_predict(identity,2016,spec['features'],spec['family'])
        stage.update({'selected':a1,'gate':gate(a1),'selection_candidates':[x for x in spec_map if 'reference20' not in x]})
        finish_stage(stage);stopped=stage['gate']['passed'];eligible=[a1]
        # A2: learning curves diagnose fit; no parameters are changed from the diagnosis.
        if not stopped:
            stage={'id':'A2','name':'Training and validation diagnostics','started_utc':now(),'curves':[]}
            spec=spec_map[a1];train=full_train[2015]
            anchors=[r[0] for r in train.select('anchor_date').distinct().orderBy('anchor_date').collect()]
            for fraction in [.33,.66,1.]:
                if fraction==1.:
                    subset=train;model=PipelineModel.load(report['models']['2015/'+a1]['path']);identity=a1
                else:
                    cutoff=anchors[max(0,int(len(anchors)*fraction)-1)]
                    subset=train.where((F.col('anchor_date')<=F.lit(cutoff))&(F.col('end_date')<=F.lit(cutoff))).cache()
                    identity='A2_prefix'+str(int(fraction*100));model=fit_predict(identity,2015,spec['features'],spec['family'],subset)
                training_rows=[r.asDict() for r in weekly(score_direct(model,subset),plan['shortlist_fraction'],plan['source_action_dates']).orderBy('anchor_date').collect()]
                stage['curves'].append({'fraction':fraction,'id':identity,'train_rows':subset.count(),
                    'train_metrics':summary(training_rows),'validation_metrics':metric(identity,2015),
                    'latest_training_label':str(subset.agg(F.max('end_date')).first()[0])})
            stage['gate']={'passed':False,'reason':'Diagnostic only; no candidate promoted and no data-driven hyperparameter changes'}
            finish_stage(stage)
        # A3: compare rolling annual training windows while keeping the prediction cohort fixed.
        if not stopped:
            stage={'id':'A3','name':'Rolling training windows','started_utc':now(),'reused_fits':[]}
            candidates=[];spec=spec_map[a1]
            for months in [12,24]:
                identity='A3_rolling'+str(months);candidates.append(identity)
                spec_map[identity]={**spec,'months':months}
                for year in [2014,2015]:
                    subset=training(observed(universe),year,months)
                    if subset.count()==plan['expected_train_rows'][str(year)]:
                        original=report['models'][str(year)+'/'+a1]
                        model=PipelineModel.load(original['path'])
                        report['models'][str(year)+'/'+identity]={**original,'id':identity,'reused_from':a1}
                        evaluate(score_direct(model,validations[year]),identity,year)
                        stage['reused_fits'].append({'year':year,'id':identity,'source':a1})
                    else:
                        fit_predict(identity,year,spec['features'],spec['family'],subset)
            a3=choose(report['results'],candidates);spec=spec_map[a3]
            fit_predict(a3,2016,spec['features'],spec['family'],training(observed(universe),2016,spec['months']))
            stage.update({'selected':a3,'gate':gate(a3)});finish_stage(stage)
            stopped=stage['gate']['passed'];eligible.append(a3)
        # A4: interactions are independent additions to the A1 winner, never stacked.
        if not stopped:
            stage={'id':'A4','name':'Targeted interactions','started_utc':now()};candidates=[]
            for extra in INTERACTIONS:
                identity='A4_'+extra;candidates.append(identity)
                spec_map[identity]={'features':spec_map[a1]['features']+[extra],'family':spec_map[a1]['family']}
                for year in [2014,2015]:
                    fit_predict(identity,year,spec_map[identity]['features'],spec_map[identity]['family'])
            a4=choose(report['results'],candidates);spec=spec_map[a4]
            fit_predict(a4,2016,spec['features'],spec['family'])
            stage.update({'selected':a4,'gate':gate(a4)});finish_stage(stage)
            stopped=stage['gate']['passed'];eligible.append(a4)
        # A5: ranks are formed on all cutoff names before outcome filtering.
        if not stopped:
            stage={'id':'A5','name':'Blend with reversal baseline','started_utc':now()}
            underlying=choose(report['results'],eligible)
            alphas=[0.,.1,.25,.5,.75,1.]
            def blended(alpha,year):
                reference=spark.read.parquet(root+'/reference/'+str(year)+'/'+underlying).select('Name','anchor_date',F.col('score').alias('_mlscore'))
                frame=validations[year].join(reference,['Name','anchor_date'],'left')
                if frame.where(F.col('_mlscore').isNull()).limit(1).count():
                    raise ValueError('Blend model forecast missing at cutoff')
                return blend(frame,alpha)
            identity_for=lambda alpha:'A5_weight'+str(int(alpha*100))
            for alpha in alphas:
                for year in [2014,2015]:
                    evaluate(blended(alpha,year),identity_for(alpha),year)
            selected=choose(report['results'],[identity_for(x) for x in [.1,.25,.5,.75]])
            alpha=next(x for x in alphas if identity_for(x)==selected)
            for weight in [0.,alpha,1.]:
                evaluate(blended(weight,2016),identity_for(weight),2016)
            rule={'alpha':alpha,'underlying_model':underlying,'model_uri':report['models']['2016/'+underlying]['uri'],
                'ranks':'Average-tie percentiles over all cutoff-eligible names, centered at .5; no future-outcome filtering',
                'classification':'sign(past_direction * blended score); not calibrated probabilities','feature_spec':spec_map[underlying]}
            report['blend_rule']=rule;put_json(s3,plan,evidence+'/blend-rule.json',rule)
            stage.update({'selected':selected,'underlying_model':underlying,'alpha':alpha,'gate':gate(selected,'A5_weight0')})
            finish_stage(stage);stopped=stage['gate']['passed']
        report['stopped_early']=stopped
        report['approaches_not_run']=[x for x in ['A1','A2','A3','A4','A5'] if x not in {a['id'] for a in report['approaches']}]
        report['model_specs']=spec_map
        report['reload_targets']=[{'year':2016,'id':x} for x in sorted(set([a['selected'] for a in report['approaches'] if a['id'] in ['A1','A3','A4']]+['A1_reference20_logistic','A1_reference20_boost']))]
        report['exported_files']=export_tree(s3,plan,root,prefix)
        report['status']='completed_sequential_search_no_2017'
    else:
        with s3.get_object(Bucket=plan['bucket'],Key=evidence+'/develop.json')['Body'] as body:
            frozen=json.loads(body.read())
        if frozen['status']!='completed_sequential_search_no_2017':
            raise ValueError('Missing completed development')
        def compare(actual,identity):
            expected=spark.read.parquet(uri(plan,'outputs/approaches/'+args.run_id+'/develop/reference/2016/'+identity))
            actual=actual.select('Name','anchor_date',F.col('score').alias('actual'),F.col('decision').alias('actual_decision'))
            keys=['Name','anchor_date']
            if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():
                raise ValueError('Reload key mismatch')
            joined=actual.join(expected,keys)
            error=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('score')))).first()[0])
            decisions=joined.where('actual_decision!=decision').count()
            if error>1e-10 or decisions:
                raise ValueError('Reload predictions changed')
            report['reload_checks'].append({'id':identity,'max_absolute_error':error,'different_decisions':decisions})
        for item in frozen['reload_targets']:
            identity=item['id'];record=frozen['models']['2016/'+identity]
            compare(score_direct(PipelineModel.load(record['uri']),validations[2016]),identity)
        if frozen.get('blend_rule'):
            rule=frozen['blend_rule'];model=PipelineModel.load(rule['model_uri'])
            frame=score_direct(model,validations[2016]).withColumn('_mlscore',F.col('score'))
            compare(blend(frame,rule['alpha']),'A5_weight'+str(int(rule['alpha']*100)))
        report['status']='completed_fresh_reload_no_2017'
    report['completed_utc']=now();report['elapsed_seconds']=time.monotonic()-clock
    verify_inputs(s3,plan);put_json(s3,plan,evidence+'/'+args.phase+'.json',report)
    spark.stop()


if __name__=='__main__':
    main()
