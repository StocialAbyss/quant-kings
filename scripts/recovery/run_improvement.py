"""Fixed direct-target and richer-feature development comparison; never evaluates 2017."""
import time
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, GBTClassifier
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import SparkSession, functions as F
from review_io import arguments, client, now, uri, verify_inputs, put_json, export_tree
from review_models import pipeline as control_pipeline, score_model, score_baseline, selection_key
from features import fold_data
from metrics import weekly, summary, block_interval
from improve_features import EXTRA,feature_universe,observed,score_direct,mark_selective


def feature_names(plan,enhanced=False):
    ranked=['rank_'+x for x in plan['price_features']]
    return ranked+plan['price_features']+EXTRA if enhanced else ranked


def estimator(plan,spec):
    names=feature_names(plan,spec['enhanced'])
    common={'featuresCol':'features','labelCol':'up_label'}
    if spec['family']=='linear':
        model=LogisticRegression(**common,regParam=.01,elasticNetParam=0.,maxIter=100,tol=1e-8,standardization=False)
    else:
        model=GBTClassifier(**common,maxDepth=2,maxIter=30,minInstancesPerNode=50,stepSize=.1,
                            subsamplingRate=.8,seed=plan['seed'],maxBins=32)
    return Pipeline(stages=[VectorAssembler(inputCols=names,outputCol='assembled',handleInvalid='error'),
        StandardScaler(inputCol='assembled',outputCol='features',withMean=True,withStd=True),model])


def main():
    args,plan=arguments(__doc__);s3=client(plan);verify_inputs(s3,plan)
    started=now();clock=time.monotonic()
    spark=(SparkSession.builder.appName('QuantKings-Improvement-'+args.phase)
           .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence='evidence/improvement/'+args.run_id;prefix='outputs/improvement/'+args.run_id+'/'+args.phase
    root='/user/hadoop/quant-kings/improvement/'+args.run_id+'/'+args.phase
    report={'run_id':args.run_id,'source_commit':args.source_commit,'started_utc':started,'phase':args.phase,
            'application_id':spark.sparkContext.applicationId,'spark_version':spark.version,'plan':plan,
            'results':[],'weekly':[],'checkpoints':{},'fit_count':0,'status':'running','test_2017_evaluated':False}
    audit=spark.read.parquet(uri(plan,plan['price_audit_prefix'])).where(F.year('anchor_date')<=2016)
    prices=spark.read.parquet(uri(plan,plan['cleaned_prices_prefix'])).where(F.year('date')<=2016)
    universe=feature_universe(audit,prices,plan['price_features']).repartition(4).cache()
    universe.count()
    if universe.select('Name','anchor_date').distinct().count()!=universe.count():raise ValueError('Duplicate forecast keys')
    if universe.where('history_date>=anchor_date').limit(1).count():raise ValueError('Future feature date')
    cols=feature_names(plan,True)
    bad=None
    for name in cols:
        flag=F.col(name).isNull()|F.isnan(name)|(F.abs(name)==float('inf'))
        bad=flag if bad is None else bad|flag
    if universe.where(bad).limit(1).count():raise ValueError('Invalid enhanced features; no silent cohort reduction')
    report['feature_audit']={'forecast_rows':universe.count(),'neutral_range':universe.where('neutral_range').count(),
                             'neutral_scale':universe.where('neutral_scale').count(),'enhanced_feature_count':len(cols)}

    def evaluate(scored,identity,year,baseline=False):
        scored=mark_selective(scored,plan['selective_fraction'],baseline and identity in plan['price_baselines']).cache();scored.count()
        invalid=F.col('score').isNull()|F.isnan('score')|(F.abs('score')==float('inf'))
        if scored.where(invalid).limit(1).count():raise ValueError('Invalid score')
        realised=observed(scored,year)
        for policy,frame in [('full',realised),('selective20',realised.where('selected'))]:
            data=[r.asDict() for r in weekly(frame,plan['shortlist_fraction'],plan['source_action_dates']).orderBy('anchor_date').collect()]
            report['results'].append({'id':identity,'year':year,'policy':policy,'metrics':summary(data),
                'cutoff_forecasts':scored.where('selected').count() if policy=='selective20' else scored.count(),
                'unavailable_outcomes':(scored.where('selected').count() if policy=='selective20' else scored.count())-frame.count()})
            report['weekly'] += [{'id':identity,'year':year,'policy':policy,**r} for r in data]
        if year==2016:
            scored.select('Name','anchor_date','score','prob_cont','decision','selected').write.parquet(root+'/reference/'+identity)
        scored.unpersist()

    if args.phase=='develop':
        for fold in plan['folds']:
            year=fold['validation_year']
            train,_=fold_data(observed(universe),fold['train_end'],year)
            train=train.cache();validation=universe.where(F.year('anchor_date')==year).cache()
            n=train.count();nval=observed(validation,year).count()
            if n!=plan['expected_train_rows'][str(year)] or nval!=plan['expected_validation_rows'][str(year)]:raise ValueError('Changed comparison cohort')
            majority=float(train.agg(F.avg('label')).first()[0])
            report.setdefault('folds',[]).append({**fold,'train_rows':n,'validation_rows':nval})
            for name in plan['baselines']:
                evaluate(score_baseline(validation,name,majority),name,year,True)
            for spec in plan['controls']:
                if year==2016:
                    model=PipelineModel.load(spec['saved_uri'])
                else:
                    model=control_pipeline(plan,spec['old_spec']).fit(train);report['fit_count']+=1
                scored=score_model(model,validation,'classifier')
                if year==2016:
                    expected=spark.read.parquet(spec['reference_uri'])
                    actual=observed(scored,year).select('Name','anchor_date',F.col('score').alias('actual'))
                    keys=['Name','anchor_date']
                    if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():raise ValueError('Control cohort differs')
                    diff=float(actual.join(expected,keys).agg(F.max(F.abs(F.col('actual')-F.col('score')))).first()[0])
                    if diff>1e-10:raise ValueError('Original control prediction changed')
                    report.setdefault('control_reproduction',[]).append({'id':spec['id'],'max_absolute_difference':diff})
                evaluate(scored,spec['id'],year)
            for spec in plan['candidates']:
                fit_clock=time.monotonic();model=estimator(plan,spec).fit(train);report['fit_count']+=1
                evaluate(score_direct(model,validation),spec['id'],year)
                if year==2016:
                    model.write().save(root+'/models/'+spec['id'])
                    report['checkpoints'][spec['id']]={'spec':spec,'uri':uri(plan,prefix+'/models/'+spec['id']),
                        'features':feature_names(plan,spec['enhanced']),'stages':[type(x).__name__ for x in model.stages]}
                put_json(s3,plan,evidence+'/progress.json',{'year':year,'candidate':spec['id'],'fit_count':report['fit_count'],
                    'application_id':report['application_id'],'seconds':time.monotonic()-clock})
                print('COMPLETED '+str(year)+' '+spec['id']+' '+str(time.monotonic()-fit_clock),flush=True)
            train.unpersist();validation.unpersist()
        final=[r for r in report['results'] if r['year']==2016 and r['policy']=='full']
        new=min([r for r in final if r['id'] in {s['id'] for s in plan['candidates']}],key=selection_key)
        base=min([r for r in final if r['id'] in plan['baselines']],key=selection_key)
        report['selected_by_2016']={'new_model':new['id'],'strongest_baseline':base['id'],
            'baseline_beats_new_model':selection_key(base)<selection_key(new)}
        left={str(r['anchor_date']):r for r in report['weekly'] if r['id']==new['id'] and r['year']==2016 and r['policy']=='full'}
        right={str(r['anchor_date']):r for r in report['weekly'] if r['id']==base['id'] and r['year']==2016 and r['policy']=='full'}
        report['paired_ic_difference']=block_interval([left[d]['ic']-right[d]['ic'] for d in sorted(left) if left[d]['ic'] is not None and right[d]['ic'] is not None])
        report['exported_files']=export_tree(s3,plan,root,prefix);report['status']='completed_development_no_2017'
    else:
        response=s3.get_object(Bucket=plan['bucket'],Key=evidence+'/develop.json')
        with response['Body'] as body:
            import json
            frozen=json.loads(body.read())
        if frozen['status']!='completed_development_no_2017' or frozen['plan']!=plan:raise ValueError('Missing frozen development')
        validation=universe.where(F.year('anchor_date')==2016).cache();report['reload_checks']=[]
        for identity,record in frozen['checkpoints'].items():
            model=PipelineModel.load(record['uri'])
            actual=mark_selective(score_direct(model,validation),plan['selective_fraction']).select('Name','anchor_date',F.col('score').alias('actual'),F.col('selected').alias('actual_selected'))
            expected=spark.read.parquet(uri(plan,'outputs/improvement/'+args.run_id+'/develop/reference/'+identity))
            keys=['Name','anchor_date']
            if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():raise ValueError('Reload keys mismatch')
            joined=actual.join(expected,keys)
            diff=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('score')))).first()[0])
            different=joined.where('actual_selected != selected').count()
            if diff>1e-10 or different:raise ValueError('Reload scores/selections mismatch')
            report['reload_checks'].append({'id':identity,'max_absolute_difference':diff,'different_selections':different})
        report['status']='completed_fresh_reload_no_2017'
    report['completed_utc']=now();report['elapsed_seconds']=time.monotonic()-clock
    put_json(s3,plan,evidence+'/'+args.phase+'.json',report)
    spark.stop()


if __name__=='__main__':
    main()
