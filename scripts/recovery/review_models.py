"""Fixed continuation/reversal model comparison and disclosed reused-period retest."""
from functools import reduce
import json
import time
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.regression import LinearRegression, RandomForestRegressor, GBTRegressor
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F
from review_io import arguments, client, export_tree, now, put_json, uri, verify_inputs
from features import rank_data, fold_data
from metrics import weekly, summary, block_interval


def feature_names(plan, kind):
    ranked=['rank_'+x for x in plan['price_features']]
    return ranked+['direction_'+x for x in plan['price_features']]+['past_direction'] if kind=='classifier' else ranked


def pipeline(plan,spec):
    names=feature_names(plan,spec['kind'])
    stages=[VectorAssembler(inputCols=names,outputCol='assembled',handleInvalid='error'),
            StandardScaler(inputCol='assembled',outputCol='features',withMean=True,withStd=True)]
    label='label' if spec['kind']=='classifier' else 'rank_label'
    common={'featuresCol':'features','labelCol':label}
    if spec['family']=='linear':
        cls=LogisticRegression if spec['kind']=='classifier' else LinearRegression
        estimator=cls(**common,regParam=spec['regParam'],elasticNetParam=0.,maxIter=100,tol=1e-8,standardization=False)
    elif spec['family']=='forest':
        cls=RandomForestClassifier if spec['kind']=='classifier' else RandomForestRegressor
        estimator=cls(**common,numTrees=spec['numTrees'],maxDepth=spec['maxDepth'],minInstancesPerNode=50,
                      featureSubsetStrategy='sqrt',subsamplingRate=.8,seed=plan['seed'],maxBins=32)
    else:
        cls=GBTClassifier if spec['kind']=='classifier' else GBTRegressor
        estimator=cls(**common,maxDepth=spec['maxDepth'],maxIter=spec['maxIter'],minInstancesPerNode=50,
                      stepSize=.1,subsamplingRate=.8,seed=plan['seed'],maxBins=32)
    return Pipeline(stages=stages+[estimator])


def score_model(model, frame, kind):
    p=model.transform(frame)
    if kind=='classifier':
        # Scalar vector extraction avoids pandas/Arrow and keeps the EMR system CLI dependencies intact.
        probability_one=F.udf(lambda value:float(value[1]),'double')
        p=p.withColumn('prob_cont',probability_one('probability'))
        p=p.withColumn('class_score',F.col('prob_cont')).withColumn('decision',(F.col('prob_cont')>=.5).cast('double'))
        return p.withColumn('score',F.when(F.col('past_direction')>0,F.col('prob_cont')).otherwise(1-F.col('prob_cont')))
    return (p.withColumn('score',F.col('prediction')).withColumn('prob_cont',F.lit(None).cast('double'))
             .withColumn('class_score',F.lit(None).cast('double')).withColumn('decision',F.lit(None).cast('double')))


def score_baseline(frame,name,majority_probability):
    if name in ['always_continue','always_reverse','training_majority']:
        prob={'always_continue':1.,'always_reverse':0.,'training_majority':majority_probability}[name]
        p=frame.withColumn('prob_cont',F.lit(prob)).withColumn('class_score',F.lit(prob))
        return (p.withColumn('decision',F.lit(float(prob>=.5)))
                .withColumn('score',F.when(F.col('past_direction')>0,F.lit(prob)).otherwise(1-F.lit(prob))))
    scores={'momentum55':F.col('relative_move_60_skip_5'),'reversal5':-F.col('relative_move_5'),
            'reversal20':-F.col('relative_move_20')}
    p=frame.withColumn('score',scores[name]).withColumn('class_score',F.col('past_direction')*F.col('score'))
    return p.withColumn('decision',(F.col('class_score')>=0).cast('double')).withColumn('prob_cont',F.lit(None).cast('double'))


def selection_key(record):
    metrics=record['metrics']
    ic=metrics['mean_ic'] if metrics['mean_ic'] is not None else float('-inf')
    return (-ic,-metrics['top_decile_precision'],record['id'])


def get_record(s3,plan,key):
    response=s3.get_object(Bucket=plan['bucket'],Key=key)
    with response['Body'] as body:return json.loads(body.read())


def main():
    args,plan=arguments(__doc__)
    start,started=time.monotonic(),now()
    s3=client(plan);verify_inputs(s3,plan)
    spark=(SparkSession.builder.appName('QuantKings-Continuation-Review-'+args.phase)
           .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    prefix='outputs/model-review/'+args.run_id+'/'+args.phase
    evidence='evidence/model-review/'+args.run_id
    root='/user/hadoop/quant-kings/model-review/'+args.run_id+'/'+args.phase
    report={'started_utc':started,'run_id':args.run_id,'source_commit':args.source_commit,'phase':args.phase,
            'application_id':spark.sparkContext.applicationId,'spark_version':spark.version,'plan':plan,
            'experiments':[],'baselines':[],'weekly':[],'status':'running','original_experiments_overwritten':False}

    def read_data(first_year,last_year):
        raw=(spark.read.parquet(uri(plan,plan['price_audit_prefix']))
             .where(F.year('anchor_date').between(first_year,last_year)))
        accepted=raw.where("preparation_status='accepted'")
        audit={'first_year':first_year,'last_year':last_year,'accepted_before_flat_exclusions':accepted.count(),
               'flat_past_rows':accepted.where('relative_move_5=0').count(),
               'flat_future_rows':accepted.where('target=0').count()}
        data=rank_data(raw,plan['price_features']).where(F.year('end_date')<=last_year).repartition(4).cache()
        count=data.count();audit['accepted_continuation_rows']=count
        if count!=data.select('Name','anchor_date').distinct().count():raise ValueError('Duplicate forecast keys')
        if data.where('history_date>=anchor_date OR end_date<=anchor_date').limit(1).count():raise ValueError('Invalid timing')
        report.setdefault('cohort_audits',[]).append(audit)
        return data

    def evaluate(frame,identity,year,category):
        invalid=F.col('score').isNull()|F.isnan('score')|(F.abs('score')==float('inf'))
        if frame.where(invalid).limit(1).count():raise ValueError('Invalid forecast score')
        records=[r.asDict() for r in weekly(frame,plan['shortlist_fraction'],plan['source_action_dates']).orderBy('anchor_date').collect()]
        result={'id':identity,'validation_year':year,'category':category,'metrics':summary(records)}
        for row in records:report['weekly'].append({'id':identity,'validation_year':year,'category':category,**row})
        return result

    if args.phase=='develop':
        data=read_data(2013,2016)
        report['model_checkpoints']={}
        for fold in plan['folds']:
            year=fold['validation_year'];train,validation=fold_data(data,fold['train_end'],year)
            train=train.cache();validation=validation.cache()
            n_train,n_validation=train.count(),validation.count()
            if not n_train or not n_validation:raise ValueError('Empty chronological fold')
            majority=float(train.agg(F.avg('label')).first()[0])
            report.setdefault('folds',[]).append({**fold,'train_rows':n_train,'validation_rows':n_validation,
                'train_last_outcome':str(train.agg(F.max('end_date')).first()[0]),'majority_probability':majority})
            for name in plan['baselines']:
                report['baselines'].append(evaluate(score_baseline(validation,name,majority),name,year,'baseline'))
            for spec in plan['candidates']:
                fit_start=time.monotonic();model=pipeline(plan,spec).fit(train)
                scored=score_model(model,validation,spec['kind']).cache()
                result=evaluate(scored,spec['id'],year,spec['kind']);result['fit_and_evaluate_seconds']=time.monotonic()-fit_start
                report['experiments'].append(result)
                if year==2016:
                    model.write().save(root+'/models/'+spec['id'])
                    scored.select('Name','anchor_date','score').write.parquet(root+'/reference/'+spec['id'])
                    report['model_checkpoints'][spec['id']]={'spec':spec,'uri':uri(plan,prefix+'/models/'+spec['id']),
                        'features':feature_names(plan,spec['kind']),'stages':[type(x).__name__ for x in model.stages]}
                scored.unpersist()
                put_json(s3,plan,evidence+'/progress.json',{'phase':args.phase,'validation_year':year,
                    'candidate':spec['id'],'completed_fits':len(report['experiments']),'application_id':report['application_id']})
                print('CANDIDATE '+str(result),flush=True)
            train.unpersist();validation.unpersist()
        final=[r for r in report['experiments'] if r['validation_year']==2016]
        baselines=[r for r in report['baselines'] if r['validation_year']==2016]
        winner=min(final,key=selection_key);best_baseline=min(baselines,key=selection_key)
        classifier=min([r for r in final if r['category']=='classifier'],
                       key=lambda r:(-r['metrics']['balanced_accuracy'],-r['metrics']['mean_weekly_auc'],r['id']))
        report['selected_by_2016']={'ranking_model':winner['id'],'classifier':classifier['id'],
                                   'strongest_ranking_baseline':best_baseline['id'],
                                   'baseline_is_overall_winner':selection_key(best_baseline)<selection_key(winner)}
        left={str(r['anchor_date']):r for r in report['weekly'] if r['id']==winner['id'] and r['validation_year']==2016}
        right={str(r['anchor_date']):r for r in report['weekly'] if r['id']==best_baseline['id'] and r['validation_year']==2016}
        paired=[left[d]['ic']-right[d]['ic'] for d in sorted(left) if left[d]['ic'] is not None and right[d]['ic'] is not None]
        report['validation_paired_ic_difference']=block_interval(paired,block=plan['bootstrap']['block_weeks'],replicates=plan['bootstrap']['replicates'],seed=plan['bootstrap']['seed'])
        report['fold_comparisons']=[]
        for fold in plan['folds']:
            year=fold['validation_year']
            model=next(r for r in report['experiments'] if r['id']==winner['id'] and r['validation_year']==year)
            baseline=min([r for r in report['baselines'] if r['validation_year']==year],key=selection_key)
            report['fold_comparisons'].append({'year':year,'model':winner['id'],'strongest_baseline':baseline['id'],
                'ic_difference':model['metrics']['mean_ic']-baseline['metrics']['mean_ic']})
        report['exported_files']=export_tree(s3,plan,root,prefix)
        report['status']='frozen_before_reused_2017_retest'
    else:
        frozen=get_record(s3,plan,evidence+'/develop.json')
        if frozen['status']!='frozen_before_reused_2017_retest' or frozen['plan']!=plan:raise ValueError('Missing frozen development record')
        report['selected_by_2016']=frozen['selected_by_2016'];report['reused_period_exploratory']=True
        validation=read_data(2016,2016)
        models={};checks=[]
        for identity,record in frozen['model_checkpoints'].items():
            model=PipelineModel.load(record['uri']);models[identity]=model
            actual=score_model(model,validation,record['spec']['kind']).select('Name','anchor_date',F.col('score').alias('actual'))
            expected=spark.read.parquet(uri(plan,'outputs/model-review/'+args.run_id+'/develop/reference/'+identity))
            if actual.select('Name','anchor_date').exceptAll(expected.select('Name','anchor_date')).limit(1).count() or expected.select('Name','anchor_date').exceptAll(actual.select('Name','anchor_date')).limit(1).count():raise ValueError('Reload key mismatch')
            joined=actual.join(expected,['Name','anchor_date'])
            maximum=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('score')))).first()[0])
            if maximum>1e-10:raise ValueError('Reload forecast mismatch')
            checks.append({'id':identity,'max_absolute_difference':maximum})
        validation.unpersist();report['fresh_reload_checks']=checks
        # New 2017 results are exposed only after the saved 2016 selection and reload checks.
        data=read_data(2017,2017)
        majority=frozen['folds'][-1]['majority_probability']
        for name in plan['baselines']:
            report['baselines'].append(evaluate(score_baseline(data,name,majority),name,2017,'baseline'))
        for identity,model in models.items():
            kind=frozen['model_checkpoints'][identity]['spec']['kind']
            scored=score_model(model,data,kind).cache()
            report['experiments'].append(evaluate(scored,identity,2017,kind))
            scored.select('Name','anchor_date','end_date','target','label','score','prob_cont','decision').write.parquet(root+'/predictions/'+identity)
            scored.unpersist()
        report['exported_files']=export_tree(s3,plan,root,prefix);report['status']='completed_exploratory_retest'
    report['completed_utc']=now();report['elapsed_seconds']=time.monotonic()-start
    put_json(s3,plan,evidence+'/'+args.phase+'.json',report)
    print('COMPLETED '+args.phase+' '+str(report.get('selected_by_2016')),flush=True)
    spark.stop()


if __name__=='__main__':
    main()
