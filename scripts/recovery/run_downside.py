"""Corpus-only downside-event pilot: four fixed candidates, chronological selection."""
import json
import time
from pyspark.ml import Pipeline,PipelineModel
from pyspark.ml.classification import LogisticRegression,GBTClassifier,RandomForestClassifier
from pyspark.ml.feature import VectorAssembler,StandardScaler
from pyspark.sql import SparkSession,functions as F
from review_io import arguments,client,now,uri,verify_inputs,put_json,export_tree
from downside_features import REGISTERED_UTC,SMALL,EXPANDED,make_universe,training,realised
from downside_metrics import alerts,weekly,summary,rank_metrics
from metrics import block_interval

SPECS=[{'id':'D1_logistic8','family':'logistic','features':SMALL},
       {'id':'D2_boost8','family':'boost','features':SMALL},
       {'id':'D3_forest8','family':'forest','features':SMALL},
       {'id':'D4_boost14','family':'boost','features':EXPANDED}]
HEURISTICS=['history_frequency','historical_sigma','recent_loss']


def pipeline(spec,seed):
    common={'featuresCol':'features','labelCol':'downside_label'}
    if spec['family']=='logistic':
        learner=LogisticRegression(**common,regParam=.01,elasticNetParam=0.,maxIter=100,tol=1e-8,standardization=False)
    elif spec['family']=='forest':
        learner=RandomForestClassifier(**common,numTrees=60,maxDepth=3,minInstancesPerNode=50,
            featureSubsetStrategy='sqrt',subsamplingRate=.8,seed=seed,maxBins=32)
    else:
        learner=GBTClassifier(**common,maxDepth=2,maxIter=30,minInstancesPerNode=50,
            stepSize=.1,subsamplingRate=.8,seed=seed,maxBins=32)
    return Pipeline(stages=[VectorAssembler(inputCols=spec['features'],outputCol='assembled',handleInvalid='error'),
        StandardScaler(inputCol='assembled',outputCol='features',withMean=True,withStd=True),learner])


def score_model(model,frame):
    probability=F.udf(lambda value:float(value[1]),'double')
    return model.transform(frame).withColumn('risk_score',probability('probability')).withColumn('probability_event',F.col('risk_score'))


def score_baseline(frame,name,prior):
    if name in ['global_frequency','never_event']:
        value=prior if name=='global_frequency' else 0.
        return frame.withColumn('risk_score',F.lit(value)).withColumn('probability_event',F.lit(value))
    column={'history_frequency':'history_event_frequency_60','historical_sigma':'sigma_20','recent_loss':'raw_move_20'}[name]
    value=-F.col(column) if name=='recent_loss' else F.col(column)
    return frame.withColumn('risk_score',value).withColumn('probability_event',value if name=='history_frequency' else F.lit(None).cast('double'))


def choose(records,identities):
    options=[]
    for identity in identities:
        early=[r['metrics'] for r in records if r['id']==identity and r['year'] in [2014,2015]]
        if len(early)!=2:
            raise ValueError('Both development folds required')
        options.append((-sum(r['mean_weekly_ap'] for r in early)/2,
                        -sum(r['recall_at_alert_budget'] for r in early)/2,identity))
    return min(options)[2]


def main():
    args,plan=arguments(__doc__);s3=client(plan);verify_inputs(s3,plan);clock=time.monotonic()
    spark=(SparkSession.builder.appName('QuantKings-Downside-'+args.phase)
        .config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence='evidence/downside/'+args.run_id;prefix='outputs/downside/'+args.run_id+'/'+args.phase
    root='/user/hadoop/quant-kings/downside/'+args.run_id+'/'+args.phase
    report={'run_id':args.run_id,'source_commit':args.source_commit,'registered_utc':REGISTERED_UTC,'started_utc':now(),
        'phase':args.phase,'application_id':spark.sparkContext.applicationId,'results':[],'weekly':[],
        'fits':[],'models':{},'cohorts':[],'calibration':{},'test_2017_evaluated':False,
        'target':'At least one close <= .95 * entry-session open within 20 consecutive observed sessions, including entry session',
        'primary_metric':'Mean weekly non-interpolated average precision; no-event weeks excluded and counted',
        'selection_policy':'Mean 2014/2015 weekly AP, then pooled recall at 10% cutoff alert budget, then ID',
        'alert_policy':'Top ceil(10% * cutoff names) per week, score descending then ticker; select before outcome filtering'}
    audit=spark.read.parquet(uri(plan,plan['price_audit_prefix'])).where(F.year('anchor_date')<=2016)
    prices=spark.read.parquet(uri(plan,plan['cleaned_prices_prefix'])).where(F.year('date')<=2016)
    universe=make_universe(audit,prices).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
    count=universe.count()
    if universe.select('Name','anchor_date').distinct().count()!=count:
        raise ValueError('Duplicate cutoff keys')
    invalid=F.lit(False)
    for name in EXPANDED:
        invalid=invalid|F.col(name).isNull()|F.isnan(name)|(F.abs(name)==float('inf'))
    if universe.where(invalid|(F.col('history_date')>=F.col('anchor_date'))|(F.col('latest_maturity_date')>F.col('history_date'))).limit(1).count():
        raise ValueError('Invalid or future feature; no silent cohort reduction')
    if universe.where(F.col('label_complete')&((F.col('label_end_date')<=F.col('anchor_date'))|F.col('downside_label').isNull())).limit(1).count():
        raise ValueError('Invalid complete target')
    report['feature_audit']={'forecast_rows':count,'features_small':SMALL,'features_expanded':EXPANDED,
        'minimum_matured_event_count':universe.agg(F.min('history_event_count_60')).first()[0],
        'flat_past_rows_retained':universe.where('raw_move_5=0').count()}
    validations={y:universe.where(F.year('anchor_date')==y).cache() for y in [2014,2015,2016]}
    for year,frame in validations.items():
        known=realised(frame,year);events=known.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events')).first().asDict()
        n=frame.count();report['cohorts'].append({'year':year,'cutoff_forecasts':n,'unavailable_horizon_or_split_boundary':n-events['rows'],**events})

    def evaluate(scored,identity,year,constant=False):
        scored=alerts(scored,.1,not constant).cache();n=scored.count()
        if scored.where(F.col('risk_score').isNull()|F.isnan('risk_score')|(F.abs('risk_score')==float('inf'))).limit(1).count():
            raise ValueError('Invalid risk forecast')
        known=realised(scored,year).cache();rows=[r.asDict() for r in weekly(known).orderBy('anchor_date').collect()]
        pooled=rank_metrics(known).first().asDict()
        metrics=summary(rows);metrics.update({'pooled_ap':pooled['average_precision'],'pooled_auc':pooled['roc_auc']})
        cut_flags=scored.where('alert').count()
        report['results'].append({'id':identity,'year':year,'metrics':metrics,'cutoff_forecasts':n,
            'cutoff_alerts':cut_flags,'unavailable_outcomes':n-metrics['rows'],'unavailable_alert_outcomes':cut_flags-metrics['alerts']})
        report['weekly'] += [{'id':identity,'year':year,**r} for r in rows]
        if year==2016:
            scored.select('Name','anchor_date','risk_score','probability_event','alert').write.parquet(root+'/reference/'+identity)
            if not identity in ['historical_sigma','recent_loss']:
                calibration=(known.withColumn('_bin',F.least(F.lit(9),F.floor(F.col('probability_event')*10)))
                    .groupBy('_bin').agg(F.count('*').alias('rows'),F.avg('probability_event').alias('mean_probability'),
                    F.avg('downside_label').alias('event_rate')).orderBy('_bin'))
                report['calibration'][identity]=[r.asDict() for r in calibration.collect()]
            clean=known.where(~F.col('source_jump_window'))
            quality=[r.asDict() for r in weekly(clean).orderBy('anchor_date').collect()]
            report.setdefault('source_jump_sensitivity',[]).append({'id':identity,'metrics_excluding_future_jump_windows':summary(quality),
                'scope':'Outcome-quality sensitivity only; future jumps cannot be screened at forecast time'})
        known.unpersist();scored.unpersist()

    def fit(spec,year):
        if len(report['fits'])>=10:
            raise ValueError('10-fit cap exceeded')
        train=training(universe,year).repartition(4,'Name').sortWithinPartitions('Name','anchor_date').cache()
        counts=train.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events'),F.max('label_end_date').alias('latest_label')).first()
        if not 0<counts.events<counts.rows:
            raise ValueError('Both target classes required')
        started=now();tick=time.monotonic();model=pipeline(spec,plan['seed']).fit(train)
        evaluate(score_model(model,validations[year]),spec['id'],year)
        record={'id':spec['id'],'year':year,'family':spec['family'],'features':spec['features'],
            'train_rows':counts.rows,'train_events':counts.events,'latest_training_label':str(counts.latest_label),
            'started_utc':started,'completed_utc':now(),'elapsed_seconds':time.monotonic()-tick}
        if year==2016:
            model.write().save(root+'/models/'+spec['id'])
            report['models'][spec['id']]={'uri':uri(plan,prefix+'/models/'+spec['id']),'features':spec['features']}
        report['fits'].append(record);train.unpersist()
        put_json(s3,plan,evidence+'/progress.json',{'updated_utc':now(),'fit_count':len(report['fits']),
            'latest_result':report['results'][-1],'latest_fit':record})
        print('COMPLETED',year,spec['id'],flush=True)

    if args.phase=='develop':
        universe.write.parquet(root+'/prepared/downside')
        for year in [2014,2015,2016]:
            train=training(universe,year)
            stat=train.agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events')).first()
            prior=float(stat.events/stat.rows)
            report.setdefault('training_priors',[]).append({'year':year,'rows':stat.rows,'events':stat.events,'prior':prior})
            for name in ['global_frequency','never_event']+HEURISTICS:
                evaluate(score_baseline(validations[year],name,prior),name,year,name in ['global_frequency','never_event'])
        for spec in SPECS:
            for year in [2014,2015]:
                fit(spec,year)
        selected=choose(report['results'],[x['id'] for x in SPECS]);frozen_base=choose(report['results'],HEURISTICS)
        report['selected_using_early_folds']={'model':selected,'heuristic':frozen_base}
        for spec in SPECS:
            if spec['id'] in {selected,'D1_logistic8'}:
                fit(spec,2016)
        values={(x['year'],x['id']):x['metrics'] for x in report['results']}
        best2016=max(HEURISTICS,key=lambda x:values[2016,x]['mean_weekly_ap'])
        report['best_2016_heuristic_for_context']=best2016
        differences=[]
        left={str(x['anchor_date']):x for x in report['weekly'] if x['id']==selected and x['year']==2016}
        for baseline in sorted({frozen_base,best2016,'global_frequency'}):
            right={str(x['anchor_date']):x for x in report['weekly'] if x['id']==baseline and x['year']==2016}
            if set(left)!=set(right):
                raise ValueError('Comparison weeks differ')
            intervals={k:block_interval([left[d][k]-right[d][k] for d in sorted(left) if left[d].get(k) is not None and right[d].get(k) is not None],block=8)
                for k in ['average_precision','recall','precision','balanced_accuracy','brier']}
            differences.append({'baseline':baseline,'intervals':intervals})
        report['paired_2016_differences']=differences
        strongest_ci=next(x['intervals']['average_precision'] for x in differences if x['baseline']==best2016)
        result=values[2016,selected];base=values[2016,best2016];global_score=values[2016,'global_frequency']
        report['pilot_assessment']={'beats_best_2016_heuristic_ap':result['mean_weekly_ap']>base['mean_weekly_ap'],
            'matches_or_beats_heuristic_recall':result['recall_at_alert_budget']>=base['recall_at_alert_budget'],
            'brier_no_worse_than_global':result['brier']<=global_score['brier'],
            'positive_ap_interval':strongest_ci['lower'] is not None and strongest_ci['lower']>0,
            'scope':'Conditional new-target development; no independent holdout or verified portfolio benefit'}
        report['pilot_assessment']['credible_advantage']=all(report['pilot_assessment'][k] for k in [
            'beats_best_2016_heuristic_ap','matches_or_beats_heuristic_recall','brier_no_worse_than_global','positive_ap_interval'])
        selected_frame=alerts(score_model(PipelineModel.load(root+'/models/'+selected),validations[2016]))
        from pyspark.sql import Window
        week=Window.partitionBy('anchor_date');total=F.sum(F.when(F.col('alert'),F.col('risk_score')).otherwise(0.)).over(week)
        flags=F.sum(F.col('alert').cast('long')).over(week)
        weights=selected_frame.withColumn('research_attention_weight',F.when(F.col('alert'),F.when(total>0,F.col('risk_score')/total).otherwise(1./flags)).otherwise(0.))
        weights.select('Name','anchor_date','history_date','probability_event','alert','research_attention_weight').write.parquet(root+'/risk_watchlist')
        sums=weights.groupBy('anchor_date').agg(F.sum('research_attention_weight').alias('total_weight'))
        weight_error=float(sums.agg(F.max(F.abs(F.col('total_weight')-1))).first()[0])
        if weight_error>1e-10 or weights.where('research_attention_weight<0').limit(1).count():
            raise ValueError('Invalid research-attention normalization')
        report['watchlist_audit']={'cutoff_weeks':sums.count(),'max_weight_sum_error':weight_error,
            'scope':'Historical analyst-attention allocation, not portfolio investment weights'}
        report['exported_files']=export_tree(s3,plan,root,prefix);report['status']='completed_downside_development_no_2017'
    else:
        with s3.get_object(Bucket=plan['bucket'],Key=evidence+'/develop.json')['Body'] as body:
            frozen=json.loads(body.read())
        report['reload_checks']=[]
        for identity,record in frozen['models'].items():
            actual=alerts(score_model(PipelineModel.load(record['uri']),validations[2016])).select('Name','anchor_date',F.col('risk_score').alias('actual'),F.col('alert').alias('actual_alert'))
            expected=spark.read.parquet(uri(plan,'outputs/downside/'+args.run_id+'/develop/reference/'+identity))
            keys=['Name','anchor_date']
            if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():
                raise ValueError('Reload cohort differs')
            joined=actual.join(expected,keys)
            error=float(joined.agg(F.max(F.abs(F.col('actual')-F.col('risk_score')))).first()[0]);changed=joined.where('actual_alert!=alert').count()
            if error>1e-10 or changed:
                raise ValueError('Reload probabilities or alerts changed')
            report['reload_checks'].append({'id':identity,'max_absolute_error':error,'different_alerts':changed})
        report['status']='completed_fresh_downside_reload_no_2017'
    report['completed_utc']=now();report['elapsed_seconds']=time.monotonic()-clock
    verify_inputs(s3,plan);put_json(s3,plan,evidence+'/'+args.phase+'.json',report);spark.stop()


if __name__=='__main__':
    main()
