"""F001: matched 20 versus 21 feature development experiment; no 2017 evaluation."""
import time
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression, GBTClassifier
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.sql import SparkSession, functions as F
from review_io import arguments, client, now, uri, verify_inputs, put_json, export_tree
from run_improvement import feature_names
from improve_features import feature_universe, observed, score_direct
from features import fold_data
from metrics import weekly, summary, block_interval
from review_models import score_baseline
from single_feature import FEATURE, consistency


def estimator(names, family, seed):
    common = {'featuresCol': 'features', 'labelCol': 'up_label'}
    if family == 'logistic':
        learner = LogisticRegression(**common, regParam=.01, elasticNetParam=0., maxIter=100, tol=1e-8, standardization=False)
    else:
        learner = GBTClassifier(**common, maxDepth=2, maxIter=30, minInstancesPerNode=50,
                                stepSize=.1, subsamplingRate=.8, seed=seed, maxBins=32)
    return Pipeline(stages=[VectorAssembler(inputCols=names, outputCol='assembled', handleInvalid='error'),
        StandardScaler(inputCol='assembled', outputCol='features', withMean=True, withStd=True), learner])


def main():
    args, plan = arguments(__doc__)
    s3 = client(plan)
    verify_inputs(s3, plan)
    clock = time.monotonic()
    spark = (SparkSession.builder.appName('QuantKings-F001-' + args.phase)
             .config('spark.sql.shuffle.partitions', '8').config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    evidence = 'evidence/feature-ablation/' + args.run_id
    prefix = 'outputs/feature-ablation/' + args.run_id + '/' + args.phase
    root = '/user/hadoop/quant-kings/feature-ablation/' + args.run_id + '/' + args.phase
    report = {'experiment': 'F001', 'run_id': args.run_id, 'source_commit': args.source_commit,
              'started_utc': now(), 'feature': FEATURE, 'phase': args.phase, 'plan': plan,
              'application_id': spark.sparkContext.applicationId, 'results': [], 'weekly': [],
              'fits': [], 'checkpoints': {}, 'test_2017_evaluated': False}
    audit = spark.read.parquet(uri(plan, plan['price_audit_prefix'])).where(F.year('anchor_date') <= 2016)
    prices = spark.read.parquet(uri(plan, plan['cleaned_prices_prefix'])).where(F.year('date') <= 2016)
    universe = feature_universe(audit, prices, plan['price_features']).join(consistency(prices), ['Name', 'history_date'], 'left')
    universe = universe.repartition(4, 'Name').sortWithinPartitions('Name', 'anchor_date').cache()
    n = universe.count()
    if universe.select('Name', 'anchor_date').distinct().count() != n:
        raise ValueError('Duplicate keys')
    names = feature_names(plan, True)
    invalid = F.lit(False)
    for name in names + [FEATURE]:
        invalid = invalid | F.col(name).isNull() | F.isnan(name) | (F.abs(name) == float('inf'))
    if universe.where(invalid | (F.col('history_date') >= F.col('anchor_date'))).limit(1).count():
        raise ValueError('Invalid or future feature; do not silently reduce cohorts')
    if universe.where((F.col(FEATURE) < 0) | (F.col(FEATURE) > 1)).limit(1).count():
        raise ValueError('Fraction out of bounds')
    report['feature_audit'] = {'forecast_rows': n, 'base_features': names, 'added_features': [FEATURE],
        'summary': universe.agg(F.min(FEATURE).alias('min'), F.max(FEATURE).alias('max'), F.avg(FEATURE).alias('mean')).first().asDict()}

    def evaluate(scored, identity, year):
        realised = observed(scored, year)
        rows = [r.asDict() for r in weekly(realised, plan['shortlist_fraction'], plan['source_action_dates']).orderBy('anchor_date').collect()]
        report['results'].append({'id': identity, 'year': year, 'metrics': summary(rows)})
        report['weekly'] += [{'id': identity, 'year': year, **r} for r in rows]
        return realised

    if args.phase == 'develop':
        for fold in plan['folds']:
            year = fold['validation_year']
            train, _ = fold_data(observed(universe), fold['train_end'], year)
            train = train.repartition(4, 'Name').sortWithinPartitions('Name', 'anchor_date').cache()
            validation = universe.where(F.year('anchor_date') == year).cache()
            ntrain, nval = train.count(), observed(validation, year).count()
            if ntrain != plan['expected_train_rows'][str(year)] or nval != plan['expected_validation_rows'][str(year)]:
                raise ValueError('Changed comparison cohort')
            report.setdefault('folds', []).append({**fold, 'train_rows': ntrain, 'validation_rows': nval})
            for baseline in ['momentum55', 'reversal5', 'reversal20']:
                evaluate(score_baseline(validation, baseline, .5), baseline, year)
            for family in ['logistic', 'boost']:
                for addition in [False, True]:
                    identity = family + ('_plus_F001' if addition else '_base20')
                    used = names + ([FEATURE] if addition else [])
                    fit_start = now()
                    fit_clock = time.monotonic()
                    model = estimator(used, family, plan['seed']).fit(train)
                    scored = score_direct(model, validation).cache()
                    realised = evaluate(scored, identity, year)
                    report['fits'].append({'id': identity, 'year': year, 'started_utc': fit_start,
                        'completed_utc': now(), 'elapsed_seconds': time.monotonic()-fit_clock,
                        'features': used, 'train_rows': ntrain, 'validation_rows': nval})
                    if year == 2016:
                        model.write().save(root + '/models/' + identity)
                        realised.select('Name', 'anchor_date', 'score').write.parquet(root + '/reference/' + identity)
                        report['checkpoints'][identity] = {'uri': uri(plan, prefix + '/models/' + identity), 'features': used}
                    scored.unpersist()
                    put_json(s3, plan, evidence + '/progress.json', {'year': year, 'id': identity, 'fits_completed': len(report['fits']), 'updated_utc': now()})
                    print('COMPLETED', year, identity, flush=True)
            train.unpersist()
            validation.unpersist()
        report['paired_differences'] = []
        for year in [2014, 2015, 2016]:
            for family in ['logistic', 'boost']:
                base = {str(r['anchor_date']): r for r in report['weekly'] if r['id'] == family+'_base20' and r['year'] == year}
                added = {str(r['anchor_date']): r for r in report['weekly'] if r['id'] == family+'_plus_F001' and r['year'] == year}
                if set(base) != set(added):
                    raise ValueError('Paired weeks mismatch')
                intervals = {}
                for metric in ['ic', 'accuracy', 'balanced_accuracy', 'top_precision', 'brier']:
                    intervals[metric] = block_interval([added[d][metric]-base[d][metric] for d in sorted(base)
                        if added[d].get(metric) is not None and base[d].get(metric) is not None])
                report['paired_differences'].append({'family': family, 'year': year, 'intervals': intervals})
        report['exported_files'] = export_tree(s3, plan, root, prefix)
        report['status'] = 'completed_development_no_2017'
    else:
        with s3.get_object(Bucket=plan['bucket'], Key=evidence+'/develop.json')['Body'] as body:
            import json
            frozen = json.loads(body.read())
        validation = universe.where(F.year('anchor_date') == 2016)
        report['reload_checks'] = []
        for identity, record in frozen['checkpoints'].items():
            model = PipelineModel.load(record['uri'])
            actual = observed(score_direct(model, validation), 2016).select('Name', 'anchor_date', F.col('score').alias('actual'))
            expected = spark.read.parquet(uri(plan, 'outputs/feature-ablation/'+args.run_id+'/develop/reference/'+identity))
            keys = ['Name', 'anchor_date']
            if actual.select(*keys).exceptAll(expected.select(*keys)).limit(1).count() or expected.select(*keys).exceptAll(actual.select(*keys)).limit(1).count():
                raise ValueError('Reload keys differ')
            diff = float(actual.join(expected, keys).agg(F.max(F.abs(F.col('actual')-F.col('score')))).first()[0])
            if diff > 1e-10:
                raise ValueError('Reload predictions differ')
            report['reload_checks'].append({'id': identity, 'max_absolute_difference': diff})
        report['status'] = 'completed_fresh_reload_no_2017'
    report['completed_utc'] = now()
    report['elapsed_seconds'] = time.monotonic()-clock
    verify_inputs(s3, plan)
    put_json(s3, plan, evidence+'/'+args.phase+'.json', report)
    spark.stop()


if __name__ == '__main__':
    main()
