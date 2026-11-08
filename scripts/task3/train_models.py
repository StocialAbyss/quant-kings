"""Fit on 2013-2015, select on 2016, save before any test read."""
import time
from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F
from common import (arguments, baseline, evidence_key, export_tree, hdfs_root, load_split,
                    model_details, output_key, put_json, s3_client, s3_uri, selection_key,
                    start_spark, summarize_weeks, utc_now, weekly_metrics, verify_input_inventory)


def estimator(plan, features, spec):
    assemble = VectorAssembler(inputCols=features, outputCol='assembled', handleInvalid='error')
    scale = StandardScaler(inputCol='assembled', outputCol='features', withMean=True, withStd=True)
    if spec['family'] == 'linear':
        final = LinearRegression(featuresCol='features', labelCol='target', regParam=spec['regParam'],
                                 **plan['linear'])
    else:
        final = RandomForestRegressor(featuresCol='features', labelCol='target',
                    seed=plan['seed'], maxDepth=spec['maxDepth'], numTrees=spec['numTrees'], **plan['forest'])
    return Pipeline(stages=[assemble, scale, final])


def main():
    args, plan = arguments(__doc__)
    start = time.monotonic()
    client = s3_client(plan)
    verify_input_inventory(client, plan)
    spark = start_spark('QuantKings-Task3-Train-Validation', plan)
    spark.sparkContext.setLogLevel('WARN')
    root = hdfs_root(args.run_id) + '/training'
    prefix = output_key(args.run_id) + '/training'
    report = {'started_utc': utc_now(), 'run_id': args.run_id, 'source_commit': args.source_commit,
              'application_id': spark.sparkContext.applicationId, 'spark_version': spark.version,
              'plan': plan, 'test_read': False, 'experiments': [], 'baselines': [], 'selected': {},
              'family_winners': {}, 'status': 'training'}
    put_json(client, plan, evidence_key(args.run_id) + '/plan.json', plan)
    for arm, arm_plan in plan['arms'].items():
        features = arm_plan['features']
        train = load_split(spark, plan, arm_plan['table'], 'train', features)
        validation = load_split(spark, plan, arm_plan['table'], 'validation', features)
        winners = {}
        for name in plan['baseline_definitions']:
            scored = baseline(validation, name)
            metrics = summarize_weeks(weekly_metrics(scored).collect())
            report['baselines'].append({'arm': arm, 'baseline': name, 'split': 'validation', 'metrics': metrics})
        for spec in plan['candidates']:
            candidate_start = time.monotonic()
            model = estimator(plan, features, spec).fit(train)
            prediction = model.transform(validation)
            weeks = weekly_metrics(prediction).cache()
            metric_rows = weeks.collect()
            record = {'arm': arm, 'candidate_id': spec['id'], 'family': spec['family'],
                      'parameters': spec, 'validation': summarize_weeks(metric_rows),
                      'fit_and_validation_seconds': time.monotonic() - candidate_start}
            report['experiments'].append(record)
            previous = winners.get(spec['family'])
            if previous is None or selection_key(record) < selection_key(previous['record']):
                winners[spec['family']] = {'model': model, 'record': record}
            weeks.unpersist()
            report['current_arm'] = arm
            report['current_candidate'] = spec['id']
            put_json(client, plan, evidence_key(args.run_id) + '/training-progress.json', report)
            print('CANDIDATE ' + str(record), flush=True)
        report['family_winners'][arm] = {}
        for family, best in winners.items():
            model, record = best['model'], best['record']
            model_id = arm + '__' + record['candidate_id']
            relative = 'models/' + model_id
            model.write().save(root + '/' + relative)
            record['model_id'] = model_id
            record['model_uri'] = s3_uri(plan, prefix + '/' + relative)
            record['model_details'] = model_details(model, features)
            report['family_winners'][arm][family] = record
            (model.transform(validation).select('Name', 'anchor_date', 'prediction')
             .write.parquet(root + '/validation_predictions/' + model_id))
        overall = min((x['record'] for x in winners.values()), key=selection_key)
        report['selected'][arm] = overall['model_id']
        train.unpersist()
        validation.unpersist()
    report['exported_files'] = export_tree(client, plan, root, prefix)
    report['completed_utc'] = utc_now()
    report['elapsed_seconds'] = time.monotonic() - start
    report['status'] = 'frozen_before_test'
    # Persist the entire selection and complete checkpoints before the separate test app can start.
    put_json(client, plan, evidence_key(args.run_id) + '/selection.json', report)
    print('SELECTION ' + str(report['selected']), flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
