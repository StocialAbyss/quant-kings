"""Fresh Spark application: reload complete S3 pipelines without refitting."""
import time
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from common import (arguments, evidence_key, get_json, load_split, output_key, put_json,
                    s3_client, s3_uri, start_spark, utc_now, verify_input_inventory)


def compare_predictions(expected, actual, absolute, relative):
    expected_keys = expected.select('Name', 'anchor_date')
    actual_keys = actual.select('Name', 'anchor_date')
    if expected_keys.exceptAll(actual_keys).limit(1).count() or actual_keys.exceptAll(expected_keys).limit(1).count():
        raise ValueError('Saved prediction key multiset differs')
    joined = expected.select('Name', 'anchor_date', F.col('prediction').alias('expected')).join(
             actual.select('Name', 'anchor_date', F.col('prediction').alias('actual')), ['Name', 'anchor_date'])
    joined = joined.withColumn('difference', F.abs(F.col('actual') - F.col('expected')))
    invalid = F.col('actual').isNull() | F.isnan('actual') | (F.abs('actual') == float('inf'))
    bad = invalid | (F.col('difference') > absolute + relative * F.abs('expected'))
    return joined.agg(F.count('*').alias('rows'), F.max('difference').alias('max_absolute_difference'),
                      F.sum(bad.cast('int')).alias('outside_tolerance')).first().asDict()


def main():
    args, plan = arguments(__doc__)
    start = time.monotonic()
    client = s3_client(plan)
    verify_input_inventory(client, plan)
    frozen = get_json(client, plan, evidence_key(args.run_id) + '/selection.json')
    evaluation = get_json(client, plan, evidence_key(args.run_id) + '/evaluation.json')
    spark = start_spark('QuantKings-Task3-Fresh-Model-Reload', plan)
    spark.sparkContext.setLogLevel('WARN')
    checks = []
    for arm, definition in plan['arms'].items():
        test = load_split(spark, plan, definition['table'], 'test', definition['features'])
        for family, record in frozen['family_winners'][arm].items():
            # Missing/incompatible checkpoint errors intentionally fail the EMR step.
            model = PipelineModel.load(record['model_uri'])
            expected = spark.read.parquet(s3_uri(plan, output_key(args.run_id) + '/evaluation/predictions/' + record['model_id']))
            check = compare_predictions(expected, model.transform(test), **plan['reload_tolerance'])
            checks.append({'arm': arm, 'family': family, 'model_id': record['model_id'], **check})
        test.unpersist()
    passed = all(c['outside_tolerance'] == 0 for c in checks)
    report = {'started_utc': utc_now(), 'application_id': spark.sparkContext.applicationId,
              'training_application_id': frozen['application_id'],
              'evaluation_application_id': evaluation['application_id'],
              'different_application_from_training': spark.sparkContext.applicationId != frozen['application_id'],
              'source_commit': args.source_commit, 'model_fitting_performed': False,
              'tolerance': plan['reload_tolerance'], 'checks': checks, 'passed': passed,
              'completed_utc': utc_now(), 'elapsed_seconds': time.monotonic() - start}
    put_json(client, plan, evidence_key(args.run_id) + '/reload-verification.json', report)
    if not passed or not report['different_application_from_training']:
        raise ValueError('Saved model reproduction failed')
    print('RELOAD ' + str(checks), flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
