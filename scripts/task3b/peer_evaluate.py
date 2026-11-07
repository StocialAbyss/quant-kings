"""Task 3B evaluation in a fresh Spark application: reload check, single 2017 scoring,
watchlist weights, permutation tests and paired block-bootstrap intervals.

Refuses to run unless selection.json is frozen, and refuses to run twice for one run ID.
Nothing here changes the selection: every 2017 number is reported for the frozen choice.

spark-submit --py-files scripts/task3b/peer_common.py scripts/task3b/peer_evaluate.py \
  --output-root /user/hadoop/quant-kings/task3b/RUN_ID --plan config/task3b-peer-plan.json \
  --evidence-dir evidence/task3b/RUN_ID
"""
import argparse
import json
from pathlib import Path
import time
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, Window, functions as F
from peer_common import (add_model_score, add_rule_scores, candidate_ids, evaluate_scored, load_plan, load_split,
                         paired_interval, permutation_report, utc_now, write_json)

KEYS = ['Name', 'anchor_date']


def reload_check(spark, plan, root, selection, tolerance):
    """Reload every saved PipelineModel and reproduce its saved 2016 scores without fitting."""
    validation = load_split(spark, root, 'validation', True)
    saved = spark.read.parquet(root + '/scores/validation')
    result = {}
    for spec in plan['learned']:
        sid = 's_' + spec['id']
        model = PipelineModel.load(selection['learned'][spec['id']]['model_path'])
        fresh = add_model_score(model, validation, spec).select(*KEYS, F.col(sid).alias('fresh'))
        joined = saved.select(*KEYS, F.col(sid).alias('saved')).join(fresh, KEYS, 'full_outer')
        row = joined.agg(F.count('*').alias('rows'),
                         F.sum(F.when(F.col('saved').isNull() | F.col('fresh').isNull(), 1).otherwise(0)).alias('missing'),
                         F.max(F.abs(F.col('saved') - F.col('fresh'))).alias('max_abs_difference')).first().asDict()
        row['outside_tolerance'] = joined.where(F.abs(F.col('saved') - F.col('fresh')) > tolerance).count()
        row['passed'] = row['missing'] == 0 and row['outside_tolerance'] == 0
        row['tolerance'] = tolerance
        result[spec['id']] = row
    return result


def score_all(frame, plan, root):
    frame = add_rule_scores(frame, plan)
    for spec in plan['learned']:
        frame = add_model_score(PipelineModel.load(root + '/models/' + spec['id']), frame, spec)
    return frame


def watchlist(scored, selected, fraction):
    """Top-decile equal research weights chosen over all forecast-eligible rows, before
    checking whether the outcome turned out to be observable."""
    w = Window.partitionBy('anchor_date')
    order = w.orderBy(F.desc('s_' + selected), F.asc('Name'))
    return (scored.withColumn('watchlist_rank', F.row_number().over(order))
            .withColumn('selected_count', F.greatest(F.lit(1), F.ceil(F.count('*').over(w) * F.lit(fraction))))
            .withColumn('research_weight', F.when(F.col('watchlist_rank') <= F.col('selected_count'),
                                                  1.0 / F.col('selected_count')).otherwise(0.0)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output-root', required=True)
    parser.add_argument('--plan', required=True)
    parser.add_argument('--evidence-dir', required=True)
    parser.add_argument('--acknowledge-interrupted-test', action='store_true',
                        help='Rerun after a crash that happened after test-started.json; recorded in the report')
    args = parser.parse_args()
    plan = load_plan(args.plan)
    evidence = Path(args.evidence_dir)
    selection = json.loads((evidence / 'selection.json').read_text())
    if selection.get('status') != 'frozen_before_test' or selection.get('test_read'):
        raise SystemExit('Selection is not frozen before test; refusing to evaluate')
    if selection['plan'] != plan:
        raise SystemExit('Plan differs from the frozen selection plan')
    if (evidence / 'evaluation.json').exists():
        raise SystemExit('2017 has already been evaluated for this run; the test is scored once')
    interrupted = (evidence / 'test-started.json').exists()
    if interrupted and not args.acknowledge_interrupted_test:
        raise SystemExit('A previous evaluation read 2017 and stopped; rerun with --acknowledge-interrupted-test '
                         'only if nothing was changed since, and report it')
    start = time.monotonic()
    spark = (SparkSession.builder.appName('QuantKings-Task3B-Reload-Test')
             .config('spark.sql.shuffle.partitions', str(plan['spark']['shuffle_partitions']))
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    ids, selected, reference = candidate_ids(plan), selection['selected'], plan['reference_rule']
    report = {'started_utc': utc_now(), 'application_id': spark.sparkContext.applicationId,
              'training_application_id': selection['application_id'], 'run_id': selection['run_id'],
              'selected': selected, 'best_learned': selection['best_learned'], 'reference_rule': reference,
              'fit_called': False, 'stages_seconds': {}, 'rerun_after_interrupted_test': interrupted}

    t = time.monotonic()
    report['reload'] = reload_check(spark, plan, args.output_root, selection, plan['reload_tolerance'])
    if not all(r['passed'] for r in report['reload'].values()):
        write_json(evidence / 'evaluation-failed.json', report)
        raise SystemExit('Saved models did not reproduce their 2016 scores; see evaluation-failed.json')
    report['stages_seconds']['reload_check'] = time.monotonic() - t

    # Mark the test as read before touching it, so an interrupted run cannot be silently repeated.
    if not interrupted:
        write_json(evidence / 'test-started.json', {'started_utc': utc_now(), 'selected': selected})
    t = time.monotonic()
    test_forecasts = score_all(load_split(spark, args.output_root, 'test', False), plan, args.output_root).cache()
    weights = watchlist(test_forecasts, selected, plan['watchlist_fraction'])
    (weights.select(*KEYS, 'labelled', 'peer_target', 'label', *['s_' + i for i in ids], 'watchlist_rank', 'research_weight')
     .write.mode('overwrite' if interrupted else 'errorifexists').parquet(args.output_root + '/scores/test'))
    w = weights.where('research_weight > 0').agg(
        F.count('*').alias('alerts'), F.sum(F.when(~F.col('labelled'), 1).otherwise(0)).alias('unlabelled_alerts'),
        F.countDistinct('anchor_date').alias('weeks')).first().asDict()
    report['watchlist'] = w
    report['test_forecast_rows'] = test_forecasts.count()
    test = test_forecasts.where('labelled')
    report['stages_seconds']['test_scoring'] = time.monotonic() - t

    t = time.monotonic()
    validation = score_all(load_split(spark, args.output_root, 'validation', True), plan, args.output_root)
    perm = plan['permutation']
    boot = plan['bootstrap']
    for name, frame in (('validation_2016', validation), ('test_2017', test)):
        result = evaluate_scored(spark, frame, ids, plan, permutations=True)
        report[name] = {'summary': result['summary'], 'weekly': result['weekly'],
                        'permutation': permutation_report(result['summary'], result['null'], ids, selected),
                        'permutation_settings': perm,
                        'paired_intervals': {
                            m: paired_interval(result['weekly'], m, selected, reference, boot['block_weeks'],
                                               boot['replicates'], boot['seed']) for m in ('ic', 'spread')}}
        if selected != selection['best_learned']:
            report[name]['paired_intervals_best_learned'] = {
                m: paired_interval(result['weekly'], m, selection['best_learned'], reference, boot['block_weeks'],
                                   boot['replicates'], boot['seed']) for m in ('ic', 'spread')}
    report['stages_seconds']['metrics_and_permutations'] = time.monotonic() - t
    report['completed_utc'] = utc_now()
    report['elapsed_seconds'] = time.monotonic() - start
    report['scope'] = ('Selection frozen on 2016 before this application. 2017 was previously used for the '
                       'continuation study, so it is a near-independent rather than untouched test. Permutation '
                       'p-values test within-week ranking association for the declared candidates only; they do '
                       'not cover earlier project-wide searches. Spreads are source-price diagnostics, not returns.')
    write_json(evidence / 'evaluation.json', report)
    s = report['test_2017']['permutation']['candidates'][selected]['ic']
    print('TEST_2017 selected=%s IC=%s p=%s' % (selected, s['observed'], s['p_value']), flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
