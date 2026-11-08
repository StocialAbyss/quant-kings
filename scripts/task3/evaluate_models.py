"""Evaluate frozen choices once; do not fit or select from test results."""
from functools import reduce
import time
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from common import (arguments, baseline, circular_block_interval, evidence_key, export_tree,
                    get_json, hdfs_root, load_split, output_key, put_json, research_weights,
                    s3_client, s3_uri, start_spark, summarize_weeks, utc_now, weekly_metrics, verify_input_inventory)


def main():
    args, plan = arguments(__doc__)
    start = time.monotonic()
    client = s3_client(plan)
    verify_input_inventory(client, plan)
    frozen = get_json(client, plan, evidence_key(args.run_id) + '/selection.json')
    if frozen['status'] != 'frozen_before_test' or frozen['test_read']:
        raise ValueError('Missing compatible pre-test selection record')
    if frozen['plan'] != plan or frozen['source_commit'] != args.source_commit:
        raise ValueError('Plan/source changed after selection')
    spark = start_spark('QuantKings-Task3-Frozen-Test', plan)
    spark.sparkContext.setLogLevel('WARN')
    root, prefix = hdfs_root(args.run_id) + '/evaluation', output_key(args.run_id) + '/evaluation'
    review = get_json(client, plan, 'evidence/task2/full-20261031-v1/roundtrip-check.json')['overnight_review_flags']
    flag_dates = sorted({r['date'] for r in review})
    all_weekly, metrics, sensitivities, weight_checks = [], [], [], []
    report = {'started_utc': utc_now(), 'selection_completed_utc': frozen['completed_utc'],
              'source_commit': args.source_commit, 'application_id': spark.sparkContext.applicationId,
              'spark_version': spark.version, 'model_fitting_performed': False,
              'selected_before_test': frozen['selected'], 'metrics': metrics,
              'sensitivity': sensitivities, 'weight_checks': weight_checks}
    for arm, arm_plan in plan['arms'].items():
        test = load_split(spark, plan, arm_plan['table'], 'test', arm_plan['features'])
        # Remove whole outcome weeks in this prespecified diagnostic; never use the mask as a predictor.
        flagged = reduce(lambda a, b: a | b,
                         [(F.col('anchor_date') < F.lit(d).cast('date')) &
                          (F.col('end_date') >= F.lit(d).cast('date')) for d in flag_dates], F.lit(False))
        score_definitions = [(name, None) for name in plan['baseline_definitions']]
        score_definitions += [(r['model_id'], r) for r in frozen['family_winners'][arm].values()]
        for model_id, record in score_definitions:
            if record is None:
                predicted = baseline(test, model_id)
            else:
                predicted = PipelineModel.load(record['model_uri']).transform(test)
            predicted = predicted.select('Name', 'anchor_date', 'end_date', 'history_date', 'target',
                                         'prediction', 'source_log_ratio', 'extreme_history_flag').cache()
            if predicted.where(F.col('prediction').isNull() | F.isnan('prediction') |
                               (F.abs('prediction') == float('inf'))).limit(1).count():
                raise ValueError('Missing/nonfinite predictions')
            week = weekly_metrics(predicted).withColumn('arm', F.lit(arm)).withColumn('model_id', F.lit(model_id))
            rows = week.collect()
            all_weekly += [r.asDict() for r in rows]
            metrics.append({'arm': arm, 'model_id': model_id, 'split': 'test', **summarize_weeks(rows)})
            sensitivity = summarize_weeks(weekly_metrics(predicted.where(~flagged)).collect())
            sensitivities.append({'arm': arm, 'model_id': model_id, 'diagnostic': 'exclude_flagged_outcome_weeks', **sensitivity})
            if record is not None:
                predicted.write.parquet(root + '/predictions/' + model_id)
                if model_id == frozen['selected'][arm]:
                    weights = research_weights(predicted, plan['weights']['fraction'])
                    checks = weights.groupBy('anchor_date').agg(F.sum('research_weight').alias('total'),
                              F.sum((F.col('research_weight') > 0).cast('int')).alias('positive'),
                              F.first('selected_count').alias('expected'))
                    bad = checks.where((F.abs(F.col('total') - 1.0) > 1e-10) | (F.col('positive') != F.col('expected'))).count()
                    if bad:
                        raise ValueError('Research-weight normalization failed')
                    weights.select('Name', 'anchor_date', 'prediction', 'prediction_rank', 'selected_count',
                                   'research_weight').write.parquet(root + '/weights/' + arm)
                    weight_checks.append({'arm': arm, 'model_id': model_id, 'weeks': checks.count(), 'failed_weeks': bad})
            predicted.unpersist()
        test.unpersist()
    paired = []
    for family in ['linear', 'forest']:
        left = frozen['family_winners']['b_context'][family]['model_id']
        right = frozen['family_winners']['b_price'][family]['model_id']
        lookup = {(r['arm'], r['model_id'], str(r['anchor_date'])): r['spearman'] for r in all_weekly}
        dates = sorted(str(r['anchor_date']) for r in all_weekly if r['arm'] == 'b_context' and r['model_id'] == left)
        differences = [lookup['b_context', left, d] - lookup['b_price', right, d] for d in dates
                       if lookup['b_context', left, d] is not None and lookup['b_price', right, d] is not None]
        interval = circular_block_interval(differences, block=plan['uncertainty']['block_weeks'],
                          replicates=plan['uncertainty']['replicates'], seed=plan['seed'])
        paired.append({'family': family, 'augmented_model': left, 'price_model': right,
                       'difference': 'context minus matched price-only weekly Spearman', **interval})
    report['paired_event_comparisons'] = paired
    report['weekly_metrics'] = all_weekly
    report['exported_files'] = export_tree(client, plan, root, prefix)
    report['completed_utc'] = utc_now()
    report['elapsed_seconds'] = time.monotonic() - start
    report['status'] = 'completed'
    put_json(client, plan, evidence_key(args.run_id) + '/evaluation.json', report)
    print('TEST METRICS ' + str(metrics), flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
