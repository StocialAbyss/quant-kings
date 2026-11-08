"""Task 4 distributed business analytics using fixed Task 3 predictions."""
import hashlib
import json
from pathlib import Path
import re
import time
from pyspark.sql import SparkSession, functions as F
from analytics_io import arguments, client, export_tree, get_json, now, put_json, uri, verify_inputs
from analytics import (attach_predictions, bin_column, context_by_week, fit_thresholds,
                       linear_components, summarize_weeks, weekly_metrics)


def main():
    args, plan = arguments(__doc__)
    start, started = time.monotonic(), now()
    s3 = client(plan)
    verify_inputs(s3, plan)
    sources = [get_json(s3, plan, x) for x in plan['metadata_sources']]
    selection, original_evaluation = sources
    spark = (SparkSession.builder.appName('QuantKings-Task4-Frozen-Model-Analytics')
             .config('spark.sql.shuffle.partitions', str(plan['spark']['shuffle_partitions']))
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    root = '/user/hadoop/quant-kings/task4/' + args.run_id
    prefix, evidence = 'outputs/task4/' + args.run_id, 'evidence/task4/' + args.run_id
    report = {'started_utc': started, 'run_id': args.run_id, 'source_commit': args.source_commit,
              'application_id': spark.sparkContext.applicationId, 'spark_version': spark.version,
              'plan': plan, 'tables': {}, 'job_groups': {}, 'checks': {}, 'status': 'running',
              'model_fitting_performed': False, 'training_labels_used_for_thresholds': False}

    def table(name, frame, sql=None):
        group = args.run_id + ':' + name
        spark.sparkContext.setJobGroup(group, name)
        frame = frame.cache()
        count = frame.count()
        if count > 10000:
            raise ValueError('Refusing driver collection of a financial table: ' + name)
        records = [r.asDict() for r in frame.orderBy(*frame.columns).collect()]
        frame.write.parquet(root + '/' + name)
        report['tables'][name] = records
        report['job_groups'][name] = {'group_id': group, 'job_ids': list(spark.sparkContext.statusTracker().getJobIdsForGroup(group)),
                                      'rows': count, 'hdfs_path': root + '/' + name}
        if sql is not None:
            report['job_groups'][name]['sql'] = sql
            report['job_groups'][name]['sql_sha256'] = hashlib.sha256(sql.encode()).hexdigest()
        frame.unpersist()
        put_json(s3, plan, evidence + '/progress.json', {'completed_table': name, 'completed_tables': list(report['tables']),
                                                      'application_id': report['application_id'], 'updated_utc': now()})
        spark.sparkContext.setLocalProperty('spark.jobGroup.id', None)

    def load(table_name, split):
        df = spark.read.parquet(uri(plan, plan['task2_prefix'] + '/prepared/' + table_name + '/split=' + split)).repartition(4).cache()
        n = df.count()
        if n != plan['expected_rows'][table_name][split] or df.select('Name', 'anchor_date').distinct().count() != n:
            raise ValueError('Prepared count/key mismatch: ' + table_name + '/' + split)
        if df.where('history_date >= anchor_date OR end_date <= anchor_date').limit(1).count():
            raise ValueError('Invalid feature/outcome timing')
        return df

    train_a, train_b = load('study_a', 'train'), load('study_b', 'train')
    test_a, test_b = load('study_a', 'test'), load('study_b', 'test')
    train_context = context_by_week(train_b, plan['event_features']).cache()
    test_context = context_by_week(test_b, plan['event_features']).cache()
    thresholds = {**fit_thresholds(train_a, ['log_relative_volume_20', 'daily_range'], plan['quantiles']),
                  **fit_thresholds(train_context, ['tone_7', 'event_intensity'], plan['quantiles'])}
    report['thresholds'] = thresholds
    report['threshold_training_counts'] = {'stock_rows': train_a.count(), 'context_weeks': train_context.count()}
    if report['threshold_training_counts']['context_weeks'] != 20 or test_context.count() != 26:
        raise ValueError('Unexpected event-history week counts')
    train_a.unpersist(); train_b.unpersist()

    def grouped(df):
        return (df.withColumn('volume_group', bin_column('log_relative_volume_20', thresholds['log_relative_volume_20']))
                .withColumn('range_group', bin_column('daily_range', thresholds['daily_range']))
                .withColumn('recent_direction', F.when(F.col('relative_move_5') >= 0, 'recent_nonnegative').otherwise('recent_negative'))
                .withColumn('quarter', F.concat(F.year('anchor_date'), F.lit('-Q'), F.quarter('anchor_date'))))
    a, b = grouped(test_a), grouped(test_b)
    context = (test_context.withColumn('tone_group', bin_column('tone_7', thresholds['tone_7']))
               .withColumn('intensity_group', bin_column('event_intensity', thresholds['event_intensity']))).cache()
    scored = []
    linear_context = None
    for arm, definition in plan['arms'].items():
        base = a if definition['table'] == 'study_a' else b
        expected = plan['expected_rows'][definition['table']]['test']
        for family, record in selection['family_winners'][arm].items():
            model_id = record['model_id']
            saved = spark.read.parquet(uri(plan, plan['task3_prefix'] + '/evaluation/predictions/' + model_id))
            matched = attach_predictions(base, saved, expected)
            report['checks'][model_id + '_keys_labels_rows'] = True
            if arm == 'b_context' and family == 'linear':
                linear_context = matched.cache()
            frame = matched.withColumn('arm', F.lit(arm)).withColumn('model_id', F.lit(model_id))
            scored.append(frame.withColumn('is_overall_selected', F.lit(selection['selected'][arm] == model_id)))
        for name, score in [('zero', F.lit(0.)), ('momentum', F.col('relative_move_60_skip_5') / 11.), ('reversal', -F.col('relative_move_5'))]:
            scored.append(base.withColumn('prediction', score).withColumn('arm', F.lit(arm))
                          .withColumn('model_id', F.lit(name)).withColumn('is_overall_selected', F.lit(False)))
    columns = ['Name', 'anchor_date', 'target', 'prediction', 'arm', 'model_id', 'is_overall_selected',
               'quarter', 'volume_group', 'range_group', 'recent_direction']
    all_scores = scored[0].select(*columns)
    for frame in scored[1:]:
        all_scores = all_scores.unionByName(frame.select(*columns))
    all_scores = all_scores.cache()
    report['scored_rows'] = all_scores.count()
    all_scores.createOrReplaceTempView('task4_scored')
    weekly = weekly_metrics(all_scores).cache()
    summary = summarize_weeks(weekly, ['arm', 'model_id'])
    table('overall_metrics', summary)
    actual = {(r['arm'], r['model_id']): r for r in report['tables']['overall_metrics']}
    for old in original_evaluation['metrics']:
        new = actual[old['arm'], old['model_id']]
        for field in ['rows', 'weeks', 'pooled_mae', 'pooled_rmse', 'mean_weekly_spearman']:
            before, after = old.get(field), new.get(field)
            if before is None and after is None:
                continue
            if before is None or after is None or abs(before - after) > 1e-10:
                raise ValueError('Task 3 metric reconciliation failed: ' + str((old['model_id'], field, before, after)))
    report['checks']['task3_metrics_reproduced'] = True
    table('weekly_metrics', weekly)

    direction = a.groupBy('anchor_date', 'volume_group', 'recent_direction').agg(
        F.count('*').alias('rows'), F.avg('target').alias('mean_target'), F.sum('target').alias('target_sum'))
    direction.createOrReplaceTempView('task4_direction_weekly')
    table('q1_direction_weekly', direction)
    volume_rank = weekly_metrics(all_scores.where("arm='a_price' AND model_id IN ('momentum','reversal')"), ['volume_group'])
    table('q1_volume_rank', summarize_weeks(volume_rank, ['model_id', 'volume_group']))
    table('q1_volume_distribution', a.groupBy('volume_group').agg(F.count('*').alias('rows'),
          F.countDistinct('anchor_date').alias('weeks'), F.min('log_relative_volume_20').alias('minimum_log_ratio'),
          F.avg('log_relative_volume_20').alias('mean_log_ratio'), F.max('log_relative_volume_20').alias('maximum_log_ratio')))

    pairs = []
    for family in ['linear', 'forest']:
        p_id = selection['family_winners']['b_price'][family]['model_id']
        c_id = selection['family_winners']['b_context'][family]['model_id']
        price = weekly.where((F.col('arm') == 'b_price') & (F.col('model_id') == p_id)).select(
            'anchor_date', 'rows', F.col('spearman').alias('price_ic'))
        augmented = weekly.where((F.col('arm') == 'b_context') & (F.col('model_id') == c_id)).select(
            'anchor_date', F.col('spearman').alias('context_ic'))
        pair = price.join(augmented, 'anchor_date').join(context, 'anchor_date').withColumn('family', F.lit(family))
        if pair.count() != 26:
            raise ValueError('Event comparison lost matched weeks')
        pairs.append(pair)
    paired = pairs[0].unionByName(pairs[1]).cache()
    paired.createOrReplaceTempView('task4_paired_weekly')
    table('q2_paired_weekly', paired)

    components, raw, intercept = linear_components(linear_context,
        selection['family_winners']['b_context']['linear']['model_details'], plan['price_features'],
        plan['event_features'], plan['interaction_features'])
    maximum = components.select(F.max(F.abs(F.col('prediction') - F.col('reconstructed_prediction')))).first()[0]
    if maximum is None or maximum > plan['reconstruction_absolute_tolerance']:
        raise ValueError('Linear component reconstruction failed')
    component_weekly = components.groupBy('anchor_date').agg(F.stddev_pop('price_component').alias('price_component_sd'),
        F.stddev_pop('context_component').alias('context_component_sd'), F.stddev_pop('interaction_component').alias('interaction_component_sd'),
        F.stddev_pop('prediction').alias('prediction_sd'), F.first('tone_7').alias('tone_7'),
        F.first('event_intensity').alias('event_intensity'))
    component_weekly = (component_weekly.withColumn('interaction_to_price_sd_ratio',
        F.when(F.col('price_component_sd') > 0, F.col('interaction_component_sd') / F.col('price_component_sd')))
        .withColumn('move5_conditional_slope', F.lit(raw['relative_move_5']) + F.lit(raw['move5_x_tone']) * F.col('tone_7'))
        .withColumn('move60skip5_conditional_slope', F.lit(raw['relative_move_60_skip_5']) + F.lit(raw['move60_x_intensity']) * F.col('event_intensity'))
        .withColumn('volume_conditional_slope', F.lit(raw['log_relative_volume_20']) + F.lit(raw['volume_x_tone']) * F.col('tone_7')))
    table('q2_linear_components', component_weekly)
    shared_sd = component_weekly.select(F.max('context_component_sd')).first()[0]
    if shared_sd > 1e-10:
        raise ValueError('Shared additive context unexpectedly differs across stocks')
    report['linear_component_checks'] = {'model_id': selection['family_winners']['b_context']['linear']['model_id'],
        'max_reconstruction_difference': maximum, 'maximum_shared_context_sd': shared_sd,
        'raw_coefficients': raw, 'raw_intercept': intercept}

    shift = []
    for feature in plan['event_features']:
        low, high = train_context.select(F.min(feature), F.max(feature)).first()
        observed = context.agg(F.min(feature).alias('low'), F.max(feature).alias('high'),
                    F.sum(((F.col(feature) < low) | (F.col(feature) > high)).cast('int')).alias('outside')).first()
        shift.append((feature, low, high, observed.low, observed.high, int(observed.outside), 20, 26))
    table('q2_context_coverage', spark.createDataFrame(shift, ['feature', 'train_min', 'train_max', 'test_min', 'test_max',
                                                           'test_weeks_outside_train_range', 'training_weeks', 'test_weeks']))
    quarter_weekly = weekly.join(a.select('anchor_date', 'quarter').distinct(), 'anchor_date')
    table('q3_quarter_rank', summarize_weeks(quarter_weekly, ['arm', 'model_id', 'quarter']))

    sql_path = Path(args.plan).parent / '03_task4_analytics.sql'
    parts = re.split(r'-- QUERY ([a-z0-9_]+)\s*\n', sql_path.read_text())
    for name, query in zip(parts[1::2], parts[2::2]):
        query = query.strip().rstrip(';')
        table(name, spark.sql(query), sql=query)
    report['checks'].update({'all_three_questions_executed': True, 'paired_event_weeks': True,
        'linear_components_reproduce_saved_prediction': True, 'shared_additive_context_constant': True})
    report['exported_files'] = export_tree(s3, plan, root, prefix)
    report['completed_utc'], report['elapsed_seconds'], report['status'] = now(), time.monotonic() - start, 'completed'
    put_json(s3, plan, evidence + '/analysis.json', report)
    print(json.dumps({'checks': report['checks'], 'thresholds': thresholds,
                      'tables': {k: len(v) for k, v in report['tables'].items()}, 'application_id': report['application_id']}, indent=2))
    spark.stop()


if __name__ == '__main__':
    main()
