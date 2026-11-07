"""Task 3B preparation: correlation peers and peer-relative weekly features/targets.

Reads Task 2's cleaned prices and full weekly candidate audit (not the accepted-only
Study A table, because peers' features must be available even when a peer's own row is
excluded for an outcome reason). Writes peers, the full peer-relative audit table and the
forecast-eligible prepared table partitioned by split.

spark-submit --py-files scripts/task3b/peer_common.py scripts/task3b/peer_prepare.py \
  --task2-root /user/hadoop/quant-kings/task2 --output-root /user/hadoop/quant-kings/task3b/RUN_ID \
  --plan config/task3b-peer-plan.json --summary evidence/task3b/RUN_ID/prepare.json
"""
import argparse
import time
from pyspark.sql import SparkSession, functions as F
from peer_common import (daily_returns, formation_periods, load_plan, pair_correlations, peer_relative_frame,
                         peer_retention, top_peers, utc_now, write_json)


def split_sizes(frame):
    rows = (frame.groupBy('split').agg(
        F.sum(F.col('forecast_eligible').cast('int')).alias('forecast_rows'),
        F.sum(F.col('labelled').cast('int')).alias('labelled_rows'),
        F.countDistinct(F.when(F.col('labelled'), F.col('anchor_date'))).alias('labelled_weeks'),
        F.min(F.when(F.col('labelled'), F.col('anchor_date'))).alias('first_labelled_anchor'),
        F.max(F.when(F.col('labelled'), F.col('anchor_date'))).alias('last_labelled_anchor'),
        F.max(F.when(F.col('labelled'), F.col('end_date'))).alias('last_labelled_outcome'),
        F.sum(F.when(F.col('labelled'), F.col('label'))).alias('labelled_outperform'),
        F.sum(F.when(F.col('labelled') & (F.col('peer_target') == 0), 1).otherwise(0)).alias('exact_zero_targets'))
        .orderBy('split').collect())
    return [r.asDict() for r in rows]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--task2-root', required=True)
    parser.add_argument('--output-root', required=True)
    parser.add_argument('--plan', required=True)
    parser.add_argument('--summary', required=True)
    args = parser.parse_args()
    plan = load_plan(args.plan)
    p = plan['peers']
    started, start = utc_now(), time.monotonic()
    spark = SparkSession.builder.appName('QuantKings-Task3B-Peers').enableHiveSupport().getOrCreate()
    spark.conf.set('spark.sql.shuffle.partitions', str(plan['spark']['shuffle_partitions']))
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    stages = {}

    t = time.monotonic()
    clean = spark.read.parquet(args.task2_root + '/cleaned/prices').cache()
    weekly = spark.read.parquet(args.task2_root + '/audit/weekly_candidates').cache()
    input_counts = {'clean_bars': clean.count(), 'weekly_candidates': weekly.count()}
    calendar = clean.select('date', 'session_id').distinct()
    formations = formation_periods(calendar, p['refresh'], p['lookback_sessions']).cache()
    stages['read_inputs_seconds'] = time.monotonic() - t

    t = time.monotonic()
    correlations = pair_correlations(daily_returns(clean), formations, p['minimum_overlap_sessions'],
                                     p['return_clip']).cache()
    peers = top_peers(correlations, p['peer_count']).cache()
    correlations.write.mode('errorifexists').parquet(args.output_root + '/peers/pair_correlations')
    peers.write.mode('errorifexists').parquet(args.output_root + '/peers/peer_groups')
    stages['peer_formation_seconds'] = time.monotonic() - t

    t = time.monotonic()
    frame = peer_relative_frame(weekly, peers, formations, plan).cache()
    frame.write.mode('errorifexists').parquet(args.output_root + '/audit/peer_weekly_candidates')
    prepared = frame.where('forecast_eligible')
    prepared.repartition(6, 'split').write.mode('errorifexists').partitionBy('split').parquet(
        args.output_root + '/prepared/peer_relative')
    stages['peer_features_seconds'] = time.monotonic() - t

    t = time.monotonic()
    features = plan['model_features']
    any_null = ' OR '.join(c + ' IS NULL OR isnan(' + c + ')' for c in features)
    labelled = frame.where('labelled')
    checks = {
        'all_candidates_retained': frame.count() == input_counts['weekly_candidates'],
        'unique_keys': frame.count() == frame.select('Name', 'anchor_date').distinct().count(),
        'no_self_peers': peers.where(F.col('Name') == F.col('peer')).count() == 0,
        'peer_count_within_limit': peers.groupBy('period_start', 'Name').count().where(F.col('count') > p['peer_count']).count() == 0,
        'peer_window_before_anchor': frame.where('formation_session_id > anchor_session_id').count() == 0,
        'features_before_prediction': prepared.where('history_date >= anchor_date').count() == 0,
        'outcomes_after_prediction': labelled.where('end_date <= anchor_date').count() == 0,
        'forecast_rows_have_features': prepared.where(any_null).count() == 0,
        'labelled_rows_have_targets': labelled.where('peer_target IS NULL OR isnan(peer_target)').count() == 0,
        'labelled_within_task2_accepted': labelled.where("preparation_status <> 'accepted'").count() == 0,
        'unlabelled_rows_have_no_target': frame.where('NOT labelled AND peer_target IS NOT NULL').count() == 0,
        'all_splits_labelled': {r.split for r in labelled.select('split').distinct().collect()} == {'train', 'validation', 'test'}}
    if not all(checks.values()):
        raise ValueError('Task 3B preparation invariant failed: ' + str(checks))
    chosen = peers.agg(F.avg('correlation').alias('mean'), F.min('correlation').alias('min'),
                       F.max('correlation').alias('max'), F.countDistinct('period_start').alias('periods')).first().asDict()
    summary = {
        'started_utc': started, 'completed_utc': utc_now(), 'application_id': spark.sparkContext.applicationId,
        'spark_version': spark.version, 'plan_version': plan['plan_version'], 'task2_root': args.task2_root,
        'output_root': args.output_root, 'inputs': input_counts, 'checks': checks,
        'formations': [r.asDict() for r in formations.orderBy('period_start').collect()],
        'pair_correlations': correlations.count(), 'peer_links': peers.count(), 'chosen_peer_correlation': chosen,
        'peer_retention': [r.asDict() for r in peer_retention(peers, formations).collect()],
        'status_counts': [r.asDict() for r in frame.groupBy('split', 'peer_status').count().orderBy('split', 'peer_status').collect()],
        'splits': split_sizes(frame), 'model_features': features,
        'learned_preprocessing_fitted': False, 'model_training_performed': False}
    stages['checks_seconds'] = time.monotonic() - t
    summary['stage_seconds'] = stages
    summary['elapsed_seconds'] = time.monotonic() - start
    write_json(args.summary, summary)
    print('TASK3B_PREPARE ' + str({'checks': checks, 'splits': summary['splits']}), flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
