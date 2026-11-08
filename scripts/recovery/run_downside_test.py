"""Single frozen 2017 held-out test of the agreed risk-only downside benchmark.

No fitting, selection or tuning. The runner:
1. verifies the immutable input inventories;
2. rebuilds the downside table with 2017 using the frozen feature/label code and proves every
   2013-2016 row equals the frozen prepared table (features exactly, matured labels exactly);
3. reloads the saved S0_risk_only PipelineModel and reproduces its 2016 reference scores/alerts;
4. writes a test-started marker, then scores 2017 once with the model and the fixed baselines;
5. reports 10% (comparison) and 15% (optional) watchlists, paired block-bootstrap AP intervals
   and the pre-registered assessment, and exports outputs and evidence to S3.

spark-submit --py-files downside_features.py,downside_metrics.py,metrics.py,review_io.py,downside_test_rules.py \
  run_downside_test.py --plan downside-test-plan.json --run-id downside-test-20261108 --source-commit COMMIT
"""
import argparse
import json
from pathlib import Path
import time
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window, functions as F
from review_io import client, now, uri, verify_inputs, put_json, export_tree
from downside_features import HORIZON, LOSS, EXPANDED, make_universe, realised, training
from downside_metrics import alerts, weekly, summary, rank_metrics
from metrics import block_interval
from downside_test_rules import validate_plan, earlier_test_reads, may_start, assess, PREFIX, MARKER

KEYS = ['Name', 'anchor_date']
DATES = ['history_date', 'latest_maturity_date']
NUMBERS = EXPANDED + ['history_event_count_60']
MODEL_COLUMNS = ['log_sigma_20', 'assembled', 'features', 'rawPrediction', 'probability', 'prediction']
CONSTANT = {'global_frequency', 'never_event'}


def arguments():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--plan', required=True)
    p.add_argument('--run-id', required=True)
    p.add_argument('--source-commit', required=True)
    p.add_argument('--acknowledge-interrupted-test', action='store_true')
    a = p.parse_args()
    if not a.run_id.replace('-', '').isalnum():
        p.error('Use letters, digits and hyphens in run-id')
    return a, validate_plan(json.loads(Path(a.plan).read_text()))


def score_model(model, frame):
    """Same probability as the earlier Python UDF, read with a JVM function (no executor Python)."""
    out = model.transform(frame).withColumn('risk_score', vector_to_array('probability')[1])
    out = out.withColumn('probability_event', F.col('risk_score'))
    return out.drop(*[c for c in MODEL_COLUMNS if c in out.columns])


def score_baseline(frame, name, prior):
    """Identical definitions to scripts/recovery/run_downside.py score_baseline."""
    if name in CONSTANT:
        value = prior if name == 'global_frequency' else 0.
        return frame.withColumn('risk_score', F.lit(value)).withColumn('probability_event', F.lit(value))
    column = {'history_frequency': 'history_event_frequency_60', 'historical_sigma': 'sigma_20',
              'recent_loss': 'raw_move_20'}[name]
    value = -F.col(column) if name == 'recent_loss' else F.col(column)
    probability = value if name == 'history_frequency' else F.lit(None).cast('double')
    return frame.withColumn('risk_score', value).withColumn('probability_event', probability)


def marker_keys(s3, plan):
    keys = []
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=plan['bucket'], Prefix=PREFIX):
        keys += [x['Key'] for x in page.get('Contents', [])]
    return earlier_test_reads(keys)


def main():
    a, p = arguments()
    s3 = client(p)
    clock = time.monotonic()
    if HORIZON != 20 or LOSS != -.05:
        raise ValueError('Registered downside target differs')
    evidence = PREFIX + a.run_id
    prefix = 'outputs/downside-test/' + a.run_id
    root = '/user/hadoop/quant-kings/downside-test/' + a.run_id
    allowed, reason = may_start(marker_keys(s3, p), a.run_id, a.acknowledge_interrupted_test)
    if not allowed:
        raise SystemExit(reason)
    verify_inputs(s3, p)
    spark = (SparkSession.builder.appName('QuantKings-Downside-2017-Test')
             .config('spark.sql.shuffle.partitions', '8').config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    r = {'run_id': a.run_id, 'source_commit': a.source_commit, 'started_utc': now(), 'start_reason': reason,
         'application_id': spark.sparkContext.applicationId, 'spark_version': spark.version, 'plan': p,
         'fit_called': False, 'selection_changed': False, 'stage_seconds': {}, 'checks': {}, 'results': [], 'weekly': []}
    tol = p['tolerance']

    # 1. Rebuild with 2017 using the frozen code; prove earlier rows are unchanged.
    tick = time.monotonic()
    audit = spark.read.parquet(uri(p, p['price_audit_prefix'])).where(F.year('anchor_date') <= p['test_year'])
    prices = spark.read.parquet(uri(p, p['cleaned_prices_prefix'])).where(F.year('date') <= p['test_year'])
    universe = make_universe(audit, prices).repartition(4, 'Name').sortWithinPartitions('Name', 'anchor_date').cache()
    n = universe.count()
    invalid = F.lit(False)
    for c in EXPANDED:
        invalid = invalid | F.col(c).isNull() | F.isnan(c) | (F.abs(c) == float('inf'))
    frozen = spark.read.parquet(uri(p, p['frozen_prepared_prefix'])).cache()
    earlier = universe.where(F.year('anchor_date') < p['test_year'])
    joined = frozen.alias('f').join(earlier.alias('u'), KEYS, 'full_outer')
    mismatch = F.lit(False)
    for c in DATES:
        mismatch = mismatch | ~F.col('f.' + c).eqNullSafe(F.col('u.' + c))
    for c in NUMBERS:
        both = F.col('f.' + c).isNotNull() & F.col('u.' + c).isNotNull()
        mismatch = mismatch | (F.col('f.' + c).isNull() != F.col('u.' + c).isNull()) | \
            (both & (F.abs(F.col('f.' + c) - F.col('u.' + c)) > p['feature_match_tolerance']))
    matured = F.col('f.label_complete') & (F.col('f.label_end_date') < F.lit(str(p['test_year']) + '-01-01').cast('date'))
    label_mismatch = matured & ~F.col('f.downside_label').eqNullSafe(F.col('u.downside_label'))
    test = universe.where(F.year('anchor_date') == p['test_year']).cache()
    r['checks'] = {
        'frozen_rows_expected': frozen.count() == p['expected_frozen_rows'],
        'unique_keys': universe.select(*KEYS).distinct().count() == n,
        'no_invalid_or_missing_features': universe.where(invalid).limit(1).count() == 0,
        'features_before_cutoff': universe.where((F.col('history_date') >= F.col('anchor_date')) |
                                                 (F.col('latest_maturity_date') > F.col('history_date'))).limit(1).count() == 0,
        'complete_targets_after_cutoff': universe.where(F.col('label_complete') & ((F.col('label_end_date') <= F.col('anchor_date')) |
                                                         F.col('downside_label').isNull())).limit(1).count() == 0,
        'earlier_keys_identical': joined.where(F.col('f.history_date').isNull() | F.col('u.history_date').isNull()).count() == 0,
        'earlier_features_identical': joined.where(mismatch).count() == 0,
        'earlier_matured_labels_identical': joined.where(label_mismatch).count() == 0,
        # Later prices may only complete horizons that the frozen table had to leave open.
        'completion_only_extended': joined.where(F.col('f.label_complete') & ~F.col('u.label_complete')).count() == 0,
        'test_rows_present': test.count() > 0}
    train = training(frozen, 2016).agg(F.count('*').alias('rows'), F.sum('downside_label').alias('events')).first()
    prior = p['training_through_2015']
    r['checks']['training_prior_reproduced'] = (train.rows == prior['rows'] and train.events == prior['events'])
    r['universe'] = {'rows': n, 'earlier_rows': earlier.count(), 'test_cutoff_forecasts': test.count()}
    r['stage_seconds']['rebuild_and_compare'] = time.monotonic() - tick
    if not all(r['checks'].values()):
        put_json(s3, p, evidence + '/failed-before-test.json', r)
        raise ValueError('Pre-test check failed; 2017 not scored: ' + str(r['checks']))

    # 2. Reload the frozen pipeline and reproduce its 2016 reference (no fitting).
    tick = time.monotonic()
    model = PipelineModel.load(p['risk_model_uri'])
    validation = frozen.where(F.year('anchor_date') == 2016)
    reference = spark.read.parquet(uri(p, p['risk_reference_2016']))
    fresh = alerts(score_model(model, validation), p['primary_fraction']).select(
        *KEYS, F.col('risk_score').alias('fresh'), F.col('alert').alias('fresh_alert'))
    compared = fresh.join(reference.select(*KEYS, 'risk_score', 'alert'), KEYS, 'full_outer')
    r['reload_2016'] = {
        'rows': compared.count(), 'expected_rows': p['cohort_2016']['cutoff_forecasts'],
        'missing': compared.where(F.col('fresh').isNull() | F.col('risk_score').isNull()).count(),
        'max_probability_error': compared.agg(F.max(F.abs(F.col('fresh') - F.col('risk_score')))).first()[0],
        'different_alerts': compared.where(F.col('fresh_alert') != F.col('alert')).count(),
        'tolerance': tol, 'model_uri': p['risk_model_uri'], 'stages': [type(s).__name__ for s in model.stages]}
    x = r['reload_2016']
    x['passed'] = (x['rows'] == x['expected_rows'] and x['missing'] == 0 and x['different_alerts'] == 0
                   and x['max_probability_error'] is not None and x['max_probability_error'] <= tol)
    r['stage_seconds']['reload_2016'] = time.monotonic() - tick
    if not x['passed']:
        put_json(s3, p, evidence + '/failed-before-test.json', r)
        raise ValueError('Saved model did not reproduce 2016; 2017 not scored: ' + str(x))

    # 3. Single 2017 read.
    put_json(s3, p, evidence + '/' + MARKER, {'started_utc': now(), 'run_id': a.run_id, 'reason': reason})
    tick = time.monotonic()

    def evaluate(scored, identity, year, fraction, constant=False, save=False):
        scored = alerts(scored, fraction, not constant).cache()
        count = scored.count()
        if scored.where(F.col('risk_score').isNull() | F.isnan('risk_score') | (F.abs('risk_score') == float('inf'))).limit(1).count():
            raise ValueError('Invalid risk score: ' + identity)
        known = realised(scored, year).cache()
        rows = [w.asDict() for w in weekly(known).orderBy('anchor_date').collect()]
        pooled = rank_metrics(known).first().asDict()
        m = summary(rows)
        m.update({'pooled_ap': pooled['average_precision'], 'pooled_auc': pooled['roc_auc']})
        flags = scored.where('alert').count()
        r['results'].append({'id': identity, 'year': year, 'fraction': fraction, 'metrics': m, 'cutoff_forecasts': count,
                             'cutoff_alerts': flags, 'unavailable_outcomes': count - m['rows'],
                             'unavailable_alert_outcomes': flags - m['alerts']})
        r['weekly'] += [{'id': identity, 'year': year, 'fraction': fraction, **w} for w in rows]
        if save:
            week = Window.partitionBy('anchor_date')
            (scored.withColumn('research_weight', F.when(F.col('alert'), 1.0 / F.sum(F.col('alert').cast('double')).over(week))
                               .otherwise(0.0))
             .select(*KEYS, 'risk_score', 'probability_event', 'alert', 'research_weight', 'label_complete', 'downside_label')
             .write.mode('errorifexists').parquet(root + '/watchlist/' + identity + '_' + str(int(round(fraction * 100)))))
        known.unpersist()
        scored.unpersist()

    for year, frame in ((2016, validation), (p['test_year'], test)):
        evaluate(score_model(model, frame), 'S0_risk_only', year, p['primary_fraction'], save=year == p['test_year'])
        evaluate(score_model(model, frame), 'S0_risk_only', year, p['optional_fraction'], save=year == p['test_year'])
        for name in p['baselines']:
            evaluate(score_baseline(frame, name, prior['prior']), name, year, p['primary_fraction'], name in CONSTANT)
    r['stage_seconds']['score_2016_and_2017'] = time.monotonic() - tick

    # 4. Intervals and pre-registered assessment.
    def weekly_values(identity, year, key):
        return {str(w['anchor_date']): w[key] for w in r['weekly']
                if w['id'] == identity and w['year'] == year and w['fraction'] == p['primary_fraction']}
    b = p['bootstrap']
    r['intervals'] = {}
    for year in (2016, p['test_year']):
        r['intervals'][str(year)] = {}
        for other in [x for x in p['baselines'] if x != 'never_event']:
            for key in ['average_precision', 'recall', 'precision', 'brier']:
                left, right = weekly_values('S0_risk_only', year, key), weekly_values(other, year, key)
                days = [d for d in sorted(left) if left[d] is not None and right.get(d) is not None]
                if len(days) < 2:
                    continue
                r['intervals'][str(year)].setdefault(other, {})[key] = block_interval(
                    [left[d] - right[d] for d in days], block=b['block_weeks'], replicates=b['replicates'], seed=b['seed'])
    metric = {(x['id'], x['year'], x['fraction']): x['metrics'] for x in r['results']}
    test_ap = {k[0]: v['mean_weekly_ap'] for k, v in metric.items() if k[1] == p['test_year'] and k[2] == p['primary_fraction']}
    r['checks']['2016_ap_matches_frozen_record'] = abs(metric['S0_risk_only', 2016, p['primary_fraction']]['mean_weekly_ap']
                                                       - p['expected_2016_mean_weekly_ap']) < 1e-6
    ap_intervals = {k: v.get('average_precision', {}) for k, v in r['intervals'][str(p['test_year'])].items()}
    r['assessment'] = assess(ap_intervals, test_ap['S0_risk_only'], test_ap['historical_sigma'])
    r['stage_seconds']['intervals'] = time.monotonic() - tick

    # 5. Export outputs and evidence.
    r['exported_files'] = export_tree(s3, p, root, prefix)
    verify_inputs(s3, p)
    r['completed_utc'] = now()
    r['elapsed_seconds'] = time.monotonic() - clock
    r['status'] = 'completed_single_2017_test'
    put_json(s3, p, evidence + '/test.json', r)
    local = Path('evidence/downside-test/' + a.run_id)
    local.mkdir(parents=True, exist_ok=True)
    (local / 'test.json').write_text(json.dumps(r, indent=2, allow_nan=False, default=str))
    s = metric['S0_risk_only', p['test_year'], p['primary_fraction']]
    print('DOWNSIDE_2017 ap=%s prevalence=%s precision=%s recall=%s accuracy=%s assessment=%s' % (
        s['mean_weekly_ap'], s['prevalence'], s['precision_at_alert_budget'], s['recall_at_alert_budget'],
        s['accuracy'], {k: v for k, v in r['assessment'].items() if k != 'scope'}), flush=True)
    spark.stop()


if __name__ == '__main__':
    main()
