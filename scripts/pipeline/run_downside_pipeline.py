"""Combined-pipeline downside stage: rebuild, retrain the agreed spec, verify, score, reload.

Phase `train` (one Spark application):
1. builds the downside table for 2013-2017 from THIS run's Task 2 outputs (cleaned prices and the
   weekly candidate audit) with the frozen `downside_features.py`;
2. checks rebuilt cohort counts against committed evidence and enforces leakage/feature validity;
3. refits the agreed risk-only specification on outcomes matured by 2015, exactly as recorded
   (same partitioning and order), and compares it with the frozen saved model;
4. scores 2016 and 2017 with the refitted model and fixed baselines, and compares every metric
   with the recorded single 2017 test (reproduction mode: nothing is selected or changed);
5. saves the complete PipelineModel, its scores and the 10%/15% watchlists.

Phase `reload` (a separate, fresh Spark application) loads the saved PipelineModel without fitting
and reproduces its saved 2016 and 2017 probabilities and alerts.
"""
import argparse
import json
from pathlib import Path
import sys
import time
# The frozen downside modules live in scripts/recovery; also shipped with --py-files on EMR.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'recovery'))
from pyspark.ml import PipelineModel  # noqa: E402
from pyspark.sql import SparkSession, Window, functions as F  # noqa: E402
from downside_features import HORIZON, LOSS, EXPANDED, make_universe, realised, training  # noqa: E402
from downside_metrics import alerts, weekly, summary, rank_metrics  # noqa: E402
from downside_sparse import baseline, pipeline  # noqa: E402
from metrics import block_interval  # noqa: E402
from review_io import now  # noqa: E402
from run_downside_test import score_model, score_baseline, CONSTANT  # noqa: E402

# The strongest fixed baseline on the 2017 test (mean weekly AP 0.339 vs the model's 0.313); Task 4 needs its rows.
TASK4_BASELINE = 'history_frequency'
from downside_test_rules import assess, validate_plan  # noqa: E402

KEYS = ['Name', 'anchor_date']
DATES = ['history_date', 'latest_maturity_date']
NUMBERS = EXPANDED + ['history_event_count_60']
COMPARED_METRICS = ['rows', 'events', 'alerts', 'tp', 'mean_weekly_ap', 'mean_weekly_auc', 'precision_at_alert_budget',
                    'recall_at_alert_budget', 'accuracy', 'brier', 'pooled_ap']


def arguments():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--phase', choices=['train', 'reload'], required=True)
    p.add_argument('--task2-root', required=True, help='HDFS root of this run\'s Task 2 outputs')
    p.add_argument('--output-root', required=True, help='HDFS root for this stage\'s outputs')
    p.add_argument('--plan', required=True, help='config/downside-test-plan.json (frozen references)')
    p.add_argument('--recorded-test', required=True, help='Local recorded 2017 test.json')
    p.add_argument('--reference-model', required=True, help='Submitted PipelineModel staged in HDFS')
    p.add_argument('--reference-summary', required=True, help='Local original downside-train.json')
    p.add_argument('--evidence-dir', required=True)
    p.add_argument('--shuffle-partitions', default='8')
    a = p.parse_args()
    return a, validate_plan(json.loads(Path(a.plan).read_text()))


def write_json(path, value):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False, default=str))


def same(a, b, tol):
    if a is None or b is None:
        return a is None and b is None
    return abs(float(a) - float(b)) <= tol


def compare_to_recorded(results, recorded, tol=1e-9):
    """Pure: compare each (id, year, fraction) metric set with the recorded run."""
    old = {(x['id'], x['year'], x['fraction']): x['metrics'] for x in recorded}
    rows, ok = [], True
    for x in results:
        key = (x['id'], x['year'], x['fraction'])
        if key not in old:
            rows.append({'key': list(key), 'present_in_record': False})
            ok = False
            continue
        diffs = {m: (x['metrics'].get(m), old[key].get(m)) for m in COMPARED_METRICS
                 if not same(x['metrics'].get(m), old[key].get(m), tol)}
        ok = ok and not diffs
        rows.append({'key': list(key), 'present_in_record': True, 'differences': diffs})
    return {'all_equal': ok and len(results) == len(old), 'compared': len(results), 'recorded': len(old),
            'tolerance': tol, 'rows': rows}


def main():
    a, p = arguments()
    if HORIZON != 20 or LOSS != -.05:
        raise ValueError('Registered downside target differs')
    clock = time.monotonic()
    spark = (SparkSession.builder.appName('QuantKings-Combined-Downside-' + a.phase)
             .config('spark.sql.shuffle.partitions', a.shuffle_partitions)
             .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    r = {'phase': a.phase, 'started_utc': now(), 'application_id': spark.sparkContext.applicationId,
         'spark_version': spark.version, 'task2_root': a.task2_root, 'output_root': a.output_root, 'checks': {}}
    tol = p['tolerance']
    model_path = a.output_root + '/models/S0_risk_only'
    if a.phase == 'reload':
        model = PipelineModel.load(model_path)
        r['fit_called'] = False
        r['reload'] = {}
        for year in (2016, p['test_year']):
            saved = spark.read.parquet(a.output_root + '/scores/' + str(year))
            frame = spark.read.parquet(a.output_root + '/frames/' + str(year))
            fresh = alerts(score_model(model, frame), p['primary_fraction']).select(
                *KEYS, F.col('risk_score').alias('fresh'), F.col('alert').alias('fresh_alert'))
            joined = fresh.join(saved, KEYS, 'full_outer')
            x = {'rows': joined.count(),
                 'missing': joined.where(F.col('fresh').isNull() | F.col('risk_score').isNull()).count(),
                 'max_probability_error': joined.agg(F.max(F.abs(F.col('fresh') - F.col('risk_score')))).first()[0],
                 'different_alerts': joined.where(F.col('fresh_alert') != F.col('alert')).count(), 'tolerance': tol}
            x['passed'] = (x['missing'] == 0 and x['different_alerts'] == 0 and x['max_probability_error'] is not None
                           and x['max_probability_error'] <= tol)
            r['reload'][str(year)] = x
        r['status'] = 'passed' if all(x['passed'] for x in r['reload'].values()) else 'failed'
        r['completed_utc'] = now()
        r['elapsed_seconds'] = time.monotonic() - clock
        write_json(Path(a.evidence_dir) / 'downside-reload.json', r)
        print('DOWNSIDE_RELOAD ' + r['status'] + ' ' + json.dumps(r['reload'], default=str), flush=True)
        spark.stop()
        if r['status'] != 'passed':
            raise SystemExit('Saved downside model did not reproduce its predictions')
        return

    # 1. Rebuild from this run's Task 2 outputs.
    tick = time.monotonic()
    audit = spark.read.parquet(a.task2_root + '/audit/weekly_candidates').where(F.year('anchor_date') <= p['test_year'])
    prices = spark.read.parquet(a.task2_root + '/cleaned/prices').where(F.year('date') <= p['test_year'])
    universe = make_universe(audit, prices).repartition(4, 'Name').sortWithinPartitions('Name', 'anchor_date').cache()
    n = universe.count()
    invalid = F.lit(False)
    for c in EXPANDED:
        invalid = invalid | F.col(c).isNull() | F.isnan(c) | (F.abs(c) == float('inf'))
    r['checks'].update({
        'unique_keys': universe.select(*KEYS).distinct().count() == n,
        'no_invalid_or_missing_features': universe.where(invalid).limit(1).count() == 0,
        'features_before_cutoff': universe.where((F.col('history_date') >= F.col('anchor_date')) |
                                                 (F.col('latest_maturity_date') > F.col('history_date'))).limit(1).count() == 0,
        'complete_targets_after_cutoff': universe.where(F.col('label_complete') & ((F.col('label_end_date') <= F.col('anchor_date'))
                                                        | F.col('downside_label').isNull())).limit(1).count() == 0})
    if not all(r['checks'].values()):
        write_json(Path(a.evidence_dir) / 'downside-train-failed.json', r)
        raise ValueError('Downside table checks failed: ' + str(r['checks']))
    # Portable checks use submitted records; no historical prepared features are required.
    reference = json.loads(Path(a.reference_summary).read_text())
    earlier = universe.where(F.year('anchor_date') < p['test_year'])
    rebuilt = earlier.count()
    expected = reference['reproduction_from_raw']
    r['reproduction_from_raw'] = {
        'reference_mode': 'portable', 'reference_summary': str(a.reference_summary),
        'rebuilt_earlier_rows': rebuilt, 'rebuilt_total_rows': n,
        'expected_earlier_rows': expected['rebuilt_earlier_rows'],
        'expected_total_rows': expected['rebuilt_total_rows'],
        'counts_match_recorded': rebuilt == expected['rebuilt_earlier_rows'] and n == expected['rebuilt_total_rows'],
        'historical_row_comparison_performed': False,
        'scope': 'Counts and leakage/feature checks; this does not claim per-row equality to the historical prepared table.'}
    rep = r['reproduction_from_raw']
    if not rep['counts_match_recorded']:
        raise ValueError('Rebuilt downside cohort differs from the submitted reference')
    r['stage_seconds'] = {'rebuild': time.monotonic() - tick}

    # 2. Refit the agreed specification exactly as recorded.
    tick = time.monotonic()
    train = training(universe.where(F.year('anchor_date') <= 2016), 2016) \
        .repartition(4, 'Name').sortWithinPartitions('Name', 'anchor_date').cache()
    stat = train.agg(F.count('*').alias('rows'), F.sum('downside_label').alias('events'),
                     F.max('label_end_date').alias('latest_label')).first()
    prior = p['training_through_2015']
    r['training'] = {'rows': stat.rows, 'events': stat.events, 'latest_label': str(stat.latest_label),
                     'matches_recorded_counts': stat.rows == prior['rows'] and stat.events == prior['events']}
    if not r['training']['matches_recorded_counts']:
        raise ValueError('Rebuilt training counts differ from the frozen specification')
    if str(stat.latest_label) >= '2016-01-01':
        raise ValueError('Training label crosses into validation year')
    model = pipeline(baseline()).fit(train)
    model.write().save(model_path)
    fitted, frozen_model = model.stages[-1], PipelineModel.load(a.reference_model)
    frozen_lr = frozen_model.stages[-1]
    validation = universe.where(F.year('anchor_date') == 2016).cache()
    test = universe.where(F.year('anchor_date') == p['test_year']).cache()
    new_2016 = alerts(score_model(model, validation), p['primary_fraction']).select(*KEYS, F.col('risk_score').alias('new'), F.col('alert').alias('new_alert'))
    old_2016 = alerts(score_model(frozen_model, validation), p['primary_fraction']).select(*KEYS, 'risk_score', 'alert')
    both = new_2016.join(old_2016, KEYS, 'full_outer')
    r['refit_vs_frozen'] = {
        'coefficients_new': list(map(float, fitted.coefficients)), 'coefficients_frozen': list(map(float, frozen_lr.coefficients)),
        'intercept_new': float(fitted.intercept), 'intercept_frozen': float(frozen_lr.intercept),
        'max_coefficient_difference': max(abs(u - v) for u, v in zip(fitted.coefficients, frozen_lr.coefficients)),
        'intercept_difference': abs(fitted.intercept - frozen_lr.intercept),
        'rows_2016': both.count(), 'missing_2016': both.where(F.col('new').isNull() | F.col('risk_score').isNull()).count(),
        'max_probability_difference_2016': both.agg(F.max(F.abs(F.col('new') - F.col('risk_score')))).first()[0],
        'different_alerts_2016': both.where(F.col('new_alert') != F.col('alert')).count(), 'tolerance': tol}
    fit_check = r['refit_vs_frozen']
    fit_check['equivalent'] = (fit_check['missing_2016'] == 0 and fit_check['different_alerts_2016'] == 0
                               and fit_check['max_probability_difference_2016'] is not None
                               and fit_check['max_probability_difference_2016'] <= tol)
    if not fit_check['equivalent']:
        raise ValueError('Refitted model differs from the submitted checkpoint')
    r['stage_seconds']['fit'] = time.monotonic() - tick

    # 3. Score 2016 and 2017 in reproduction mode, save scores, frames and watchlists.
    tick = time.monotonic()
    r['results'], r['weekly'] = [], []

    def evaluate(scored, identity, year, fraction, constant=False, save=False):
        scored = alerts(scored, fraction, not constant).cache()
        count = scored.count()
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
        if save == 'scores':
            scored.select(*KEYS, 'risk_score', 'alert').write.mode('errorifexists').parquet(a.output_root + '/scores/' + str(year))
        if save == 'baseline':
            # Task 4 compares the model with this baseline group by group, on the same rows and alert budget.
            (scored.select(*KEYS, 'risk_score', 'alert').write.mode('errorifexists')
             .parquet(a.output_root + '/baselines/' + identity + '/' + str(year)))
        if save == 'watchlist':
            week = Window.partitionBy('anchor_date')
            (scored.withColumn('research_weight', F.when(F.col('alert'), 1.0 / F.sum(F.col('alert').cast('double')).over(week)).otherwise(0.0))
             .select(*KEYS, 'risk_score', 'probability_event', 'alert', 'research_weight', 'label_complete', 'downside_label')
             .write.mode('errorifexists').parquet(a.output_root + '/watchlist/' + str(year) + '_top' + str(int(round(fraction * 100)))))
        known.unpersist()
        scored.unpersist()

    for year, frame in ((2016, validation), (p['test_year'], test)):
        frame.write.mode('errorifexists').parquet(a.output_root + '/frames/' + str(year))
        evaluate(score_model(model, frame), 'S0_risk_only', year, p['primary_fraction'], save='scores')
        evaluate(score_model(model, frame), 'S0_risk_only', year, p['optional_fraction'],
                 save='watchlist' if year == p['test_year'] else False)
        for name in p['baselines']:
            evaluate(score_baseline(frame, name, prior['prior']), name, year, p['primary_fraction'], name in CONSTANT,
                     save='baseline' if name == TASK4_BASELINE else False)
    week_rows = alerts(score_model(model, test), p['primary_fraction'])
    week = Window.partitionBy('anchor_date')
    (week_rows.withColumn('research_weight', F.when(F.col('alert'), 1.0 / F.sum(F.col('alert').cast('double')).over(week)).otherwise(0.0))
     .select(*KEYS, 'risk_score', 'probability_event', 'alert', 'research_weight', 'label_complete', 'downside_label')
     .write.mode('errorifexists').parquet(a.output_root + '/watchlist/' + str(p['test_year']) + '_top' + str(int(round(p['primary_fraction'] * 100)))))
    r['stage_seconds']['score'] = time.monotonic() - tick

    # 4. Intervals, assessment and comparison with the recorded single 2017 test.
    def values(identity, year, key):
        return {str(w['anchor_date']): w[key] for w in r['weekly']
                if w['id'] == identity and w['year'] == year and w['fraction'] == p['primary_fraction']}
    b = p['bootstrap']
    r['intervals'] = {}
    for year in (2016, p['test_year']):
        r['intervals'][str(year)] = {}
        for other in [x for x in p['baselines'] if x != 'never_event']:
            left, right = values('S0_risk_only', year, 'average_precision'), values(other, year, 'average_precision')
            days = [d for d in sorted(left) if left[d] is not None and right.get(d) is not None]
            if len(days) > 1:
                r['intervals'][str(year)][other] = {'average_precision': block_interval(
                    [left[d] - right[d] for d in days], block=b['block_weeks'], replicates=b['replicates'], seed=b['seed'])}
    test_ap = {x['id']: x['metrics']['mean_weekly_ap'] for x in r['results']
               if x['year'] == p['test_year'] and x['fraction'] == p['primary_fraction']}
    r['assessment'] = assess({k: v['average_precision'] for k, v in r['intervals'][str(p['test_year'])].items()},
                             test_ap['S0_risk_only'], test_ap['historical_sigma'])
    recorded = json.loads(Path(a.recorded_test).read_text())
    r['matches_recorded_test'] = compare_to_recorded(r['results'], recorded['results'])
    r['recorded_test_file'] = a.recorded_test
    if not r['matches_recorded_test']['all_equal']:
        write_json(Path(a.evidence_dir) / 'downside-train-failed.json', r)
        raise ValueError('Recomputed metrics differ from the recorded assessment')
    r['fit_called'] = True
    r['selection_changed'] = False
    r['completed_utc'] = now()
    r['elapsed_seconds'] = time.monotonic() - clock
    r['status'] = 'completed'
    write_json(Path(a.evidence_dir) / 'downside-train.json', r)
    s = next(x['metrics'] for x in r['results'] if x['id'] == 'S0_risk_only' and x['year'] == p['test_year']
             and x['fraction'] == p['primary_fraction'])
    print('DOWNSIDE_PIPELINE rebuilt_counts_match=%s refit_equivalent=%s matches_recorded=%s ap2017=%s precision=%s' % (
        rep['counts_match_recorded'], fit_check['equivalent'], r['matches_recorded_test']['all_equal'], s['mean_weekly_ap'],
        s['precision_at_alert_budget']), flush=True)
    spark.stop()


if __name__ == '__main__':
    main()

