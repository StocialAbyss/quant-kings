"""Verify a fixed list of report claims against evidence; this does not parse report.pdf.

    python3 scripts/verify_report_numbers.py            # check, print a table, exit 1 on any mismatch
    python3 scripts/verify_report_numbers.py --write    # also write evidence/project/verification/

Standard library only; no cluster or Spark needed. Each check names the report section, the value as
printed (rounded as in the report), the value recomputed from evidence, and the file it came from.
"""
import argparse
import json
from pathlib import Path
import statistics
import sys

ROOT = Path(__file__).resolve().parents[1]
FINAL = 'evidence/project/final-full-ref-1/'
TEST = 'evidence/downside-test/downside-test-20261108/test.json'
TIMING = 'evidence/project/timing-summary-t4/timing-summary.json'
REFINEMENT = 'evidence/downside-refinement/development.json'
RERUN = 'evidence/project/final-full-ref-2/'  # the Appendix A rerun, 11 November (R2/ in the report)
SCALING = 'evidence/project/scaling-summary/scaling.json'  # B1_log_sigma_only = S0_risk_only


def load(rel):
    return json.loads((ROOT / rel).read_text())


def metrics(train, model, year, fraction=0.1):
    for r in train['results']:
        if r['id'] == model and r['year'] == year and abs(r['fraction'] - fraction) < 1e-12:
            return r['metrics']
    raise KeyError((model, year, fraction))


def checks():
    """Yield (section, claim, printed, recomputed, digits, source). printed is the report's rounded value."""
    train = load(FINAL + 'downside-train.json')
    test = load(TEST)
    reload = load(FINAL + 'downside-reload.json')
    t4 = load(FINAL + 'task4/task4-analytics.json')
    ev = load(FINAL + 'task3b/evaluation.json')
    timing = load(TIMING)
    res = load(FINAL + 'run.json')['resources_observed']
    src_t, src_x = FINAL + 'downside-train.json', TEST

    m17, h17, g17 = (metrics(train, k, 2017) for k in ('S0_risk_only', 'history_frequency', 'global_frequency'))
    m16, h16 = metrics(train, 'S0_risk_only', 2016), metrics(train, 'history_frequency', 2016)

    # Section 4: held-out 2017 table and text
    yield '4', '2017 model mean weekly AP', 0.313, m17['mean_weekly_ap'], 3, src_t
    yield '4', '2017 model precision @10% (%)', 36.8, 100 * m17['precision_at_alert_budget'], 1, src_t
    yield '4', '2017 model recall @10% (%)', 17.8, 100 * m17['recall_at_alert_budget'], 1, src_t
    yield '4', '2017 model Brier', 0.164, m17['brier'], 3, src_t
    yield '4', '2017 model accuracy (%)', 76.5, 100 * m17['accuracy'], 1, src_t
    yield '4', '2017 history_frequency AP', 0.339, h17['mean_weekly_ap'], 3, src_t
    yield '4', '2017 history_frequency precision (%)', 42.0, 100 * h17['precision_at_alert_budget'], 1, src_t
    yield '4', '2017 history_frequency recall (%)', 20.3, 100 * h17['recall_at_alert_budget'], 1, src_t
    yield '4', '2017 history_frequency Brier', 0.176, h17['brier'], 3, src_t
    yield '4', '2017 chance AP', 0.209, g17['mean_weekly_ap'], 3, src_t
    yield '4', '2017 never-event accuracy (%)', 79.1, 100 * (1 - m17['prevalence']), 1, src_t
    yield '4', '2017 watchlist lift (precision / prevalence)', 1.76, m17['precision_at_alert_budget'] / m17['prevalence'], 2, src_t
    yield '4', '2017 alerts per week', 50, m17['alerts'] / m17['weeks'], 0, src_t
    yield '4', '2017 real drops per week, model', 18.6, m17['tp'] / m17['weeks'], 1, src_t
    yield '4', '2017 real drops per week, random picks', 10.5, m17['alerts'] / m17['weeks'] * m17['prevalence'], 1, src_t
    yield ('4', '2017 Brier skill vs constant at true rate (%)', 0.6,
           100 * (1 - m17['brier'] / (m17['prevalence'] * (1 - m17['prevalence']))), 1, src_t)
    yield '4', '2016 model accuracy (%)', 68.9, 100 * m16['accuracy'], 1, src_t
    yield '4', '2016 never-event accuracy (%)', 69.9, 100 * (1 - m16['prevalence']), 1, src_t
    yield '4', '2016 model AP', 0.409, m16['mean_weekly_ap'], 3, src_t
    yield '4', '2016 history_frequency AP', 0.375, h16['mean_weekly_ap'], 3, src_t
    # Section 4: experiment table and Figure 2 (2014-2016 come from the selection/validation runs)
    ref = load(REFINEMENT)
    def early(model, year):
        for r in ref['results']:
            if r['id'] == model and r['year'] == year and abs(r.get('fraction', 0.1) - 0.1) < 1e-12:
                return r['metrics']
        raise KeyError((model, year))
    for year, model_ap, base_ap, chance_ap in [(2014, 0.356, 0.329, 0.258), (2015, 0.460, 0.456, 0.349), (2016, 0.409, 0.375, 0.301)]:
        yield '4', '%d model AP (Figure 2)' % year, model_ap, early('B1_log_sigma_only', year)['mean_weekly_ap'], 3, REFINEMENT
        yield '4', '%d history_frequency AP (Figure 2)' % year, base_ap, early('history_frequency', year)['mean_weekly_ap'], 3, REFINEMENT
        yield '4', '%d chance AP (Figure 2)' % year, chance_ap, early('global_frequency', year)['mean_weekly_ap'], 3, REFINEMENT
    yield '4', '2015 model precision @10% (%)', 52.0, 100 * early('B1_log_sigma_only', 2015)['precision_at_alert_budget'], 1, REFINEMENT
    yield '4', '2015 history_frequency precision @10% (%)', 52.4, 100 * early('history_frequency', 2015)['precision_at_alert_budget'], 1, REFINEMENT
    yield ('4', '2016 refinement run equals final run (model AP)', round(m16['mean_weekly_ap'], 6),
           early('B1_log_sigma_only', 2016)['mean_weekly_ap'], 6, REFINEMENT)
    for year, base, mean, lo, hi in [('2017', 'global_frequency', 0.104, 0.088, 0.121),
                                     ('2017', 'history_frequency', -0.026, -0.046, -0.006),
                                     ('2016', 'history_frequency', 0.034, 0.010, 0.058)]:
        iv = test['intervals'][year][base]['average_precision']
        for label, printed, key in [('mean', mean, 'mean'), ('lower', lo, 'lower'), ('upper', hi, 'upper')]:
            yield '4', '%s AP minus %s, %s' % (year, base, label), printed, iv[key], 3, src_x
    for year, rows in [('2016', 26220), ('2017', 26035)]:
        r = reload['reload'][year]
        yield '4', 'reload %s rows' % year, rows, r['rows'], 0, FINAL + 'downside-reload.json'
        yield '4', 'reload %s max probability error' % year, 0.0, r['max_probability_error'], 12, FINAL + 'downside-reload.json'
        yield '4', 'reload %s different alerts' % year, 0, r['different_alerts'], 0, FINAL + 'downside-reload.json'

    # Section 4: Task 3B
    src_e = FINAL + 'task3b/evaluation.json'
    sel, best = ev['selected'], ev['best_learned']
    v16 = ev['validation_2016']['permutation']['candidates'][sel]['ic']
    t17 = ev['test_2017']['permutation']['candidates']
    yield '4', 'Task 3B selected 2016 IC', 0.026, v16['observed'], 3, src_e
    yield '4', 'Task 3B selected 2016 p', 0.001, v16['p_value'], 3, src_e
    yield '4', 'Task 3B selected 2017 IC', 0.003, t17[sel]['ic']['observed'], 3, src_e
    yield '4', 'Task 3B selected 2017 p', 0.30, t17[sel]['ic']['p_value'], 2, src_e
    yield '4', 'Task 3B best learned (%s) 2017 IC' % best, 0.015, t17[best]['ic']['observed'], 3, src_e
    yield '4', 'Task 3B best learned 2017 p', 0.008, t17[best]['ic']['p_value'], 3, src_e
    acc = [c['mean_weekly_half_accuracy'] for c in ev['test_2017']['summary'].values()]
    yield '4', 'Task 3B 2017 direction accuracy, lowest (%)', 49.8, 100 * min(acc), 1, src_e
    yield '4', 'Task 3B 2017 direction accuracy, highest (%)', 50.7, 100 * max(acc), 1, src_e

    # Section 5: Task 4
    src_4 = FINAL + 'task4/task4-analytics.json'
    yield '5', 'Hive counts reconcile with Spark (1 = yes)', 1, int(t4['reconciliation_with_downside_train']['all_match']), 0, src_4
    conf = {c['score_year']: c for c in t4['tables']['confusion']}[2017]
    for who, vals in [('model', (891, 1532, 4124, 17472)), ('baseline', (1017, 1406, 3998, 17598))]:
        for k, printed in zip(('tp', 'fp', 'fn', 'tn'), vals):
            yield '5', '2017 confusion %s %s' % (who, k.upper()), printed, conf[who][k], 0, src_4
    vol = {r['dim1']: r for r in t4['tables']['q1_volatility'] if r['score_year'] == 2017}
    alerts = sum(vol[g]['alerts'] for g in ('low', 'medium', 'high'))
    yield '5', '2017 share of model alerts in high volatility (%)', 98.5, 100 * vol['high']['alerts'] / alerts, 1, src_4
    yield '5', '2017 high-volatility event rate (%)', 34.1, 100 * vol['high']['event_rate'], 1, src_4
    yield '5', '2017 high-volatility baseline precision (%)', 46.0, 100 * vol['high']['base_precision'], 1, src_4

    # Section 6: timings, memory, disk
    cells = timing['cells']
    for key, printed in [('dev_ref', 890), ('dev_alt', 896), ('full_ref', 2086), ('full_alt', 1889)]:
        yield '6', 'median processing seconds, %s' % key, printed, cells[key]['processing_seconds']['median'], 0, TIMING
    yield '6', 'full median streaming seconds, reference', 1272, cells['full_ref']['streaming']['median'], 0, TIMING
    yield '6', 'full median streaming seconds, alternative', 1069, cells['full_alt']['streaming']['median'], 0, TIMING
    saving = 1 - cells['full_alt']['processing_seconds']['median'] / cells['full_ref']['processing_seconds']['median']
    yield '6', 'full processing saving of alternative (%)', 9.5, 100 * saving, 1, TIMING
    ref = [r['processing_seconds'] for r in timing['runs'] if r['profile'] == 'full' and r['config'] == 'ref']
    alt = [r['processing_seconds'] for r in timing['runs'] if r['profile'] == 'full' and r['config'] == 'alt']
    yield '6', 'every full alternative run faster than every reference run (1 = yes)', 1, int(max(alt) < min(ref)), 0, TIMING
    yield '6', 'YARN memory peak on a core node (MB)', 12288, max(res['yarn_peak_used_mb_by_node'].values()), 0, FINAL + 'run.json'
    disk = res['datanode_disk_gib'].values()
    yield '6', 'peak share of core volume used (%)', 9.4, 100 * max(d['peak_total_used'] / d['capacity'] for d in disk), 1, FINAL + 'run.json'
    yield '6', 'minimum free disk per core node (GiB)', 175.9, min(d['min_remaining'] for d in disk), 1, FINAL + 'run.json'
    yield '6', 'reproduction checks passed in all t4 runs (count of 12)', 12, sum(
        1 for r in timing['runs'] if r['task2_checks'] and r['downside_reproduced'] and r['task3b_reproduced']
        and r['task4_reconciled'] and r['all_exit_zero']), 0, TIMING
    yield from added_11_november()


def scoped_evidence(kind, filename):
    """Explicit historical population; missing records are errors, later runs cannot alter it."""
    scope = load('config/report-evidence-scope.json')
    runs = scope[kind]
    if len(runs) != len(set(runs)):
        raise ValueError('Duplicate run IDs in report evidence scope: ' + kind)
    return [load('evidence/project/' + run + '/' + filename) for run in runs]


def added_11_november():
    """Numbers from the Appendix A rerun (R2/) and the scaling series, added on 11 November."""
    sig = load(RERUN + 'downside-significance.json')['years']
    src_s = RERUN + 'downside-significance.json'
    for year in ('2016', '2017'):
        yield '4', '%s model vs chance, permutation p' % year, 0.001, sig[year]['model_vs_chance']['p_value'], 3, src_s
        yield '4', '%s significance stage AP equals recorded (1 = yes)' % year, 1, int(
            abs(sig[year]['model_vs_chance']['observed'] - sig[year]['model_vs_chance']['recorded_mean_weekly_ap']) < 1e-9), 0, src_s
    yield '4', '2017 block sign-flip p, model vs baseline', 0.06, sig['2017']['model_minus_baseline']['p_value_two_sided'], 2, src_s
    yield '4', '2016 block sign-flip p, model vs baseline', 0.09, sig['2016']['model_minus_baseline']['p_value_two_sided'], 2, src_s
    yield '4', '2017 blocks of 8 weeks', 6, sig['2017']['model_minus_baseline']['blocks'], 0, src_s
    yield '4', '2016 blocks of 8 weeks', 7, sig['2016']['model_minus_baseline']['blocks'], 0, src_s

    cal = {c['year']: c for c in load(RERUN + 'task4/task4-analytics.json')['tables']['calibration']}
    src_c = RERUN + 'task4/task4-analytics.json'
    yield '4-5', '2017 probabilities too high (points)', 6.2, 100 * cal[2017]['in_the_large'], 1, src_c
    yield '5', '2017 mean predicted probability (%)', 27.1, 100 * cal[2017]['mean_predicted'], 1, src_c
    yield '5', '2017 realised event rate (%)', 20.9, 100 * cal[2017]['event_rate'], 1, src_c
    yield '5', '2017 lowest decile predicted (%)', 18.9, 100 * cal[2017]['bottom']['predicted'], 1, src_c
    yield '5', '2017 lowest decile realised (%)', 10.0, 100 * cal[2017]['bottom']['realised'], 1, src_c
    yield '5', '2017 realised rate rises at every decile step (of 9)', 9, cal[2017]['rising_steps'], 0, src_c
    yield '5', '2016 mean predicted probability (%)', 30.5, 100 * cal[2016]['mean_predicted'], 1, src_c
    yield '5', '2016 realised event rate (%)', 30.1, 100 * cal[2016]['event_rate'], 1, src_c
    reconciled = sum(1 for record in scoped_evidence('task4_runs', 'reproduction.json')
                     if record.get('task4', {}).get('hive_counts_match_spark_evaluation') is True)
    yield '5', 'runs whose Hive counts matched Spark', 21, reconciled, 0, 'evidence/project/*/reproduction.json'

    sc = load(SCALING)
    fit_t, fit_s = sc['fits']['processing_seconds'], sc['fits']['streaming_seconds']
    yield '6', 'scaling fit, fixed processing seconds', 818, fit_t['fixed_seconds'], 0, SCALING
    yield '6', 'scaling fit, processing seconds per archive', 1.74, fit_t['seconds_per_archive'], 2, SCALING
    yield '6', 'scaling fit R^2, processing', 0.997, fit_t['r_squared'], 3, SCALING
    yield '6', 'scaling fit, Streaming seconds per archive', 1.72, fit_s['seconds_per_archive'], 2, SCALING
    yield '6', 'scaling runs in the fit', 12, fit_t['runs'], 0, SCALING
    worst = max(abs(d['deviation_percent']) for d in sc['linearity']['processing_seconds'].values())
    yield '6', 'intermediate medians within 2% of dev-to-full line (1 = yes)', 1, int(worst < 2), 0, SCALING
    yield '6', 'doubling GDELT (1,462 archives), minutes', 56, (fit_t['fixed_seconds'] + 1462 * fit_t['seconds_per_archive']) / 60, 0, SCALING
    yield '6', 'second-cluster full rerun slower than t4 median (%)', 4.6, sc['cluster_check']['processing_seconds']['difference_percent'], 1, SCALING

    run2 = load(RERUN + 'run.json')
    yield 'B', 'rerun staging seconds', 392, run2['timing']['excluded_seconds'], 0, RERUN + 'run.json'
    yield 'B', 'rerun processing seconds', 2183, run2['timing']['processing_seconds'], 0, RERUN + 'run.json'
    rep = load(RERUN + 'reproduction.json')
    flat = [rep['task2']['checks_all_true'], rep['task2']['study_a_matches_recorded'], rep['task4']['hive_counts_match_spark_evaluation'],
            rep['task3b']['reproduced']] + list(rep['downside'].values())
    yield 'B', 'rerun reproduction checks all true (1 = yes)', 1, int(all(v is True for v in flat)), 0, RERUN + 'reproduction.json'
    nb = load(RERUN + 'QuantKings_Combined_Pipeline_final-full-ref-2.ipynb')
    code = [c for c in nb['cells'] if c['cell_type'] == 'code']
    clean = sum(1 for c in code if c.get('execution_count') is not None
                and not any(o.get('output_type') == 'error' for o in c.get('outputs', [])))
    yield 'B', 'rerun code cells run without error (of 20)', 20, clean, 0, RERUN + 'QuantKings_Combined_Pipeline_final-full-ref-2.ipynb'
    ref = load(FINAL + 'preparation-summary.json')['study_a']
    same = [record['study_a'] == ref for record in scoped_evidence('study_a_runs', 'preparation-summary.json')]
    yield 'A', 'runs with Study A identical to the final run (of 23)', 23, sum(same), 0, 'evidence/project/*/preparation-summary.json'


def run():
    out = []
    for section, claim, printed, value, digits, source in checks():
        ok = round(float(value), digits) == round(float(printed), digits)
        out.append({'section': section, 'claim': claim, 'report': printed, 'recomputed': round(float(value), max(digits, 4)),
                    'match': ok, 'source': source})
    return out


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--write', action='store_true')
    a = p.parse_args()
    rows = run()
    for r in rows:
        print('%s  %-3s %-62s report %-10s recomputed %s' % ('OK  ' if r['match'] else 'FAIL', r['section'], r['claim'],
                                                            r['report'], r['recomputed']))
    bad = [r for r in rows if not r['match']]
    print('\n%d of %d report numbers match the evidence.' % (len(rows) - len(bad), len(rows)))
    if a.write:
        folder = ROOT / 'evidence' / 'project' / 'verification'
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'report-numbers.json').write_text(json.dumps({'checks': rows, 'all_match': not bad}, indent=2))
        lines = ['# Report numbers recomputed from evidence', '',
                 'Generated by `python3 scripts/verify_report_numbers.py --write`. %d of %d match.' % (len(rows) - len(bad), len(rows)),
                 '', '| Section | Claim | Report | Recomputed | Match | Source |', '| --- | --- | ---: | ---: | --- | --- |']
        lines += ['| %s | %s | %s | %s | %s | `%s` |' % (r['section'], r['claim'], r['report'], r['recomputed'],
                                                       'yes' if r['match'] else '**no**', r['source']) for r in rows]
        (folder / 'report-numbers.md').write_text('\n'.join(lines) + '\n')
    sys.exit(1 if bad else 0)


if __name__ == '__main__':
    main()

