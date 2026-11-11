"""Task 4 (downside watchlist analytics): Hive SQL structure and the report step on synthetic aggregates."""
import importlib.util
import json
from pathlib import Path
import random
import re
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'task4'))
import downside_report as dr  # noqa: E402

SQL = (ROOT / 'sql' / '05_task4_downside.sql').read_text()


def cell(question, year, dim1, dim2, rows, events, alerts, alert_events, weeks=10, base_events=None):
    rate = events / rows
    precision = alert_events / alerts if alerts else None
    base_events = alert_events - 1 if base_events is None and alert_events else (base_events or 0)
    base_precision = base_events / alerts if alerts else None
    return {'question': question, 'score_year': year, 'dim1': dim1, 'dim2': dim2, 'weeks': weeks,
            'forecast_rows': rows, 'events': float(events), 'alerts': alerts, 'alert_events': float(alert_events),
            'event_rate': rate, 'alert_share': alerts / rows, 'precision_at_budget': precision,
            'recall_at_budget': alert_events / events if events else None,
            'lift': precision / rate if precision is not None and rate else None, 'mean_risk_score': 0.3,
            'base_alerts': alerts, 'base_alert_events': float(base_events), 'base_precision': base_precision,
            'base_lift': base_precision / rate if base_precision is not None and rate else None}


def synthetic():
    rng = random.Random(7)
    out = []
    for year in dr.YEARS:
        out.append(cell('overall', year, 'all', 'all', 20000, 5000, 2000, 700, 50, base_events=760))
        for q in dr.ORDER['q1_quarter']:
            out.append(cell('q1_quarter', year, q, 'all', 5000, 1250, 500, rng.randint(120, 220)))
        for g in dr.ORDER['q1_volatility'] + ['missing']:
            out.append(cell('q1_volatility', year, g, 'all', 6000, 1500, 600, rng.randint(150, 260)))
            for v in dr.ORDER['q2_volume']:
                out.append(cell('q2_volume_volatility', year, v, g, 1200, rng.randint(200, 400), 100, 30))
        for v in dr.ORDER['q2_volume']:
            out.append(cell('q2_volume', year, v, 'all', 4000, rng.randint(800, 1300), 400, 140))
        for t in dr.ORDER['q3_tone'] + ['no_coverage']:
            out.append(cell('q3_tone', year, t, 'all', 5000, 1300, 500, 160, 17))
        for t in dr.ORDER['q3_intensity'] + ['no_coverage']:
            out.append(cell('q3_intensity', year, t, 'all', 5000, 1300, 500, 160, 17))
        for d in range(1, 11):  # calibrated in 2016; over-predicts by 2 pts in 2017
            c = cell('q1_calibration', year, 'D%02d' % d, 'all', 2000, 100 * d, 200, 20 * d)
            c['mean_risk_score'] = 0.05 * d + (0.02 if year == 2017 else 0.0)
            out.append(c)
        for w in range(1, 4):
            out.append(cell('q1_week', year, '%d-0%d-06' % (year, w), 'all', 480, 120, 48, 0 if w == 2 else 20, 1))
    return out


def to_csv(rows, columns):
    def text(v):
        return '\\N' if v is None else str(v)
    return '\n'.join(','.join(text(r[name]) for name, _ in columns) for r in rows) + '\n'



def _plotting():
    try:
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot  # noqa: F401
        return True
    except Exception:  # present on disk but not importable counts as absent
        return False


PLOTTING = _plotting()

class SqlTests(unittest.TestCase):
    def test_runs_on_tez_with_run_scoped_inputs(self):
        self.assertIn('SET hive.execution.engine=tez;', SQL)
        self.assertEqual(set(re.findall(r'\$\{hivevar:([a-z_]+)\}', SQL)), {'database', 'downside', 'out'})
        for year in ['2016', '2017']:
            self.assertIn("'${hivevar:downside}/frames/" + year + "'", SQL)
            self.assertIn("'${hivevar:downside}/scores/" + year + "'", SQL)

    def test_rerunnable_and_read_only(self):
        external = re.findall(r'CREATE EXTERNAL TABLE (IF NOT EXISTS )?(\w+)', SQL)
        self.assertEqual({t for _, t in external}, {'t4_frames', 't4_scores', 't4_baseline'})
        self.assertTrue(all(flag for flag, _ in external))
        managed = re.findall(r'CREATE TABLE (\w+)', SQL)
        dropped = re.findall(r'DROP TABLE IF EXISTS (\w+);', SQL)
        self.assertEqual(sorted(managed), sorted(dropped))   # derived tables are rebuilt on every run
        for name in dropped:
            self.assertLess(SQL.index('DROP TABLE IF EXISTS ' + name), SQL.index('CREATE TABLE ' + name))
        self.assertTrue(set(dropped).isdisjoint({'t4_frames', 't4_scores', 't4_baseline', 'event_features'}))
        self.assertNotRegex(SQL, r'(?i)INSERT\s+(OVERWRITE|INTO)\s+TABLE\s+t4_(frames|scores|baseline)')
        self.assertNotRegex(SQL, r'(?i)event_features\s*\(|INSERT\s+\w+\s+TABLE\s+event_features')

    def test_cut_points_use_2016_only_and_outcomes_are_realised(self):
        cuts = SQL[SQL.index('INSERT OVERWRITE TABLE t4_cuts'):SQL.index('CREATE TABLE t4_rows')]
        self.assertEqual(cuts.count('score_year = 2016'), 4)
        self.assertNotIn('2017', cuts)
        self.assertNotIn('downside_label', cuts)
        rows = SQL[SQL.index('INSERT OVERWRITE TABLE t4_rows'):SQL.index('CREATE TABLE t4_summary')]
        self.assertIn('f.label_complete AND year(f.label_end_date) <= f.score_year', rows)
        self.assertIn('s.alert', rows)   # saved alerts, never re-ranked on realised rows only
        self.assertIn('b.alert', rows)   # the baseline's saved alerts, same rows and budget
        self.assertNotIn('LEFT JOIN t4_baseline', rows)

    def test_every_reported_question_is_produced(self):
        produced = set(re.findall(r"named_struct\('question', '([a-z0-9_]+)'", SQL))
        self.assertEqual(produced, {'overall', 'q1_quarter', 'q1_volatility', 'q1_quarter_volatility', 'q1_week', 'q1_calibration',
                                    'q2_volume', 'q2_volume_volatility', 'q3_tone', 'q3_intensity', 'q3_tone_volatility'})
        self.assertTrue(set(dr.tables(synthetic())) - {'confusion', 'calibration'} <= produced)
        summary_cols = re.search(r'CREATE TABLE t4_summary \((.*?)\) STORED', SQL, re.S).group(1)
        names = [c.split()[0] for c in summary_cols.replace('\n', ' ').split(',')]
        self.assertEqual(names, [n for n, _ in dr.SUMMARY_COLUMNS])
        cut_cols = re.search(r'CREATE TABLE t4_cuts \((.*?)\)\s*STORED', SQL, re.S).group(1)
        self.assertEqual([c.split()[0] for c in cut_cols.split(',')], [n for n, _ in dr.CUT_COLUMNS])


class ReportTests(unittest.TestCase):
    def test_parse_handles_hive_nulls(self):
        rows = dr.parse(to_csv(synthetic(), dr.SUMMARY_COLUMNS), dr.SUMMARY_COLUMNS)
        self.assertEqual(len(rows), len(synthetic()))
        zero = [r for r in rows if r['question'] == 'q1_week' and r['alert_events'] == 0]
        self.assertTrue(zero and zero[0]['precision_at_budget'] == 0.0)
        nulls = dr.parse('tone_7,0,\\N,\\N,\\N,\\N\n', dr.CUT_COLUMNS)
        self.assertEqual(nulls[0]['c1'], None)
        with self.assertRaises(ValueError):
            dr.parse('a,b\n', dr.CUT_COLUMNS)

    @staticmethod
    def recorded(model_tp=700, base_tp=760):
        out = []
        for y in dr.YEARS:
            out.append({'id': 'S0_risk_only', 'year': y, 'fraction': 0.1,
                        'metrics': {'rows': 20000, 'events': 5000, 'alerts': 2000, 'tp': model_tp, 'weeks': 50}})
            out.append({'id': 'history_frequency', 'year': y, 'fraction': 0.1,
                        'metrics': {'rows': 20000, 'events': 5000, 'alerts': 2000, 'tp': base_tp, 'weeks': 50}})
        out += [{'id': 'S0_risk_only', 'year': 2017, 'fraction': 0.15, 'metrics': {}},
                {'id': 'historical_sigma', 'year': 2017, 'fraction': 0.1, 'metrics': {}}]
        return {'results': out}

    def test_reconciliation_covers_model_and_baseline(self):
        self.assertTrue(dr.reconcile(synthetic(), self.recorded())['all_match'])
        for changed in [self.recorded(model_tp=701), self.recorded(base_tp=761)]:
            r = dr.reconcile(synthetic(), changed)
            self.assertFalse(r['all_match'])
            self.assertFalse(r['2017']['matches'])
        missing = {'results': [x for x in self.recorded()['results'] if x['id'] != 'history_frequency']}
        self.assertFalse(dr.reconcile(synthetic(), missing)['all_match'])
        self.assertFalse(dr.reconcile([s for s in synthetic() if s['score_year'] == 2016], self.recorded())['all_match'])

    def test_confusion_counts_add_up(self):
        o = [r for r in synthetic() if r['question'] == 'overall'][0]
        for prefix in ['', 'base_']:
            c = dr.confusion(o, prefix)
            self.assertEqual(sum(c.values()), o['forecast_rows'])
            self.assertEqual(c['tp'] + c['fn'], o['events'])
            self.assertEqual(c['tp'] + c['fp'], o[prefix + 'alerts'])
        self.assertEqual(dr.confusion(o)['tp'], 700)
        self.assertEqual(dr.confusion(o, 'base_')['tp'], 760)

    def test_findings_quote_the_table(self):
        f = dr.findings(synthetic())
        for key in ['overall_2017', 'q1_quarters_2017', 'q1_volatility_2017', 'q2_volume_2017',
                    'q2_within_volatility_2017', 'q3_tone_2017', 'q3_coverage_2017']:
            self.assertIn(key, f)
        self.assertIn('35.0%', f['overall_2017'])          # 700 / 2000
        self.assertIn('38.0%', f['overall_2017'])          # baseline 760 / 2000
        self.assertIn('baseline TP 760', f['confusion_2017'])
        self.assertIn('25.0%', f['overall_2017'])          # 5000 / 20000
        self.assertIn('15000 of 20000', f['q3_coverage_2016'])
        self.assertNotIn('missing', f['q1_volatility_2016'])
        self.assertIn('calibration in the large +0.0 pts', f['q1_calibration_2016'])
        self.assertIn('calibration in the large +2.0 pts', f['q1_calibration_2017'])
        self.assertIn('rises in 9 of 9 steps', f['q1_calibration_2017'])

    def test_calibration_summary(self):
        c = dr.calibration(synthetic(), 2017)
        self.assertEqual(c['rows'], 20000)
        self.assertAlmostEqual(c['event_rate'], 0.275)                 # 5500 / 20000
        self.assertAlmostEqual(c['weighted_absolute_gap'], 0.02)
        self.assertAlmostEqual(c['top']['realised'], 0.5)
        self.assertIsNone(dr.calibration([r for r in synthetic() if r['dim1'] != 'D05'], 2017))

    def test_deciles_are_deterministic_and_on_realised_rows(self):
        rows = SQL[SQL.index('INSERT OVERWRITE TABLE t4_rows'):SQL.index('CREATE TABLE t4_summary')]
        self.assertIn('NTILE(10) OVER (PARTITION BY f.score_year ORDER BY s.risk_score, f.name, f.anchor_date)', rows)

    @unittest.skipUnless(PLOTTING, 'matplotlib cannot be imported (on EMR it is in /opt/qk-nb, not the system python3)')
    def test_main_writes_json_and_charts(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / 'summary.csv').write_text(to_csv(synthetic(), dr.SUMMARY_COLUMNS))
            (tmp / 'cuts.csv').write_text('sigma_20,100,0.01,0.02,\\N,\\N\ntone_7,52,-2.1,-1.8,\\N,\\N\n')
            train = ReportTests.recorded()
            (tmp / 'train.json').write_text(json.dumps(train))
            sys.argv = ['x', '--summary', str(tmp / 'summary.csv'), '--cuts', str(tmp / 'cuts.csv'),
                        '--downside-train', str(tmp / 'train.json'), '--out-dir', str(tmp / 'out')]
            dr.main()
            result = json.loads((tmp / 'out' / 'task4-analytics.json').read_text())
            self.assertTrue(result['reconciliation_with_downside_train']['all_match'])
            self.assertEqual(result['figures']['charts'], ['task4-q1-reliability', 'task4-q1-confusion',
                                                           'task4-q1-calibration', 'task4-q1-weekly', 'task4-q2-volume',
                                                           'task4-q3-news'])
            self.assertEqual(len(result['tables']['calibration']), 2)
            self.assertEqual(len(result['tables']['confusion']), 2)
            for name in result['figures']['charts']:
                self.assertGreater((tmp / 'out' / (name + '.png')).stat().st_size, 10000)
            # A run whose counts disagree must stop the pipeline.
            train['results'][1]['metrics']['tp'] = 1
            (tmp / 'train.json').write_text(json.dumps(train))
            with self.assertRaises(SystemExit):
                dr.main()


if __name__ == '__main__':
    unittest.main()
