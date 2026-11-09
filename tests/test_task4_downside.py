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


def cell(question, year, dim1, dim2, rows, events, alerts, alert_events, weeks=10):
    rate = events / rows
    precision = alert_events / alerts if alerts else None
    return {'question': question, 'score_year': year, 'dim1': dim1, 'dim2': dim2, 'weeks': weeks,
            'forecast_rows': rows, 'events': float(events), 'alerts': alerts, 'alert_events': float(alert_events),
            'event_rate': rate, 'alert_share': alerts / rows, 'precision_at_budget': precision,
            'recall_at_budget': alert_events / events if events else None,
            'lift': precision / rate if precision is not None and rate else None, 'mean_risk_score': 0.3}


def synthetic():
    rng = random.Random(7)
    out = []
    for year in dr.YEARS:
        out.append(cell('overall', year, 'all', 'all', 20000, 5000, 2000, 700, 50))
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
        for w in range(1, 4):
            out.append(cell('q1_week', year, '%d-0%d-06' % (year, w), 'all', 480, 120, 48, 0 if w == 2 else 20, 1))
    return out


def to_csv(rows, columns):
    def text(v):
        return '\\N' if v is None else str(v)
    return '\n'.join(','.join(text(r[name]) for name, _ in columns) for r in rows) + '\n'


class SqlTests(unittest.TestCase):
    def test_runs_on_tez_with_run_scoped_inputs(self):
        self.assertIn('SET hive.execution.engine=tez;', SQL)
        self.assertEqual(set(re.findall(r'\$\{hivevar:([a-z_]+)\}', SQL)), {'database', 'downside', 'out'})
        for year in ['2016', '2017']:
            self.assertIn("'${hivevar:downside}/frames/" + year + "'", SQL)
            self.assertIn("'${hivevar:downside}/scores/" + year + "'", SQL)

    def test_rerunnable_and_read_only(self):
        creates = re.findall(r'CREATE (?:EXTERNAL )?TABLE (IF NOT EXISTS )?', SQL)
        self.assertTrue(creates and all(creates), 'every CREATE TABLE must use IF NOT EXISTS')
        self.assertNotRegex(SQL, r'(?i)\bDROP\b|INSERT\s+(OVERWRITE|INTO)\s+TABLE\s+t4_(frames|scores)')
        self.assertNotRegex(SQL, r'(?i)event_features\s*\(|INSERT\s+\w+\s+TABLE\s+event_features')

    def test_cut_points_use_2016_only_and_outcomes_are_realised(self):
        cuts = SQL[SQL.index('INSERT OVERWRITE TABLE t4_cuts'):SQL.index('CREATE TABLE IF NOT EXISTS t4_rows')]
        self.assertEqual(cuts.count('score_year = 2016'), 4)
        self.assertNotIn('2017', cuts)
        self.assertNotIn('downside_label', cuts)
        rows = SQL[SQL.index('INSERT OVERWRITE TABLE t4_rows'):SQL.index('CREATE TABLE IF NOT EXISTS t4_summary')]
        self.assertIn('f.label_complete AND year(f.label_end_date) <= f.score_year', rows)
        self.assertIn('s.alert', rows)   # saved alerts, never re-ranked on realised rows only

    def test_every_reported_question_is_produced(self):
        produced = set(re.findall(r"named_struct\('question', '([a-z0-9_]+)'", SQL))
        self.assertEqual(produced, {'overall', 'q1_quarter', 'q1_volatility', 'q1_quarter_volatility', 'q1_week',
                                    'q2_volume', 'q2_volume_volatility', 'q3_tone', 'q3_intensity', 'q3_tone_volatility'})
        self.assertTrue(set(dr.tables(synthetic())) <= produced)
        summary_cols = re.search(r'CREATE TABLE IF NOT EXISTS t4_summary \((.*?)\) STORED', SQL, re.S).group(1)
        names = [c.split()[0] for c in summary_cols.replace('\n', ' ').split(',')]
        self.assertEqual(names, [n for n, _ in dr.SUMMARY_COLUMNS])
        cut_cols = re.search(r'CREATE TABLE IF NOT EXISTS t4_cuts \((.*?)\)\s*STORED', SQL, re.S).group(1)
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

    def test_reconciliation(self):
        train = {'results': [{'id': 'S0_risk_only', 'year': y, 'fraction': 0.1,
                              'metrics': {'rows': 20000, 'events': 5000, 'alerts': 2000, 'tp': 700, 'weeks': 50}}
                             for y in dr.YEARS] +
                            [{'id': 'S0_risk_only', 'year': 2017, 'fraction': 0.15, 'metrics': {}},
                             {'id': 'history_frequency', 'year': 2017, 'fraction': 0.1, 'metrics': {}}]}
        self.assertTrue(dr.reconcile(synthetic(), train)['all_match'])
        changed = json.loads(json.dumps(train))
        changed['results'][1]['metrics']['tp'] = 701
        r = dr.reconcile(synthetic(), changed)
        self.assertFalse(r['all_match'])
        self.assertTrue(r['2016']['matches'])
        self.assertFalse(dr.reconcile([s for s in synthetic() if s['score_year'] == 2016], train)['all_match'])

    def test_findings_quote_the_table(self):
        f = dr.findings(synthetic())
        for key in ['overall_2017', 'q1_quarters_2017', 'q1_volatility_2017', 'q2_volume_2017',
                    'q2_within_volatility_2017', 'q3_tone_2017', 'q3_coverage_2017']:
            self.assertIn(key, f)
        self.assertIn('35.0%', f['overall_2017'])          # 700 / 2000
        self.assertIn('25.0%', f['overall_2017'])          # 5000 / 20000
        self.assertIn('15000 of 20000', f['q3_coverage_2016'])
        self.assertNotIn('missing', f['q1_volatility_2016'])

    @unittest.skipUnless(importlib.util.find_spec('matplotlib') and importlib.util.find_spec('numpy'), 'matplotlib')
    def test_main_writes_json_and_charts(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            (tmp / 'summary.csv').write_text(to_csv(synthetic(), dr.SUMMARY_COLUMNS))
            (tmp / 'cuts.csv').write_text('sigma_20,100,0.01,0.02,\\N,\\N\ntone_7,52,-2.1,-1.8,\\N,\\N\n')
            train = {'results': [{'id': 'S0_risk_only', 'year': y, 'fraction': 0.1,
                                  'metrics': {'rows': 20000, 'events': 5000, 'alerts': 2000, 'tp': 700, 'weeks': 50}}
                                 for y in dr.YEARS]}
            (tmp / 'train.json').write_text(json.dumps(train))
            sys.argv = ['x', '--summary', str(tmp / 'summary.csv'), '--cuts', str(tmp / 'cuts.csv'),
                        '--downside-train', str(tmp / 'train.json'), '--out-dir', str(tmp / 'out')]
            dr.main()
            result = json.loads((tmp / 'out' / 'task4-analytics.json').read_text())
            self.assertTrue(result['reconciliation_with_downside_train']['all_match'])
            self.assertEqual(result['figures']['charts'], ['task4-q1-reliability', 'task4-q1-weekly',
                                                           'task4-q2-volume', 'task4-q3-news'])
            for name in result['figures']['charts']:
                self.assertGreater((tmp / 'out' / (name + '.png')).stat().st_size, 10000)
            # A run whose counts disagree must stop the pipeline.
            train['results'][0]['metrics']['rows'] = 1
            (tmp / 'train.json').write_text(json.dumps(train))
            with self.assertRaises(SystemExit):
                dr.main()


if __name__ == '__main__':
    unittest.main()
