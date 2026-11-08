"""Single 2017 downside test: plan, single-use guard, assessment and Spark equivalences."""
from datetime import date, timedelta
import importlib.util
import json
import math
from pathlib import Path
import random
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'recovery'))
import downside_test_rules as rules  # noqa: E402

PLAN = json.loads((ROOT / 'config' / 'downside-test-plan.json').read_text())


class RuleTests(unittest.TestCase):
    def test_plan_is_valid_and_matches_frozen_records(self):
        rules.validate_plan(PLAN)
        decisions = json.loads((ROOT / 'config' / 'downside-decisions-plan.json').read_text())
        self.assertEqual(PLAN['risk_model_uri'], decisions['risk_model_uri'])
        self.assertEqual(PLAN['frozen_prepared_prefix'], decisions['prepared_prefix'])
        self.assertEqual(PLAN['training_through_2015'], [t for t in decisions['training_priors'] if t['year'] == 2016][0])
        self.assertEqual(PLAN['expected_frozen_rows'], decisions['expected_forecast_rows'])

    def test_plan_rejects_other_years_and_missing_inventories(self):
        bad = dict(PLAN, test_year=2016)
        with self.assertRaises(ValueError):
            rules.validate_plan(bad)
        bad = dict(PLAN, input_sets=[s for s in PLAN['input_sets'] if 'cleaned/prices' not in s['prefix']])
        with self.assertRaises(ValueError):
            rules.validate_plan(bad)

    def test_single_use_guard(self):
        own = rules.PREFIX + 'run-a/' + rules.MARKER
        other = rules.PREFIX + 'run-b/' + rules.MARKER
        keys = rules.earlier_test_reads([own, rules.PREFIX + 'run-a/test.json', 'evidence/other/' + rules.MARKER])
        self.assertEqual(keys, [own])
        self.assertTrue(rules.may_start([], 'run-a', False)[0])
        self.assertFalse(rules.may_start([own], 'run-a', False)[0])
        self.assertTrue(rules.may_start([own], 'run-a', True)[0])
        self.assertFalse(rules.may_start([other], 'run-a', True)[0])

    def test_assessment_uses_lower_bounds_only(self):
        result = rules.assess({'global_frequency': {'lower': .01}, 'history_frequency': {'lower': -.002}}, .41, .41)
        self.assertTrue(result['ranking_beats_chance'])
        self.assertFalse(result['beats_stock_history_rule'])
        self.assertTrue(result['equivalent_to_historical_sigma'])
        self.assertFalse(rules.assess({}, .41, .40)['equivalent_to_historical_sigma'])
        self.assertFalse(rules.assess({'global_frequency': {'lower': None}}, None, None)['ranking_beats_chance'])


@unittest.skipUnless(importlib.util.find_spec('pyspark') and importlib.util.find_spec('numpy'), 'Spark supplied by CI/EMR')
class SparkEquivalenceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master('local[2]').appName('DownsideTest')
                     .config('spark.sql.shuffle.partitions', '2').config('spark.sql.session.timeZone', 'UTC').getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def prices_and_audit(self):
        rng = random.Random(4)
        days, d = [], date(2015, 1, 2)
        while len(days) < 420:
            if d.weekday() < 5:
                days.append(d)
            d += timedelta(days=1)
        prices, audit = [], []
        for name in ['AAA', 'BBB', 'CCC']:
            close = 50.
            for sid, day in enumerate(days, start=1):
                opened = close * math.exp(rng.gauss(0, .01))
                close = opened * math.exp(rng.gauss(0, .025))
                prices.append((name, day, sid, opened, close))
                if sid > 80 and day.weekday() == 0:
                    audit.append((name, day, days[sid - 2], 'accepted', rng.gauss(0, .02), rng.gauss(0, .04),
                                  rng.gauss(0, .3), abs(rng.gauss(.02, .005))))
        p = self.spark.createDataFrame(prices, ['Name', 'date', 'session_id', 'open', 'close'])
        a = self.spark.createDataFrame(audit, ['Name', 'anchor_date', 'history_date', 'preparation_status', 'relative_move_5',
                                               'relative_move_20', 'log_relative_volume_20', 'daily_range'])
        return p, a

    def test_extending_prices_leaves_earlier_rows_unchanged(self):
        from pyspark.sql import functions as F
        from downside_features import make_universe, EXPANDED
        prices, audit = self.prices_and_audit()
        short = make_universe(audit.where(F.year('anchor_date') <= 2015), prices.where(F.year('date') <= 2015))
        full = make_universe(audit, prices).where(F.year('anchor_date') <= 2015)
        cols = EXPANDED + ['history_date', 'latest_maturity_date', 'history_event_count_60']
        a = {(r.Name, r.anchor_date): r for r in short.collect()}
        b = {(r.Name, r.anchor_date): r for r in full.collect()}
        self.assertEqual(a.keys(), b.keys())
        for k in a:
            for c in cols:
                self.assertEqual(a[k][c], b[k][c], (k, c))
            if a[k].label_complete and a[k].label_end_date < date(2016, 1, 1):
                self.assertEqual(a[k].downside_label, b[k].downside_label)
        self.assertGreater(sum(1 for k in b if not a[k].label_complete and b[k].label_complete), 0)

    def test_jvm_probability_matches_previous_udf_and_baselines_match(self):
        import run_downside
        import run_downside_test
        from downside_sparse import baseline, pipeline
        rng = random.Random(9)
        rows = [(('S%03d' % i), date(2015, 1, 5), abs(rng.gauss(.02, .01)) + 1e-4, rng.gauss(.3, .1),
                 rng.gauss(0, .05), float(rng.random() < .3), True, False) for i in range(300)]
        frame = self.spark.createDataFrame(rows, ['Name', 'anchor_date', 'sigma_20', 'history_event_frequency_60',
                                                  'raw_move_20', 'downside_label', 'label_complete', 'source_jump_window'])
        model = pipeline(baseline()).fit(frame)
        old = {r.Name: r.risk_score for r in run_downside.score_model(model, frame).collect()}
        new = run_downside_test.score_model(model, frame)
        self.assertNotIn('probability', new.columns)
        self.assertEqual(old, {r.Name: r.risk_score for r in new.collect()})
        for name in ['never_event', 'global_frequency', 'history_frequency', 'historical_sigma', 'recent_loss']:
            x = run_downside.score_baseline(frame, name, .28).select('Name', 'risk_score', 'probability_event').orderBy('Name').collect()
            y = run_downside_test.score_baseline(frame, name, .28).select('Name', 'risk_score', 'probability_event').orderBy('Name').collect()
            self.assertEqual(x, y, name)


if __name__ == '__main__':
    unittest.main()
