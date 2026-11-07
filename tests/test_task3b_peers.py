"""Synthetic checks for Task 3B peer formation, peer-relative targets, metrics and permutations."""
from datetime import date, timedelta
import copy
import importlib.util
import json
import math
from pathlib import Path
import random
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'task3b'))
import peer_common as pc  # noqa: E402

PLAN = json.loads((ROOT / 'config' / 'task3b-peer-plan.json').read_text())


def two_cluster_returns(sessions=60, seed=7):
    rng = random.Random(seed)
    out = {n: {} for n in ['A1', 'A2', 'A3', 'B1', 'B2', 'B3']}
    for s in range(2, sessions + 2):
        fa, fb = rng.gauss(0, .02), rng.gauss(0, .02)
        for n in out:
            out[n][s] = (fa if n[0] == 'A' else fb) + rng.gauss(0, .005)
    return out


class PlanAndStatisticsTests(unittest.TestCase):
    def test_plan_is_valid_and_rejects_unproduced_features(self):
        pc.validate_plan(PLAN)
        self.assertEqual(len(pc.candidate_ids(PLAN)), 9)
        bad = copy.deepcopy(PLAN)
        bad['model_features'].append('future_return')
        with self.assertRaises(ValueError):
            pc.validate_plan(bad)
        bad = copy.deepcopy(PLAN)
        bad['reference_rule'] = 'ridge_010'
        with self.assertRaises(ValueError):
            pc.validate_plan(bad)

    def test_permutation_p_value_uses_plus_one_and_counts_ties(self):
        self.assertAlmostEqual(pc.permutation_p(.5, [0.] * 99), 1 / 100)
        self.assertAlmostEqual(pc.permutation_p(.5, [.5] + [0.] * 98), 2 / 100)
        self.assertIsNone(pc.permutation_p(None, [0.]))
        self.assertAlmostEqual(pc.permutation_p(.1, [None, .2, 0.]), 2 / 3)

    def test_max_statistic_p_value_is_never_smaller(self):
        rng = random.Random(1)
        ids = ['a', 'b', 'c']
        nulls = [{m + '_' + i: rng.gauss(0, .02) for i in ids for m in pc.METRICS} for _ in range(199)]
        observed = {i: {'mean_weekly_' + m: .03 for m in pc.METRICS} for i in ids}
        report = pc.permutation_report(observed, nulls, ids, 'a')
        self.assertGreaterEqual(report['max_over_candidates_ic']['p_value'], report['candidates']['a']['ic']['p_value'])
        self.assertEqual(report['replicates'], 199)

    def test_equal_week_summary_counts_undefined_weeks(self):
        rows = [{'anchor_date': date(2016, 1, 8), 'rows': 100, 'ic_x': .2, 'spread_x': .01, 'half_accuracy_x': .6},
                {'anchor_date': date(2016, 1, 15), 'rows': 2, 'ic_x': None, 'spread_x': -.01, 'half_accuracy_x': .5}]
        s = pc.summarize_weekly(rows, ['x'])['x']
        self.assertEqual((s['weeks'], s['valid_ic_weeks'], s['rows']), (2, 1, 102))
        self.assertAlmostEqual(s['mean_weekly_ic'], .2)
        self.assertAlmostEqual(s['mean_weekly_spread'], 0.)

    def test_selection_prefers_ic_then_spread_and_rejects_missing_weeks(self):
        def m(ic, spread, valid=52):
            return {'mean_weekly_ic': ic, 'mean_weekly_spread': spread, 'weeks': 52, 'valid_ic_weeks': valid}
        self.assertLess(pc.selection_key('b', m(.03, .0)), pc.selection_key('a', m(.02, .9)))
        self.assertLess(pc.selection_key('b', m(.03, .2)), pc.selection_key('a', m(.03, .1)))
        with self.assertRaises(ValueError):
            pc.selection_key('a', m(.03, .1, valid=51))

    def test_bootstrap_matches_task3_implementation(self):
        path = ROOT / 'scripts' / 'task3' / 'common.py'
        if not path.exists():
            self.skipTest('scripts/task3/common.py not present on this branch')
        spec = importlib.util.spec_from_file_location('task3_common_for_check', path)
        task3_common = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(task3_common)
        values = [random.Random(3).gauss(0, 1) * (i % 5) / 10 for i in range(51)]
        self.assertEqual(pc.circular_block_interval(values, 4, 300, 1234),
                         task3_common.circular_block_interval(values, 4, 300, 1234))

    def test_reference_peers_find_their_cluster(self):
        chosen = pc.reference_peers(two_cluster_returns(), k=2, minimum_overlap=40, clip=.25)
        for name, peers in chosen.items():
            self.assertEqual(len(peers), 2)
            self.assertTrue(all(p[0] == name[0] and p != name for p, _ in peers))
        sparse = two_cluster_returns()
        sparse['B3'] = {s: v for s, v in sparse['B3'].items() if s < 20}
        self.assertNotIn('B3', [p for p, _ in pc.reference_peers(sparse, 2, 40, .25)['B1']])

    def test_reference_week_stats(self):
        names = ['a', 'b', 'c', 'd']
        targets = [.03, .01, -.01, -.02]
        perfect = pc.reference_week_stats(names, [4., 3., 2., 1.], targets, .25)
        self.assertAlmostEqual(perfect['ic'], 1.)
        self.assertAlmostEqual(perfect['spread'], .05)
        self.assertAlmostEqual(perfect['half_accuracy'], 1.)
        constant = pc.reference_week_stats(names, [1.] * 4, targets, .25)
        self.assertIsNone(constant['ic'])

    def test_within_week_permutation_logic_is_calibrated(self):
        """Pure-Python version of the Spark design: noise rarely looks significant, signal does."""
        def dataset(rng, signal, weeks=20, stocks=30):
            out = []
            for _ in range(weeks):
                targets = [rng.gauss(0, 1) for _ in range(stocks)]
                scores = [signal * t + rng.gauss(0, 1) for t in targets]
                out.append((scores, targets))
            return out

        def mean_ic(data, permute=None):
            values = []
            for w, (scores, targets) in enumerate(data):
                t = targets if permute is None else permute[w](targets)
                values.append(pc.pearson(pc.average_ranks(scores), pc.average_ranks(t)))
            return sum(values) / len(values)

        def p_value(data, rng, b=99):
            obs = mean_ic(data)
            nulls = []
            for _ in range(b):
                perms = [lambda t, r=random.Random(rng.random()): r.sample(t, len(t)) for _ in data]
                nulls.append(mean_ic(data, perms))
            return pc.permutation_p(obs, nulls)
        rng = random.Random(11)
        noise = [p_value(dataset(rng, 0.), rng) for _ in range(30)]
        self.assertLessEqual(sum(p < .05 for p in noise), 5)
        self.assertAlmostEqual(p_value(dataset(rng, 1.), rng), 1 / 100)


@unittest.skipUnless(importlib.util.find_spec('pyspark'), 'Spark supplied by CI/EMR')
class Task3BSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master('local[2]').appName('Task3BSynthetic')
                     .config('spark.sql.shuffle.partitions', '2').config('spark.sql.session.timeZone', 'UTC')
                     .getOrCreate())
        cls.spark.sparkContext.setLogLevel('ERROR')

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_formation_requires_full_lookback_before_period(self):
        start = date(2013, 2, 8)
        calendar = self.spark.createDataFrame([(start + timedelta(days=i), i + 1) for i in range(200)], ['date', 'session_id'])
        rows = pc.formation_periods(calendar, 'quarter', 60).orderBy('period_start').collect()
        self.assertTrue(all(r.window_first_session_id >= 2 for r in rows))
        self.assertTrue(all(r.formation_session_id - r.window_first_session_id == 60 for r in rows))
        self.assertEqual(rows[0].period_start, date(2013, 7, 1))  # Q2 starts at session 53 < 60 + 2

    def test_spark_peers_match_reference(self):
        returns = two_cluster_returns()
        frame = self.spark.createDataFrame([(n, s, v) for n, d in returns.items() for s, v in d.items()],
                                           ['Name', 'session_id', 'ret'])
        formations = self.spark.createDataFrame([(date(2014, 1, 1), 62, 2)],
                                                ['period_start', 'formation_session_id', 'window_first_session_id'])
        peers = pc.top_peers(pc.pair_correlations(frame, formations, 40, .25), 2).collect()
        expected = pc.reference_peers(returns, 2, 40, .25)
        got = {}
        for r in sorted(peers, key=lambda r: (r.Name, r.peer_rank)):
            got.setdefault(r.Name, []).append((r.peer, r.correlation))
        self.assertEqual(sorted(got), sorted(expected))
        for name in expected:
            self.assertEqual([p for p, _ in got[name]], [p for p, _ in expected[name]])
            for (_, a), (_, b) in zip(got[name], expected[name]):
                self.assertAlmostEqual(a, b, places=10)

    def _weekly(self, rows):
        columns = ['Name', 'anchor_date', 'end_date', 'history_date', 'anchor_session_id', 'end_session_id', 'split',
                   'relative_move_5', 'relative_move_20', 'relative_move_60', 'relative_move_60_skip_5',
                   'log_relative_volume_20', 'daily_range', 'source_log_ratio', 'target', 'extreme_history_flag',
                   'preparation_status']
        d0, d1, h = date(2016, 1, 8), date(2016, 1, 15), date(2016, 1, 7)
        data = [(n, d0, d1, h, 300, 305, 'validation', m5, .0, .0, .0, .1, .02, out, out, 0, status)
                for n, m5, out, status in rows]
        return self.spark.createDataFrame(data, columns)

    def test_peer_relative_target_statuses_and_label_masking(self):
        plan = copy.deepcopy(PLAN)
        plan['peers'].update(peer_count=2, minimum_peers_with_history=2, minimum_peers_with_outcome=2)
        weekly = self._weekly([('A', .05, .03, 'accepted'), ('B', .01, .01, 'accepted'),
                               ('C', .03, None, 'unavailable_target'), ('D', .0, .02, 'history_warmup_gap_or_missing')])
        peers = self.spark.createDataFrame(
            [(date(2016, 1, 1), 'A', 'B', .9), (date(2016, 1, 1), 'A', 'C', .8),
             (date(2016, 1, 1), 'B', 'A', .9), (date(2016, 1, 1), 'B', 'D', .7),
             (date(2016, 1, 1), 'C', 'A', .8), (date(2016, 1, 1), 'C', 'B', .6)],
            ['period_start', 'Name', 'peer', 'correlation'])
        formations = self.spark.createDataFrame([(date(2016, 1, 1), 290)], ['period_start', 'formation_session_id'])
        out = {r.Name: r for r in pc.peer_relative_frame(weekly, peers, formations, plan).collect()}
        # A: both peers have history, but C has no outcome -> forecast-only, no label.
        self.assertTrue(out['A'].forecast_eligible)
        self.assertFalse(out['A'].labelled)
        self.assertEqual(out['A'].peer_status, 'insufficient_peer_outcomes')
        self.assertIsNone(out['A'].peer_target)
        self.assertAlmostEqual(out['A'].peer_move_5, .05 - (.01 + .03) / 2)
        # B: peer D lacks history -> not forecast-eligible.
        self.assertEqual(out['B'].peer_status, 'insufficient_peer_history')
        self.assertFalse(out['B'].forecast_eligible)
        # C keeps Task 2's own outcome status; D keeps its warm-up status.
        self.assertEqual(out['C'].peer_status, 'unavailable_target')
        self.assertTrue(out['C'].forecast_eligible)
        self.assertEqual(out['D'].peer_status, 'history_warmup_gap_or_missing')
        plan['peers'].update(minimum_peers_with_outcome=1)
        a = [r for r in pc.peer_relative_frame(weekly, peers, formations, plan).collect() if r.Name == 'A'][0]
        self.assertTrue(a.labelled)
        self.assertAlmostEqual(a.peer_target, .03 - .01)
        self.assertEqual(a.label, 1.)

    def _scored(self, weeks=6, stocks=25, signal=1., seed=5):
        rng = random.Random(seed)
        rows = []
        for w in range(weeks):
            d = date(2016, 1, 8) + timedelta(days=7 * w)
            for s in range(stocks):
                t = rng.gauss(0, .02)
                rows.append(('S%02d' % s, d, t, signal * t + rng.gauss(0, .01), rng.gauss(0, 1)))
        return self.spark.createDataFrame(rows, ['Name', 'anchor_date', 'peer_target', 's_good', 's_noise']), rows

    def test_weekly_aggregate_matches_reference(self):
        frame, rows = self._scored()
        weekly = {r.anchor_date: r for r in pc.weekly_aggregate(pc.ranked(frame, ['good', 'noise'], .1),
                                                                  ['good', 'noise'], ['anchor_date']).collect()}
        for d in weekly:
            week = [r for r in rows if r[1] == d]
            names, targets = [r[0] for r in week], [r[2] for r in week]
            for i, col in (('good', 3), ('noise', 4)):
                ref = pc.reference_week_stats(names, [r[col] for r in week], targets, .1)
                for m in pc.METRICS:
                    self.assertAlmostEqual(getattr(weekly[d], m + '_' + i), ref[m], places=10)

    def test_permutation_null_is_reproducible_and_separates_signal(self):
        frame, _ = self._scored()
        r = pc.ranked(frame, ['good', 'noise'], .1).cache()
        a = pc.permutation_null(self.spark, r, ['good', 'noise'], 50, 99)
        b = pc.permutation_null(self.spark, r.repartition(3), ['good', 'noise'], 50, 99)
        self.assertEqual([round(x['ic_good'], 12) for x in a], [round(x['ic_good'], 12) for x in b])
        observed = pc.summarize_weekly(pc.weekly_aggregate(r, ['good', 'noise'], ['anchor_date']).collect(),
                                       ['good', 'noise'])
        report = pc.permutation_report(observed, a, ['good', 'noise'], 'good')
        self.assertAlmostEqual(report['candidates']['good']['ic']['p_value'], 1 / 51)
        self.assertLess(abs(report['candidates']['good']['ic']['null_mean']), .1)
        self.assertGreater(len({round(x['ic_noise'], 12) for x in a}), 40)

    def test_models_score_and_reload_identically(self):
        from pyspark.ml import PipelineModel
        rng = random.Random(2)
        rows = []
        for i in range(120):
            x = [rng.gauss(0, 1) for _ in PLAN['model_features']]
            t = .01 * x[0] + rng.gauss(0, .01)
            rows.append(tuple(x) + (t, float(t > 0), 'S%03d' % i, date(2015, 1, 2)))
        frame = self.spark.createDataFrame(rows, PLAN['model_features'] + ['peer_target', 'label', 'Name', 'anchor_date'])
        for spec in PLAN['learned'][::2]:
            model = pc.estimator(PLAN, spec).fit(frame)
            scored = pc.add_model_score(model, frame, spec)
            self.assertNotIn('features', scored.columns)
            with tempfile.TemporaryDirectory() as directory:
                path = (Path(directory) / spec['id']).as_uri()
                model.write().save(path)
                again = pc.add_model_score(PipelineModel.load(path), frame, spec)
                a = {r.Name: r['s_' + spec['id']] for r in scored.collect()}
                b = {r.Name: r['s_' + spec['id']] for r in again.collect()}
                self.assertEqual(a.keys(), b.keys())
                self.assertLess(max(abs(a[k] - b[k]) for k in a), 1e-12)
                self.assertTrue(all(math.isfinite(v) for v in a.values()))


if __name__ == '__main__':
    unittest.main()
