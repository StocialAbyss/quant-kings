"""Tests for scripts/pipeline/rolling_recalibration.py.
Run from the repo root: python3 -m unittest tests/test_rolling_recalibration.py -v"""
import importlib.util
import os
import unittest

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    'rr', os.path.join(HERE, '..', 'scripts', 'pipeline', 'rolling_recalibration.py'))
rr = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rr)


def panel(weeks=40, stocks=30, rate_before=.3, rate_after=.1, switch=20, seed=0):
    rng = np.random.default_rng(seed)
    rows = []
    start = pd.Timestamp('2016-01-08')
    for k in range(weeks):
        t = start + pd.Timedelta(weeks=k)
        rate = rate_before if k < switch else rate_after
        for s in range(stocks):
            rows.append({'Name': 'S%02d' % s, 'anchor_date': t, 'label_end_date': t + pd.Timedelta(days=27),
                         'label_complete': True, 'downside_label': float(rng.random() < rate),
                         'risk_score': float(np.clip(.3 + .02 * (s - 15) / 15, .01, .99)), 'alert': s >= 27,
                         'score_year': 2016})
    return pd.DataFrame(rows)


class Shift(unittest.TestCase):
    def test_mean_matching(self):
        p = np.array([.1, .2, .4, .6])
        d = rr.solve_shift(p, .2)
        self.assertAlmostEqual(rr.sigmoid(rr.logit(p) + d).mean(), .2, places=9)

    def test_ranking_preserved(self):
        p = np.array([.05, .3, .31, .9])
        q = rr.sigmoid(rr.logit(p) + rr.solve_shift(p, .1))
        self.assertTrue(np.all(np.argsort(p) == np.argsort(q)))


class Recalibrate(unittest.TestCase):
    def test_uses_only_matured_past_outcomes(self):
        d = panel()
        out, shifts = rr.recalibrate(d)
        for s in shifts:
            t = pd.Timestamp(s['cutoff'])
            used = d[(d.anchor_date >= t - pd.Timedelta(days=364)) & (d.anchor_date < t) & (d.label_end_date < t)]
            self.assertEqual(s['trailing_rows'], len(used))
            self.assertTrue((used.label_end_date < t).all())

    def test_future_labels_cannot_leak(self):
        d = panel()
        changed = d.copy()
        late = changed.anchor_date >= pd.Timestamp('2016-05-20')
        changed.loc[late, 'downside_label'] = 1.0           # rewrite the future only
        a, _ = rr.recalibrate(d)
        b, _ = rr.recalibrate(changed)
        early = d.anchor_date < pd.Timestamp('2016-05-20')
        self.assertTrue(np.allclose(a.loc[early, 'p_recal'], b.loc[early, 'p_recal']))

    def test_minimum_weeks_and_direction(self):
        out, shifts = rr.recalibrate(panel())
        first = [s for s in shifts if s['trailing_weeks'] < rr.MIN_WEEKS]
        self.assertTrue(first and not any(s['applied'] for s in first))
        late = out[out.anchor_date >= pd.Timestamp('2016-08-26')]
        # event rate fell to 10%, so recalibrated probabilities must sit below the original 30%
        self.assertLess(late.p_recal.mean(), late.risk_score.mean())

    def test_ap_unchanged_within_week(self):
        out, _ = rr.recalibrate(panel())
        for _, w in out.groupby('anchor_date'):
            a, b = rr.weekly_ap(w, 'risk_score'), rr.weekly_ap(w, 'p_recal')
            if a is not None:
                self.assertAlmostEqual(a, b, places=12)


class Bootstrap(unittest.TestCase):
    def test_interval_brackets_constant(self):
        lo, hi = rr.block_interval([.01] * 30)
        self.assertAlmostEqual(lo, .01)
        self.assertAlmostEqual(hi, .01)


if __name__ == '__main__':
    unittest.main()
