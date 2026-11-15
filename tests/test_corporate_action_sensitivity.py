"""Tests for scripts/pipeline/corporate_action_sensitivity.py.
Run from the repo root: python3 -m unittest tests/test_corporate_action_sensitivity.py -v"""
import importlib.util
import math
import os
import random
import unittest

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location(
    'cas', os.path.join(HERE, '..', 'scripts', 'pipeline', 'corporate_action_sensitivity.py'))
cas = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cas)


def brute_ap(scores, labels):
    """AP by definition, with tied scores treated as one block (tie-aware)."""
    total = sum(labels)
    ap = 0.0
    for s in sorted(set(scores), reverse=True):
        block = [l for x, l in zip(scores, labels) if x == s]
        above = [l for x, l in zip(scores, labels) if x >= s]
        ap += (sum(block) / total) * (sum(above) / len(above))
    return ap


class WeeklyAP(unittest.TestCase):
    def test_matches_definition_with_ties(self):
        rng = random.Random(7)
        for _ in range(200):
            n = rng.randint(2, 40)
            scores = [rng.choice([0.1, 0.2, 0.3, 0.4, rng.random()]) for _ in range(n)]
            labels = [rng.randint(0, 1) for _ in range(n)]
            if sum(labels) == 0:
                continue
            w = pd.DataFrame({'risk_score': scores, 'downside_label': labels})
            self.assertAlmostEqual(cas.weekly_ap(w), brute_ap(scores, labels), places=12)

    def test_no_events_gives_none(self):
        w = pd.DataFrame({'risk_score': [0.1, 0.2], 'downside_label': [0, 0]})
        self.assertIsNone(cas.weekly_ap(w))

    def test_missing_scores_rank_last(self):
        w = pd.DataFrame({'risk_score': [None, 0.5], 'downside_label': [1, 0]})
        self.assertAlmostEqual(cas.weekly_ap(w), 0.5)


class Touches(unittest.TestCase):
    def setUp(self):
        days = pd.bdate_range('2017-01-02', periods=60)
        self.positions = {('X', d): i for i, d in enumerate(days)}
        self.days = days
        self.frame = pd.DataFrame({
            'Name': ['X'] * 3,
            'anchor_date': [days[25], days[30], days[50]],
            'history_date': [days[24], days[29], days[49]],
            'label_end_date': [days[44], days[49], days[59]]})

    def test_outcome_and_feature_windows(self):
        event = [{'Name': 'X', 'event_date': self.days[40], 'category': 'SPIN_OFF'}]
        flag, detail = cas.touches(self.frame, event, self.positions)
        # rows 0 and 1: event inside (anchor, label_end]; row 2: event inside history window [30, 49]
        self.assertEqual(flag.tolist(), [True, True, True])
        self.assertEqual(detail[0]['outcome_window_rows'], 2)
        self.assertEqual(detail[0]['feature_window_rows'], 1)

    def test_event_on_anchor_day_is_not_an_outcome_hit(self):
        # The entry open is already after the overnight jump, so no fake loss.
        event = [{'Name': 'X', 'event_date': self.days[25], 'category': 'SPIN_OFF'}]
        flag, detail = cas.touches(self.frame.iloc[[0]], event, self.positions)
        self.assertEqual(detail, [])
        self.assertFalse(flag.iloc[0])

    def test_feature_window_is_twenty_sessions(self):
        f = self.frame.iloc[[2]]                        # history at position 49
        for pos, expected in ((30, True), (29, False), (49, True)):
            event = [{'Name': 'X', 'event_date': self.days[pos], 'category': 'BAD_BAR'}]
            flag, _ = cas.touches(f, event, self.positions)
            self.assertEqual(bool(flag.iloc[0]), expected, pos)


class Evaluate(unittest.TestCase):
    def test_counts_and_brier(self):
        rows = pd.DataFrame({'anchor_date': ['a', 'a', 'b', 'b'], 'risk_score': [.9, .1, .8, .2],
                             'probability_event': [.9, .1, .8, .2], 'alert': [True, False, True, False],
                             'downside_label': [1, 0, 0, 1]})
        m = cas.evaluate(rows)
        self.assertEqual((m['rows'], m['events'], m['alerts'], m['tp']), (4, 2, 2, 1))
        self.assertAlmostEqual(m['precision_at_alert_budget'], .5)
        self.assertAlmostEqual(m['mean_weekly_ap'], (1.0 + 0.5) / 2)
        self.assertAlmostEqual(m['brier'], ((.01 + .01) / 2 + (.64 + .64) / 2) / 2)


if __name__ == '__main__':
    unittest.main()
