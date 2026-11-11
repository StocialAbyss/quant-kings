"""Permutation tests on saved downside scores: AP definition, null behaviour, determinism."""
from pathlib import Path
import sys
import unittest

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'pipeline'))
import downside_significance as ds  # noqa: E402


def brute_ap(labels, scores):
    """Same definition as downside_metrics.rank_metrics, written with plain loops."""
    groups = sorted(set(scores), reverse=True)
    total = sum(labels)
    if total == 0:
        return None
    ap, cum_p, cum_n = 0.0, 0, 0
    for g in groups:
        members = [y for y, s in zip(labels, scores) if s == g]
        cum_p += sum(members)
        cum_n += len(members)
        ap += (sum(members) / total) * (cum_p / cum_n)
    return ap


class SignificanceTests(unittest.TestCase):
    def test_ap_matches_loop_definition_with_ties(self):
        rng = np.random.default_rng(7)
        for _ in range(200):
            n = int(rng.integers(2, 40))
            scores = list(rng.integers(0, 6, n).astype(float))  # many ties
            labels = list(rng.integers(0, 2, n).astype(float))
            expected = brute_ap(labels, scores)
            got = ds.average_precision(labels, *ds.week_layout(scores))
            if expected is None:
                self.assertIsNone(got)
            else:
                self.assertAlmostEqual(got, expected, places=12)

    def test_constant_score_ap_is_prevalence(self):
        labels = [1, 0, 0, 1, 0]
        self.assertAlmostEqual(ds.average_precision(labels, *ds.week_layout([0.3] * 5)), 0.4)

    def weeks(self, signal, seed=3, n_weeks=30, size=50):
        rng = np.random.default_rng(seed)
        rows = []
        for w in range(n_weeks):
            for i in range(size):
                y = float(rng.random() < 0.3)
                rows.append(('2016-%02d-%02d' % (1 + w // 28, 1 + w % 28), y,
                             signal * y + rng.normal(), rng.normal()))
        return ds.build_weeks(rows)

    def test_informative_scores_reject_and_noise_does_not(self):
        strong = ds.label_permutation(self.weeks(2.0), 'model', 199, 1)
        self.assertEqual(strong['p_value'], 1 / 200)
        self.assertGreater(strong['observed'], strong['null_q99'])
        noise = ds.label_permutation(self.weeks(0.0), 'model', 199, 1)
        self.assertGreater(noise['p_value'], 0.01)

    def test_permutation_is_deterministic(self):
        w = self.weeks(0.5)
        self.assertEqual(ds.label_permutation(w, 'model', 50, 9), ds.label_permutation(w, 'model', 50, 9))

    def test_sign_flip(self):
        self.assertEqual(ds.block_sign_flip([0.0] * 24, 99, 1)['p_value_two_sided'], 1.0)
        shifted = ds.block_sign_flip([0.05 + 0.001 * (i % 3) for i in range(48)], 999, 1)
        # 48 weeks in 8-week blocks = 6 blocks = 64 patterns; a uniform shift reaches the floor 2/64 exactly
        self.assertEqual(shifted['blocks'], 6)
        self.assertAlmostEqual(shifted['p_value_two_sided'], 2 / 64)
        self.assertAlmostEqual(shifted['minimum_attainable_p'], 2 / 64)
        self.assertEqual(ds.block_sign_flip([0.01] * 49, 99, 1)['blocks'], 7)
        mc = ds.block_sign_flip([0.01] * 200, 999, 1, block=8)  # 25 blocks -> Monte Carlo
        self.assertIn('Monte Carlo', mc['method'])
        self.assertAlmostEqual(mc['p_value_two_sided'], 1 / 1000)
        self.assertEqual(ds.block_sign_flip(list(range(-5, 6)), 99, 4), ds.block_sign_flip(list(range(-5, 6)), 99, 4))

    def test_analyse_shapes(self):
        r = ds.analyse(self.weeks(1.0, n_weeks=10), 20, 5)
        self.assertEqual(r['weeks'], 10)
        self.assertEqual(r['rows'], 500)
        self.assertEqual(set(r), {'weeks', 'rows', 'model_vs_chance', 'baseline_vs_chance', 'model_minus_baseline'})


if __name__ == '__main__':
    unittest.main()
