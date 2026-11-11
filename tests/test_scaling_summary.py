"""Scaling fit: exact recovery of a linear cost, linearity deviation, cluster check, profile guard."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'scripts' / 'pipeline'))
import scaling_summary as sc  # noqa: E402


def write(root, name, archives, streaming, other, status='completed'):
    folder = Path(root) / name
    folder.mkdir()
    (folder / 'run.json').write_text(json.dumps({
        'status': status, 'archive_limit': archives, 'streaming_input_archives': archives,
        'stages': [{'name': 'stage_raw', 'seconds': 300.}, {'name': 'streaming', 'seconds': streaming, 'exit_code': 0},
                   {'name': 'spark_features', 'seconds': other, 'exit_code': 0}],
        'timing': {'processing_seconds': streaming + other}}))


class ScalingTests(unittest.TestCase):
    def test_linear_cost_is_recovered_and_deviation_measured(self):
        with tempfile.TemporaryDirectory() as d:
            for i in (1, 2, 3):
                for prefix, a in [('t4-dev', 42), ('sc-quarter', 183), ('t4-full', 731)]:
                    write(d, '%s-ref-%d' % (prefix, i), a, 30 + 1.7 * a, 800)
                write(d, 'sc-half-ref-%d' % i, 365, 1.1 * (30 + 1.7 * 365), 800)  # 10% above the line
            write(d, 't4-full-alt-1', 731, 600, 800)          # alternative config: ignored
            write(d, 'sc-half-ref-9', 365, 1, 1, 'failed')     # incomplete: ignored
            write(d, 'final-full-ref-1', 731, 9999, 800)          # old cluster: not the check
            write(d, 'final-full-ref-2', 731, 1.05 * (30 + 1.7 * 731), 800)
            runs, checks = sc.load(d)
            out = sc.summarise(runs, checks)
        self.assertEqual(out['sizes'], [42, 183, 365, 731])
        self.assertEqual(out['runs_per_size'], {'42': 3, '183': 3, '365': 3, '731': 3})
        lin = out['linearity']['streaming_seconds']
        self.assertAlmostEqual(lin['183']['deviation_percent'], 0.0, places=9)
        self.assertAlmostEqual(lin['365']['deviation_percent'], 10.0, places=9)
        self.assertAlmostEqual(out['fits']['other_processing_seconds']['seconds_per_archive'], 0.0, places=9)
        self.assertAlmostEqual(out['cluster_check']['streaming_seconds']['difference_percent'], 5.0, places=9)
        self.assertIn('| 365 | 3 |', sc.markdown(out, runs))

    def test_exact_line(self):
        f = sc.fit([42, 42, 731, 731], [30 + 1.7 * 42] * 2 + [30 + 1.7 * 731] * 2)
        self.assertAlmostEqual(f['fixed_seconds'], 30)
        self.assertAlmostEqual(f['seconds_per_archive'], 1.7)
        self.assertAlmostEqual(f['r_squared'], 1.0)

    def test_wrong_profile_for_series_name_stops(self):
        with tempfile.TemporaryDirectory() as d:
            write(d, 'sc-half-ref-1', 183, 300, 800)
            with self.assertRaises(SystemExit):
                sc.load(d)


if __name__ == '__main__':
    unittest.main()
