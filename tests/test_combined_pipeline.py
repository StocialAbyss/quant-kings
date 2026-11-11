"""Combined pipeline: notebook structure, stage commands, timing and reproduction comparisons."""
import importlib.util
import json
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts' / 'pipeline'))
sys.path.insert(0, str(ROOT / 'scripts' / 'recovery'))
import project_stages as ps  # noqa: E402
import execute_project as ex  # noqa: E402

NOTEBOOK = json.loads((ROOT / 'notebooks' / 'QuantKings_Combined_Pipeline.ipynb').read_text())


def code_cells(nb):
    return [''.join(c['source']) for c in nb['cells'] if c['cell_type'] == 'code']


class NotebookTests(unittest.TestCase):
    def test_single_parameters_cell_and_injection(self):
        tagged = [c for c in NOTEBOOK['cells'] if 'parameters' in c['metadata'].get('tags', [])]
        self.assertEqual(len(tagged), 1)
        nb = ex.inject(NOTEBOOK, 'combined-full-01', 'full', 'abc123', {'streaming_map_limit': 8})
        source = ''.join(c['source'] for c in nb['cells'] if 'parameters' in c['metadata'].get('tags', []))
        namespace = {}
        exec(source, namespace)
        self.assertEqual((namespace['RUN_ID'], namespace['PROFILE'], namespace['RESOURCES']),
                         ('combined-full-01', 'full', {'streaming_map_limit': 8}))
        self.assertNotIn('quant_kings', NOTEBOOK['metadata'])
        nb = ex.inject(NOTEBOOK, 'combined-full-02', 'full', 'abc', {}, 'evidence/project/combined-full-01/task3b')
        source = ''.join(c['source'] for c in nb['cells'] if 'parameters' in c['metadata'].get('tags', []))
        namespace = {}
        exec(source, namespace)
        self.assertEqual(namespace['TASK3B_REFERENCE'], 'evidence/project/combined-full-01/task3b')

    def test_task3b_training_layout_is_deterministic(self):
        source = (ROOT / 'scripts' / 'task3b' / 'peer_train.py').read_text()
        self.assertNotIn('.repartition(8).', source)
        self.assertEqual(source.count("repartition(8, 'Name').sortWithinPartitions('Name', 'anchor_date')"), 2)

    def test_notebook_calls_every_stage_in_order(self):
        calls = [m for src in code_cells(NOTEBOOK) for m in re.findall(r'run\.([a-z_0-9]+)\(', src)]
        expected = ['environment', 'stage_raw', 'start_processing', 'streaming', 'hive_events', 'spark_features',
                    'downside_train', 'downside_reload', 'downside_significance', 'task3b_prepare', 'task3b_train', 'task3b_evaluate',
                    'hive_task3b', 'task4_analytics', 'task4_report', 'reproduction', 'export', 'finish']
        self.assertEqual(calls, expected)
        for name in calls:
            self.assertTrue(callable(getattr(ps.Run, name)), name)
        timed = [c for c in calls if c in ps.PROCESSING_STAGES]
        self.assertEqual(timed, ps.PROCESSING_STAGES)

    def test_referenced_repository_files_exist(self):
        for path in [ROOT / 'scripts' / 'task2' / 'prepare_features.py', ROOT / 'scripts' / 'task2' / 'gdelt_stream.py',
                     ROOT / 'scripts' / 'task2' / 'verify_staged.py', ROOT / 'sql' / '02_task2_events.sql',
                     ROOT / 'sql' / '04_task3b_peers.sql', ROOT / 'sql' / '05_task4_downside.sql',
                     ROOT / 'scripts' / 'task4' / 'downside_report.py', ROOT / 'config' / 'project.json',
                     ROOT / 'config' / 'downside-test-plan.json', ROOT / 'config' / 'task3b-peer-plan.json',
                     ps.RECORDED['task2_preparation'], *ps.DOWNSIDE_PY_FILES]:
            self.assertTrue(Path(path).exists(), path)


class CommandTests(unittest.TestCase):
    def test_resource_validation(self):
        self.assertEqual(ps.validate_run('combined-dev-01', 'dev', {})['num_executors'], 2)
        self.assertEqual(ps.validate_run('combined-dev-01', 'full', {'streaming_map_limit': 8})['streaming_map_limit'], 8)
        for profile, archives in [('dev', 42), ('quarter', 183), ('half', 365), ('full', 731)]:
            self.assertEqual(ps.PROFILES[profile], archives)
            ps.validate_run('sc-' + profile + '-ref-1', profile, {})
        self.assertNotIn('downside_significance', ps.PROCESSING_STAGES)
        for bad in [('Bad_ID', 'dev', {}), ('combined-dev-01', 'huge', {}), ('combined-dev-01', 'dev', {'gpus': 1}),
                    ('combined-dev-01', 'dev', {'executor_memory': 'lots'})]:
            with self.assertRaises(ValueError):
                ps.validate_run(*bad)

    def test_spark_and_streaming_commands(self):
        r = ps.validate_run('combined-dev-01', 'dev', {'num_executors': 3})
        argv = ps.spark_argv('job.py', ['--x', 1], r, ['a.py', 'b.py'])
        self.assertEqual(argv[argv.index('--num-executors') + 1], '3')
        self.assertEqual(argv[argv.index('--py-files') + 1], 'a.py,b.py')
        self.assertIn('spark.dynamicAllocation.enabled=false', argv)
        self.assertEqual(argv[-3:], ['job.py', '--x', '1'])
        s = ps.streaming_argv('streaming.jar', 'r1', '/root/task2', 8)
        self.assertIn('mapreduce.job.running.map.limit=8', s)
        self.assertIn('mapreduce.input.lineinputformat.linespermap=10', s)
        self.assertEqual(s[s.index('-input') + 1], '/root/task2/archives.txt')
        original = (ROOT / 'scripts' / 'task2' / 'run_pipeline.py').read_text()
        for flag in ['linespermap=10', 'mapreduce.map.memory.mb=2048', 'mapreduce.job.reduces=1', 'NLineInputFormat']:
            self.assertIn(flag, original)

    def test_timing_summary_separates_staging(self):
        stages = [{'name': 'stage-gdelt-archives', 'seconds': 200.}, {'name': 'streaming', 'seconds': 1300.},
                  {'name': 'spark_features', 'seconds': 90.}, {'name': 'export', 'seconds': 40.}]
        t = ps.summarize_stages(stages)
        self.assertAlmostEqual(t['processing_seconds'], 1430.)
        self.assertAlmostEqual(t['excluded_seconds'], 200.)
        self.assertFalse(t['stages'][0]['processing'])

    def test_task3b_reproduction_comparison(self):
        metrics = {'a': {'mean_weekly_ic': .02, 'mean_weekly_spread': .001, 'mean_weekly_half_accuracy': .5}}
        sel = {'selected': 'a', 'validation_order': ['a'], 'validation_metrics': metrics}
        ev = {'test_2017': {'permutation': {'candidates': {'a': {k: {'observed': .01} for k in ['ic', 'spread', 'half_accuracy']}}}}}
        self.assertTrue(ps.compare_task3b(sel, sel, ev, ev)['reproduced'])
        moved = json.loads(json.dumps(ev))
        moved['test_2017']['permutation']['candidates']['a']['ic']['observed'] = .02
        self.assertFalse(ps.compare_task3b(sel, sel, moved, ev)['reproduced'])


@unittest.skipUnless(importlib.util.find_spec('pyspark') and importlib.util.find_spec('numpy'), 'Spark supplied by CI/EMR')
class DownsideComparisonTests(unittest.TestCase):
    def test_compare_to_recorded(self):
        import run_downside_pipeline as rdp
        rec = [{'id': 'S0', 'year': 2017, 'fraction': .1, 'metrics': {'rows': 10, 'mean_weekly_ap': .3, 'brier': None}}]
        self.assertTrue(rdp.compare_to_recorded(json.loads(json.dumps(rec)), rec)['all_equal'])
        changed = json.loads(json.dumps(rec))
        changed[0]['metrics']['mean_weekly_ap'] = .31
        self.assertFalse(rdp.compare_to_recorded(changed, rec)['all_equal'])
        self.assertFalse(rdp.compare_to_recorded(rec + [dict(rec[0], year=2016)], rec)['all_equal'])


if __name__ == '__main__':
    unittest.main()


class DiskSummaryTests(unittest.TestCase):
    def test_peaks_and_minimum_remaining_per_datanode(self):
        sys.path.insert(0, str(ROOT / 'scripts' / 'pipeline'))
        import project_stages as ps
        g = 2 ** 30
        samples = [{'datanodes': [{'host': 'a', 'capacity': 200 * g, 'dfs_used': 30 * g, 'non_dfs_used': 5 * g, 'remaining': 160 * g},
                                  {'host': 'b', 'capacity': 200 * g, 'dfs_used': 31 * g, 'non_dfs_used': 2 * g, 'remaining': 162 * g}]},
                   {'nn_error': 'URLError'},
                   {'datanodes': [{'host': 'a', 'capacity': 200 * g, 'dfs_used': 32 * g, 'non_dfs_used': 9 * g, 'remaining': 154 * g}]}]
        s = ps.disk_summary(samples)
        self.assertEqual(s['a'], {'capacity': 200.0, 'peak_dfs_used': 32.0, 'peak_non_dfs_used': 9.0,
                                  'peak_total_used': 41.0, 'min_remaining': 154.0})
        self.assertEqual(s['b']['min_remaining'], 162.0)
        self.assertEqual(ps.disk_summary([]), {})
