import json
from pathlib import Path
import shutil
import sys
import tempfile
import unittest
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts/pipeline'))
from collect_submission_evidence import collect, selected_runs, verify_archive


class CollectionTests(unittest.TestCase):
    def test_requested_submission_run_included_once(self):
        runs = selected_runs(['submission-current', 't4-full-ref-1', 'submission-current', 'cost-grav-1'],
                             'submission-current')
        self.assertEqual(runs.count('submission-current'), 1)
        self.assertIn('t4-full-ref-1', runs)
        self.assertIn('timing-summary-t4', runs)
        self.assertNotIn('cost-grav-1', runs)
        self.assertIn('other-selected', selected_runs([], 'other-selected'))
        for invalid in ['../escape', 'Bad_ID', '']:
            with self.assertRaises(ValueError):
                selected_runs([], invalid)

    def run_collection(self, output, missing=None, failed=False):
        selected = 'submission-full-20261116-1'
        calls = []

        def aws(args):
            calls.append(args)
            if args[:2] == ['s3', 'ls']:
                return '                           PRE ' + selected + '/\n'
            if args[:2] == ['s3', 'sync']:
                source, target = args[-2], Path(args[-1])
                if source.endswith('/evidence/project/' + selected):
                    shutil.copytree(ROOT / 'evidence/project' / selected, target)
                    if missing:
                        (target / missing).unlink()
                    if failed:
                        (target / 'reproduction.json').write_text('{"passed":false}')
                elif '/outputs/project/' in source:
                    group = 'downside' if '/downside/' in source else 'task3b'
                    shutil.copytree(ROOT / 'models' / group, target)
                return ''
            if args[:2] == ['s3', 'cp']:
                return ''
            raise AssertionError(args)

        spec = json.loads((ROOT / 'config/submission.json').read_text())
        result = collect('test-project-bucket', 'ap-southeast-2', selected, spec, output, aws)
        return result, calls

    def test_archive_contains_selected_evidence_and_matching_models(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / 'evidence.zip'
            result, calls = self.run_collection(output)
            self.assertEqual(result['model_run'], 'submission-full-20261116-1')
            sources = [args[-2] for args in calls if args[:2] == ['s3', 'sync']]
            self.assertEqual(sum(source.endswith('/evidence/project/submission-full-20261116-1')
                                 for source in sources), 1)
            for group in ['downside', 'task3b']:
                self.assertIn('s3://test-project-bucket/outputs/project/submission-full-20261116-1/' + group + '/models', sources)
            with zipfile.ZipFile(output) as archive:
                self.assertIn('evidence/project/submission-full-20261116-1/logs/streaming.log', archive.namelist())
                self.assertIn('evidence/project/submission-full-20261116-1/hive-query-index.json', archive.namelist())
            self.assertEqual(verify_archive(output)['model_run'], result['model_run'])
            self.assertEqual(calls[-1][:2], ['s3', 'cp'])

    def test_missing_notebook_or_log_does_not_publish_archive(self):
        with tempfile.TemporaryDirectory() as folder:
            for missing in ['QuantKings_Combined_Pipeline_submission-full-20261116-1.ipynb', 'logs/hive_events.log']:
                output = Path(folder) / 'evidence.zip'
                with self.assertRaises(FileNotFoundError):
                    self.run_collection(output, missing=missing)
                self.assertFalse(output.exists())

    def test_failed_reproduction_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / 'evidence.zip'
            with self.assertRaises(ValueError):
                self.run_collection(output, failed=True)
            self.assertFalse(output.exists())


if __name__ == '__main__':
    unittest.main()
