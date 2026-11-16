"""Portable references, launch rendering, fixed evidence scope and real ZIP validation."""
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
sys.path.insert(0, str(ROOT / 'scripts/pipeline'))
import build_submission as package
import portable_inputs as inputs
import render_emr_config as emr
import verify_report_numbers as numbers


def put(root, relative, value):
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value))
    return path


def model_fixture(root, relative='models/downside/S0_risk_only'):
    base = root / relative
    put(base, 'metadata/part-00000', {'class': 'org.apache.spark.ml.PipelineModel', 'paramMap': {'stageUids': ['scaler']}})
    put(base, 'stages/0_scaler/metadata/part-00000', {'uid': 'scaler', 'class': 'org.apache.spark.ml.feature.StandardScalerModel'})
    data = base / 'stages/0_scaler/data/part-00000.parquet'
    data.parent.mkdir(parents=True)
    data.write_bytes(b'fixture-only')
    return base, data


class PortableInputTests(unittest.TestCase):
    def test_sec_acquisition_is_derived_from_included_inventory(self):
        spec = importlib.util.spec_from_file_location('sec_acquisition', ROOT / 'scripts/task1/acquire_official_sec_portable.py')
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        manifest = [json.loads(line) for line in (ROOT / 'evidence/task1/raw-manifest.jsonl').read_text().splitlines() if line.strip()]
        rows = module.inventory_records(ROOT / 'data/SEC_Filing_Inventory.csv', manifest)
        self.assertEqual(len(rows), 311)
        self.assertEqual(rows[0]['cik'], '0001495648')
        self.assertEqual(rows[0]['s3_key'], 'raw/raw/sec/filings/1495648/0000939802-13-000012.txt')
        self.assertEqual(len(rows[0]['expected_sha256']), 64)
        with self.assertRaises(ValueError):
            module.inventory_records(ROOT / 'data/SEC_Filing_Inventory.csv', [])

    def test_bucket_must_be_supplied_and_valid(self):
        self.assertEqual(inputs.require_bucket('marker-project-123'), 'marker-project-123')
        for bucket in [None, '', 's3://bucket', 'a..b', '123.45.67.89']:
            with self.assertRaises(ValueError):
                inputs.require_bucket(bucket)

    def test_references_cannot_escape_submission(self):
        with tempfile.TemporaryDirectory() as folder:
            with self.assertRaises(ValueError):
                inputs.repository_path(folder, '../outside.json')

    def test_recorded_reference_is_read_locally_without_s3(self):
        import project_stages as stages
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            put(root, 'evidence/reference.json', {'saved': 123})
            run = stages.Run.__new__(stages.Run)
            class NoRemoteAccess:
                def get_object(self, **kwargs):
                    raise AssertionError('Historical S3 reference access is forbidden')
            run.s3 = NoRemoteAccess()
            with patch.object(stages, 'REPO', root):
                self.assertEqual(run._recorded('evidence/reference.json'), {'saved': 123})

    def test_complete_checkpoint_requires_learned_data(self):
        with tempfile.TemporaryDirectory() as folder:
            base, data = model_fixture(Path(folder))
            self.assertEqual(len(inputs.checkpoint_files(base)), 3)
            data.unlink()
            with self.assertRaises(ValueError):
                inputs.checkpoint_files(base)

    def test_model_uid_mismatch_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            base, _ = model_fixture(Path(folder))
            put(base, 'stages/0_scaler/metadata/part-00000', {'uid': 'changed', 'class': 'org.apache.spark.ml.feature.StandardScalerModel'})
            with self.assertRaises(ValueError):
                inputs.checkpoint_files(base)

    def test_rendered_launch_has_issued_hardware_and_current_bootstrap(self):
        template = json.loads((ROOT / 'config/emr-task1-reference.json').read_text())
        rendered = emr.render(template, 'marker-project-123', 'subnet-abc', 'service-role', 'instance-role')
        self.assertEqual(rendered['AutoTerminationPolicy']['IdleTimeout'], 3600)
        self.assertEqual(rendered['BootstrapActions'][0]['ScriptBootstrapAction']['Path'],
                         's3://marker-project-123/scripts/pipeline/bootstrap.sh')
        groups = rendered['Instances']['InstanceGroups']
        self.assertEqual([(g['InstanceType'], g['InstanceCount']) for g in groups], [('m5.xlarge', 1), ('m5.xlarge', 2)])
        self.assertNotIn('<', json.dumps(rendered))
        self.assertEqual(template['configuration']['Instances']['Ec2SubnetId'], '<subnet-id>')

    def test_later_runs_do_not_change_report_population(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            put(root, 'config/report-evidence-scope.json', {'task4_runs': ['assessed']})
            put(root, 'evidence/project/assessed/reproduction.json', {'passed': True})
            put(root, 'evidence/project/later-cost/reproduction.json', {'passed': False})
            with patch.object(numbers, 'ROOT', root):
                self.assertEqual(numbers.scoped_evidence('task4_runs', 'reproduction.json'), [{'passed': True}])
                (root / 'evidence/project/assessed/reproduction.json').unlink()
                with self.assertRaises(FileNotFoundError):
                    numbers.scoped_evidence('task4_runs', 'reproduction.json')


class PackageTests(unittest.TestCase):
    def test_notebook_errors_or_missing_execution_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            cell = {'cell_type': 'code', 'source': ['print(1)'], 'execution_count': 1, 'outputs': []}
            nb = {'cells': [cell], 'metadata': {'quant_kings': {'source_commit': 'abc'}}}
            path = put(root, 'executed.ipynb', nb)
            self.assertEqual(package.validate_notebook(path, 'abc'), 1)
            cell['execution_count'] = None
            put(root, 'executed.ipynb', nb)
            with self.assertRaises(ValueError):
                package.validate_notebook(path, 'abc')
            cell.update(execution_count=1, outputs=[{'output_type': 'error'}])
            put(root, 'executed.ipynb', nb)
            with self.assertRaises(ValueError):
                package.validate_notebook(path, 'abc')

    def test_raw_inputs_and_runtime_files_are_excluded(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for relative in ['scripts/main.py', 'data/raw/source.csv', '.aws/credentials', 'runs/x/log.txt']:
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('sample')
            self.assertEqual([name for name, _ in package.selected_files(root)], ['scripts/main.py'])

    def test_credentials_and_archives_are_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            path = root / '.env'
            path.write_text('example')
            with self.assertRaises(ValueError):
                list(package.selected_files(root))
            path.unlink()
            (root / 'raw.zip').write_bytes(b'raw')
            with self.assertRaises(ValueError):
                list(package.selected_files(root))

    def test_package_validates_actual_zip_and_names_report_consistently(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder) / 'source'
            root.mkdir()
            model_fixture(root)
            for relative in ['evidence/task1/raw-manifest.jsonl', 'evidence/task2/preparation-summary-20261031.json',
                             'evidence/downside-test/downside-test-20261108/test.json',
                             'evidence/project/final-full-ref-2/downside-train.json',
                             'evidence/project/combined-full-01/task3b/selection.json',
                             'evidence/project/combined-full-01/task3b/evaluation.json']:
                put(root, relative, {})
            put(root, 'executed.ipynb', {'cells': [{'cell_type': 'code', 'execution_count': 1, 'outputs': []}],
                                      'metadata': {'quant_kings': {'source_commit': 'abc'}}})
            put(root, 'evidence/project/example/run.json', {'status': 'completed', 'source_commit': 'abc'})
            put(root, 'evidence/project/example/downside-reload.json', {'fit_called': False, 'reload': {'2017': {'passed': True}}})
            put(root, 'config/submission.json', {'required': [], 'models': ['models/downside/S0_risk_only'],
                'executed_notebook': 'executed.ipynb', 'executed_source_commit': 'abc', 'executed_run': 'example', 'scope': 'fixture'})
            report = Path(folder) / 'FinalReport.pdf'
            report.write_bytes(b'%PDF-fixture')
            out = Path(folder) / 'package.zip'
            result = package.build(root, out, report)
            self.assertTrue(result['report_included'])
            with zipfile.ZipFile(out) as z:
                self.assertIn('report.pdf', z.namelist())
                self.assertIn('PACKAGE-MANIFEST.json', z.namelist())
                self.assertEqual(z.read('report.pdf'), b'%PDF-fixture')
            report.unlink()
            with self.assertRaises(ValueError):
                package.validate(root)
            self.assertFalse(package.validate(root, technical_only=True)['report_included'])


if __name__ == '__main__':
    unittest.main()
