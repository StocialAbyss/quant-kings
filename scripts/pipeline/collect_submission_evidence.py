"""Collect the selected run and historical benchmarks using the authenticated AWS CLI."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import zipfile

from execution_evidence import query_index, verify_query_index
from portable_inputs import checkpoint_files, require_bucket

ROOT = Path(__file__).resolve().parents[2]
REQUIRED_LOGS = ['streaming', 'hive_events', 'spark_features', 'downside_train', 'downside_reload',
                 'task3b_prepare', 'task3b_train', 'task3b_evaluate', 'hive_task3b',
                 'task4_analytics', 'task4_report']


def selected_runs(discovered, selected):
    if not re.fullmatch(r'[a-z0-9][a-z0-9-]{2,40}', selected):
        raise ValueError('Invalid selected run ID')
    historical = [name for name in discovered if re.fullmatch(r'(t4|final|sc|fresh)-[a-z0-9-]+', name)]
    return list(dict.fromkeys([selected, 'combined-dev-01', 'combined-full-01', *sorted(historical),
                               'timing-summary-t4', 'timing-summary-final']))


def check_selected(root, selected, model_paths):
    root = Path(root)
    evidence = root / 'evidence/project' / selected
    required = ['run.json', 'reproduction.json', 'downside-reload.json',
                'integrity-summary.json', 'preparation-summary.json',
                'task3b/selection.json', 'task3b/evaluation.json', 'task4/task4-analytics.json',
                'QuantKings_Combined_Pipeline_' + selected + '.ipynb',
                *['logs/' + stage + '.log' for stage in REQUIRED_LOGS]]
    for relative in required:
        if not (evidence / relative).is_file():
            raise FileNotFoundError('Selected run is incomplete: ' + selected + '/' + relative)
    run = json.loads((evidence / 'run.json').read_text())
    if run.get('run_id') != selected or run.get('status') != 'completed':
        raise ValueError('Selected run record is not a completed matching execution')
    if json.loads((evidence / 'reproduction.json').read_text()).get('passed') is not True:
        raise ValueError('Selected run reproduction failed')
    reload = json.loads((evidence / 'downside-reload.json').read_text())
    if reload.get('fit_called') is not False or not reload.get('reload') or not all(
            check.get('passed') is True for check in reload['reload'].values()):
        raise ValueError('Selected run lacks successful reload without fitting')
    for relative in model_paths:
        checkpoint_files(root / relative)
    return evidence


def verify_archive(path):
    with zipfile.ZipFile(path) as archive:
        manifest = json.loads(archive.read('COLLECTION-MANIFEST.json'))
        if archive.testzip() is not None:
            raise ValueError('Collected archive failed CRC verification')
        expected = {entry['path'] for entry in manifest['files']} | {'COLLECTION-MANIFEST.json'}
        if set(archive.namelist()) != expected or len(archive.namelist()) != len(expected):
            raise ValueError('Collected archive inventory differs from its manifest')
        for entry in manifest['files']:
            data = archive.read(entry['path'])
            if len(data) != entry['bytes'] or hashlib.sha256(data).hexdigest() != entry['sha256']:
                raise ValueError('Collected archive hash differs: ' + entry['path'])
        return manifest


def collect(bucket, region, selected, spec, output, aws=None):
    require_bucket(bucket)
    if aws is None:
        def aws(arguments):
            result = subprocess.run(['aws', '--region', region, *arguments], check=True,
                                    stdout=subprocess.PIPE, text=True)
            return result.stdout
    listing = aws(['s3', 'ls', 's3://' + bucket + '/evidence/project/'])
    discovered = [line.split()[-1].rstrip('/') for line in listing.splitlines()
                  if line.strip().startswith('PRE ')]
    runs = selected_runs(discovered, selected)
    output = Path(output).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='qk-evidence-') as folder:
        root = Path(folder)
        for run in runs:
            aws(['s3', 'sync', '--only-show-errors', 's3://' + bucket + '/evidence/project/' + run,
                 str(root / 'evidence/project' / run)])
        for group in ['downside', 'task3b']:
            aws(['s3', 'sync', '--only-show-errors',
                 's3://' + bucket + '/outputs/project/' + selected + '/' + group + '/models',
                 str(root / 'models' / group)])
        evidence = check_selected(root, selected, spec['models'])
        index = evidence / 'hive-query-index.json'
        if index.exists():
            verify_query_index(json.loads(index.read_text()), evidence)
        else:
            index.write_text(json.dumps(query_index(evidence / 'logs', evidence / 'run.json'), indent=2) + '\n')
        files = []
        for path in sorted(root.rglob('*')):
            if path.is_file():
                content = path.read_bytes()
                files.append({'path': path.relative_to(root).as_posix(), 'bytes': len(content),
                              'sha256': hashlib.sha256(content).hexdigest()})
        manifest = {'model_run': selected, 'bucket': bucket, 'collected_utc': datetime.now(timezone.utc).isoformat(),
                    'execution_performed': False, 'runs': runs, 'files': files}
        with zipfile.ZipFile(output, 'w', compression=zipfile.ZIP_DEFLATED) as archive:
            for entry in files:
                archive.write(root / entry['path'], entry['path'])
            archive.writestr('COLLECTION-MANIFEST.json', json.dumps(manifest, indent=2) + '\n')
    verify_archive(output)
    aws(['s3', 'cp', '--only-show-errors', '--sse', 'AES256', str(output),
         's3://' + bucket + '/submission/qk-evidence-bundle.zip'])
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('run_id', nargs='?', help='Defaults to config/submission.json executed_run')
    parser.add_argument('--bucket', default=os.environ.get('QK_BUCKET'))
    parser.add_argument('--region', default=os.environ.get('QK_REGION', 'ap-southeast-2'))
    parser.add_argument('--out', type=Path, default=Path.home() / 'qk-evidence-bundle.zip')
    args = parser.parse_args()
    spec = json.loads((ROOT / 'config/submission.json').read_text())
    result = collect(args.bucket, args.region, args.run_id or spec['executed_run'], spec, args.out)
    print(json.dumps({key: value for key, value in result.items() if key != 'files'}, indent=2))
    print('Verified archive:', args.out)


if __name__ == '__main__':
    main()
