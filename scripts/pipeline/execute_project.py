"""Execute the combined notebook headless on the EMR primary; keep the executed copy even on failure.

python3 scripts/pipeline/execute_project.py --run-id combined-dev-01 --profile dev --source-commit $(git rev-parse HEAD)
python3 scripts/pipeline/execute_project.py --run-id combined-full-01 --profile full --source-commit <hash> \
    --resources '{"streaming_map_limit": 8}'

Writes runs/<run-id>/QuantKings_Combined_Pipeline_<run-id>.ipynb and uploads it to
s3://<bucket>/evidence/project/<run-id>/.
"""
import argparse
import copy
import json
import os
from pathlib import Path
import sys

REPO = Path(__file__).resolve().parents[2]
TEMPLATE = REPO / 'notebooks' / 'QuantKings_Combined_Pipeline.ipynb'


def parameter_source(run_id, profile, source_commit, resources, task3b_reference):
    return ('# Parameters injected by execute_project.py\n'
            'RUN_ID = ' + repr(run_id) + '\n'
            'PROFILE = ' + repr(profile) + '\n'
            'SOURCE_COMMIT = ' + repr(source_commit) + '\n'
            'RESOURCES = ' + repr(resources) + '\n'
            'TASK3B_REFERENCE = ' + repr(task3b_reference) + '\n')


def inject(notebook, run_id, profile, source_commit, resources, task3b_reference='evidence/project/combined-full-01/task3b'):
    """Pure: return a copy with the single tagged parameters cell replaced."""
    nb = copy.deepcopy(notebook)
    tagged = [c for c in nb['cells'] if 'parameters' in c.get('metadata', {}).get('tags', [])]
    if len(tagged) != 1:
        raise ValueError('Template must contain exactly one parameters cell')
    tagged[0]['source'] = parameter_source(run_id, profile, source_commit, resources, task3b_reference)
    nb['metadata']['quant_kings'] = {'run_id': run_id, 'profile': profile, 'source_commit': source_commit,
                                     'resources': resources, 'task3b_reference': task3b_reference}
    return nb


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--bucket', default=os.environ.get('QK_BUCKET'))
    ap.add_argument('--region', default=os.environ.get('QK_REGION', 'ap-southeast-2'))
    ap.add_argument('--run-id', required=True)
    ap.add_argument('--profile', choices=['dev', 'quarter', 'half', 'full'], required=True)
    ap.add_argument('--source-commit', required=True)
    ap.add_argument('--resources', default='{}', help='JSON overrides, e.g. {"streaming_map_limit": 8}')
    ap.add_argument('--timeout', type=int, default=7200, help='Seconds allowed per cell')
    ap.add_argument('--task3b-reference', default='evidence/project/combined-full-01/task3b',
                    help='Repository-relative directory of the committed Task 3B reference records')
    a = ap.parse_args()
    sys.path.insert(0, str(REPO / 'scripts' / 'pipeline'))
    from portable_inputs import require_bucket, check_reference_files
    require_bucket(a.bucket)
    check_reference_files(REPO, a.task3b_reference)
    os.environ['QK_BUCKET'], os.environ['QK_REGION'] = a.bucket, a.region
    import project_stages as ps
    ps.BUCKET, ps.REGION = a.bucket, a.region
    resources = json.loads(a.resources)
    ps.validate_run(a.run_id, a.profile, resources)
    import boto3
    import nbformat
    from nbclient import NotebookClient
    # reads() (unlike from_dict) joins each cell's list-of-lines source into the string nbclient expects.
    nb = nbformat.reads(json.dumps(inject(json.loads(TEMPLATE.read_text()), a.run_id, a.profile, a.source_commit, resources,
                                          a.task3b_reference)), as_version=4)
    out_dir = REPO / 'runs' / a.run_id
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / ('QuantKings_Combined_Pipeline_' + a.run_id + '.ipynb')
    s3 = boto3.client('s3', region_name=ps.REGION)
    failed = None
    try:
        NotebookClient(nb, timeout=a.timeout, kernel_name='python3',
                       resources={'metadata': {'path': str(REPO)}}).execute()
    except Exception as e:  # keep the partially executed notebook as evidence
        failed = e
    finally:
        nbformat.write(nb, str(path))
        s3.upload_file(str(path), ps.BUCKET, 'evidence/project/' + a.run_id + '/' + path.name,
                       ExtraArgs={'ServerSideEncryption': 'AES256', 'ContentType': 'application/x-ipynb+json'})
        print('Executed notebook:', path, 'and s3://' + ps.BUCKET + '/evidence/project/' + a.run_id + '/' + path.name)
    if failed:
        raise SystemExit('Notebook stopped: ' + str(failed)[:2000])


if __name__ == '__main__':
    main()

