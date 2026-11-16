"""Local reference checks for portable reruns; standard library only."""
import json
from pathlib import Path
import re


def require_bucket(bucket):
    if not bucket or not re.fullmatch(r'[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]', bucket):
        raise ValueError('Supply --bucket or export QK_BUCKET with your S3 bucket name')
    if '..' in bucket or re.fullmatch(r'\d+\.\d+\.\d+\.\d+', bucket):
        raise ValueError('Invalid S3 bucket name')
    return bucket


def repository_path(root, relative):
    root = Path(root).resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root):
        raise ValueError('Reference paths must remain inside the extracted submission')
    return path


def checkpoint_files(path):
    """Read Spark metadata and require every stage's metadata and learned data."""
    path = Path(path)
    metadata = path / 'metadata' / 'part-00000'
    model = json.loads(metadata.read_text())
    if model['class'] != 'org.apache.spark.ml.PipelineModel':
        raise ValueError('Expected a complete PipelineModel: ' + str(path))
    uids = model['paramMap']['stageUids']
    if not uids:
        raise ValueError('PipelineModel has no stages: ' + str(path))
    for i, uid in enumerate(uids):
        stage = path / 'stages' / (str(i) + '_' + uid)
        info = json.loads((stage / 'metadata' / 'part-00000').read_text())
        if info.get('uid') != uid:
            raise ValueError('Stage UID differs from pipeline metadata: ' + str(stage))
        if info['class'].endswith('Model') and not any((stage / 'data').glob('*.parquet')):
            raise ValueError('Missing learned stage data: ' + str(stage))
        if info['class'].endswith('GBTClassificationModel') and not any((stage / 'treesMetadata').glob('*.parquet')):
            raise ValueError('Missing GBT tree metadata: ' + str(stage))
    files = sorted(p for p in path.rglob('*') if p.is_file())
    if any(p.stat().st_size == 0 and p.name != '_SUCCESS' for p in files):
        raise ValueError('Empty checkpoint file: ' + str(path))
    return files


def check_reference_files(root, task3b_reference='evidence/project/combined-full-01/task3b'):
    required = ['evidence/task1/raw-manifest.jsonl', 'evidence/task2/preparation-summary-20261031.json',
                'evidence/downside-test/downside-test-20261108/test.json',
                'evidence/project/final-full-ref-2/downside-train.json',
                task3b_reference.rstrip('/') + '/selection.json', task3b_reference.rstrip('/') + '/evaluation.json']
    for relative in required:
        path = repository_path(root, relative)
        if not path.is_file() or path.stat().st_size == 0:
            raise FileNotFoundError('Missing submitted reference: ' + relative)
    checkpoint_files(repository_path(root, 'models/downside/S0_risk_only'))
    return required
