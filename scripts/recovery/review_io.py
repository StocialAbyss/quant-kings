"""Task 4 input guards and non-destructive S3 artifact persistence."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import tempfile


def now():
    return datetime.now(timezone.utc).isoformat()


def arguments(description):
    p = argparse.ArgumentParser(description=description)
    p.add_argument('--plan', required=True)
    p.add_argument('--run-id', required=True)
    p.add_argument('--source-commit', required=True)
    p.add_argument('--phase', choices=['develop','retest'], default='develop')
    args = p.parse_args()
    if not args.run_id.replace('-', '').isalnum():
        p.error('Use letters, digits and hyphens in run-id')
    return args, json.loads(Path(args.plan).read_text())


def client(plan):
    import boto3
    return boto3.client('s3', region_name=plan['region'])


def uri(plan, key):
    return 's3://' + plan['bucket'] + '/' + key


def put_json(s3, plan, key, value):
    return s3.put_object(Bucket=plan['bucket'], Key=key,
        Body=json.dumps(value, indent=2, allow_nan=False, default=str).encode(),
        ContentType='application/json', ServerSideEncryption='AES256')


def get_json(s3, plan, source):
    request = {'Bucket': plan['bucket'], 'Key': source['key'], 'VersionId': source['version_id']}
    response = s3.get_object(**request)
    if response['ETag'] != source['etag']:
        raise ValueError('Metadata source ETag mismatch')
    with response['Body'] as body:
        return json.loads(body.read())


def verify_inputs(s3, plan):
    for source in plan['input_sets']:
        actual = []
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=plan['bucket'], Prefix=source['prefix']):
            actual += [{'key': x['Key'], 'bytes': x['Size'], 'etag': x['ETag']} for x in page.get('Contents', [])]
        if sorted(actual, key=lambda x: x['key']) != sorted(source['objects'], key=lambda x: x['key']):
            raise ValueError('Input inventory changed: ' + source['prefix'])


def export_tree(s3, plan, root, prefix):
    with tempfile.TemporaryDirectory(prefix='qk-task4-') as folder:
        subprocess.run(['hdfs', 'dfs', '-get', root, folder], check=True)
        local = Path(folder) / root.rstrip('/').split('/')[-1]
        paths = sorted(p for p in local.rglob('*') if p.is_file() and not p.name.endswith('.crc'))
        def upload(path):
            key = prefix + '/' + path.relative_to(local).as_posix()
            s3.upload_file(str(path), plan['bucket'], key, ExtraArgs={'ServerSideEncryption': 'AES256'})
            return {'key': key, 'bytes': path.stat().st_size}
        with ThreadPoolExecutor(max_workers=4) as pool:
            return list(pool.map(upload, paths))
