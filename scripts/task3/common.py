"""Shared Task 3 metrics, strict inputs and checkpoint persistence."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import random
import subprocess
import tempfile


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def arguments(description):
    p = argparse.ArgumentParser(description=description)
    p.add_argument('--plan', required=True)
    p.add_argument('--run-id', required=True)
    p.add_argument('--source-commit', required=True)
    args = p.parse_args()
    if not args.run_id.replace('-', '').isalnum():
        p.error('run-id must contain only letters, digits and hyphens')
    return args, json.loads(Path(args.plan).read_text())


def s3_client(plan):
    import boto3
    return boto3.client('s3', region_name=plan['region'])


def put_json(client, plan, key, value):
    body = json.dumps(value, indent=2, allow_nan=False, default=str).encode()
    return client.put_object(Bucket=plan['bucket'], Key=key, Body=body,
                             ContentType='application/json', ServerSideEncryption='AES256')


def get_json(client, plan, key):
    response = client.get_object(Bucket=plan['bucket'], Key=key)
    with response['Body'] as body:
        return json.loads(body.read())


def verify_input_inventory(client, plan):
    actual = []
    for page in client.get_paginator('list_objects_v2').paginate(
            Bucket=plan['bucket'], Prefix=plan['input_prefix'] + '/prepared/'):
        actual += [{'key': x['Key'], 'bytes': x['Size'], 'etag': x['ETag']}
                   for x in page.get('Contents', [])]
    if sorted(actual, key=lambda x: x['key']) != sorted(plan['input_objects'], key=lambda x: x['key']):
        raise ValueError('Prepared input object inventory changed since plan freeze')
    return actual


def output_key(run_id):
    return 'outputs/task3/' + run_id


def evidence_key(run_id):
    return 'evidence/task3/' + run_id


def hdfs_root(run_id):
    return '/user/hadoop/quant-kings/task3/' + run_id


def s3_uri(plan, key):
    return 's3://' + plan['bucket'] + '/' + key


def export_tree(client, plan, root, prefix):
    """Save HDFS artifacts without granting S3 rename/delete permissions."""
    with tempfile.TemporaryDirectory(prefix='qk-task3-') as temporary:
        subprocess.run(['hdfs', 'dfs', '-get', root, temporary], check=True)
        local = Path(temporary) / root.rstrip('/').split('/')[-1]
        paths = sorted(p for p in local.rglob('*') if p.is_file() and not p.name.endswith('.crc'))
        def upload(path):
            key = prefix.rstrip('/') + '/' + path.relative_to(local).as_posix()
            client.upload_file(str(path), plan['bucket'], key,
                               ExtraArgs={'ServerSideEncryption': 'AES256'})
            return {'key': key, 'bytes': path.stat().st_size}
        with ThreadPoolExecutor(max_workers=4) as pool:
            return list(pool.map(upload, paths))


def start_spark(name, plan):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(name)
            .config('spark.sql.shuffle.partitions', str(plan['spark']['shuffle_partitions']))
            .config('spark.sql.session.timeZone', 'UTC').getOrCreate())


def load_split(spark, plan, table, split, features):
    from pyspark.sql import functions as F
    if split not in {'train', 'validation', 'test'}:
        raise ValueError('Unknown split')
    path = s3_uri(plan, plan['input_prefix'] + '/prepared/' + table + '/split=' + split)
    df = spark.read.parquet(path).withColumn('split', F.lit(split)).repartition(4).cache()
    n = df.count()
    if n != plan['expected_rows'][table][split]:
        raise ValueError('Unexpected input count: ' + table + '/' + split + ': ' + str(n))
    if df.select('Name', 'anchor_date').distinct().count() != n:
        raise ValueError('Duplicate prediction keys')
    invalid = F.lit(False)
    for column in features + ['target']:
        v = F.col(column)
        invalid = invalid | v.isNull() | F.isnan(v) | (F.abs(v) == float('inf'))
    if df.where(invalid).limit(1).count():
        raise ValueError('Unexpected nonfinite values; no silent row dropping')
    if df.where('history_date >= anchor_date OR end_date <= anchor_date').limit(1).count():
        raise ValueError('Timing invariant failed')
    return df


def average_rank(df, column, output):
    from pyspark.sql import Window, functions as F
    ordered = Window.partitionBy('anchor_date').orderBy(F.col(column))
    ties = Window.partitionBy('anchor_date', column)
    return df.withColumn(output, F.rank().over(ordered) + (F.count('*').over(ties) - 1) / 2.0)


def weekly_metrics(predictions):
    from pyspark.sql import functions as F
    p = average_rank(average_rank(predictions, 'prediction', '_pred_rank'), 'target', '_target_rank')
    p = p.withColumn('_error', F.col('prediction') - F.col('target'))
    return (p.groupBy('anchor_date').agg(F.count('*').alias('rows'),
            F.corr('_pred_rank', '_target_rank').alias('spearman'),
            F.avg(F.abs('_error')).alias('mae'),
            F.sum(F.col('_error') ** 2).alias('squared_error_sum'))
            .withColumn('rmse', F.sqrt(F.col('squared_error_sum') / F.col('rows')))
            .withColumn('spearman', F.when(~F.isnan('spearman'), F.col('spearman'))))


def summarize_weeks(rows):
    records = [r.asDict() if hasattr(r, 'asDict') else dict(r) for r in rows]
    correlations = [r['spearman'] for r in records if r['spearman'] is not None and math.isfinite(r['spearman'])]
    n = sum(r['rows'] for r in records)
    return {'rows': n, 'weeks': len(records), 'valid_rank_weeks': len(correlations),
            'undefined_rank_weeks': len(records) - len(correlations),
            'mean_weekly_spearman': sum(correlations) / len(correlations) if correlations else None,
            'pooled_mae': sum(r['mae'] * r['rows'] for r in records) / n if n else None,
            'pooled_rmse': math.sqrt(sum(r['squared_error_sum'] for r in records) / n) if n else None,
            'mean_weekly_mae': sum(r['mae'] for r in records) / len(records) if records else None,
            'mean_weekly_rmse': sum(r['rmse'] for r in records) / len(records) if records else None}


def selection_key(candidate):
    m = candidate['validation']
    if m['mean_weekly_spearman'] is None or m['valid_rank_weeks'] != m['weeks']:
        raise ValueError('Candidate has missing weekly ranking metrics')
    return (-m['mean_weekly_spearman'], m['mean_weekly_mae'], candidate['candidate_id'])


def baseline(df, name):
    from pyspark.sql import functions as F
    scores = {'zero': F.lit(0.0), 'momentum': F.col('relative_move_60_skip_5') / 11.0,
              'reversal': -F.col('relative_move_5')}
    return df.withColumn('prediction', scores[name])


def research_weights(predictions, fraction=0.1):
    from pyspark.sql import Window, functions as F
    w = Window.partitionBy('anchor_date')
    order = w.orderBy(F.desc('prediction'), F.asc('Name'))
    return (predictions.withColumn('prediction_rank', F.row_number().over(order))
            .withColumn('selected_count', F.greatest(F.lit(1), F.ceil(F.count('*').over(w) * fraction)))
            .withColumn('research_weight', F.when(F.col('prediction_rank') <= F.col('selected_count'),
                        1.0 / F.col('selected_count')).otherwise(0.0)))


def circular_block_interval(differences, block=4, replicates=2000, seed=1234):
    """Only a small sequence of paired weekly aggregate differences is collected."""
    n = len(differences)
    if n < 2 or not all(math.isfinite(x) for x in differences):
        return {'weeks': n, 'mean_difference': None, 'lower': None, 'upper': None}
    rng = random.Random(seed)
    means = []
    for _ in range(replicates):
        sample = []
        while len(sample) < n:
            start = rng.randrange(n)
            sample.extend(differences[(start + j) % n] for j in range(min(block, n)))
        means.append(sum(sample[:n]) / n)
    means.sort()
    def quantile(q):
        position = (len(means) - 1) * q
        lo, hi = math.floor(position), math.ceil(position)
        return means[lo] + (means[hi] - means[lo]) * (position - lo)
    return {'weeks': n, 'mean_difference': sum(differences) / n, 'lower': quantile(.025),
            'upper': quantile(.975), 'block_weeks': block, 'replicates': replicates, 'seed': seed}


def model_details(model, features):
    scaler, fitted = model.stages[1], model.stages[-1]
    result = {'features': features, 'scaler_mean': list(scaler.mean), 'scaler_std': list(scaler.std),
              'stages': [type(stage).__name__ for stage in model.stages]}
    if hasattr(fitted, 'coefficients'):
        result.update(coefficients=dict(zip(features, map(float, fitted.coefficients))), intercept=float(fitted.intercept))
    else:
        result['feature_importances'] = dict(zip(features, map(float, fitted.featureImportances)))
    return result
