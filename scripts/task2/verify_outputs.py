"""Fresh Spark application verifies persisted Task 2 tables and review-only outliers."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
from pyspark.sql import SparkSession,functions as F

def fingerprint(frame):
    columns=sorted(frame.columns)
    row=frame.agg(F.count('*').alias('rows'),F.sum(F.xxhash64(*[F.col(c) for c in columns]).cast('decimal(38,0)')).alias('row_hash_sum')).first().asDict()
    return {'rows':row['rows'],'row_hash_sum':str(row['row_hash_sum']),'columns':columns}
def main():
    import boto3
    ap=argparse.ArgumentParser()
    ap.add_argument('--run-id',required=True)
    args=ap.parse_args()
    bucket='quant-kings-corpus-043472819396-ap-southeast-2-an'
    root='/user/hadoop/quant-kings/task2/'+args.run_id
    spark=SparkSession.builder.appName('QuantKings-Task2-S3-Roundtrip').getOrCreate()
    spark.conf.set('spark.sql.shuffle.partitions','16')
    result={'completed_utc':datetime.now(timezone.utc).isoformat(),'application_id':spark.sparkContext.applicationId,'tables':{}}
    for name in ['study_a','study_b']:
        original=spark.read.parquet(root+'/prepared/'+name)
        restored=spark.read.parquet('s3://'+bucket+'/outputs/task2/'+args.run_id+'/prepared/'+name)
        left=fingerprint(original);right=fingerprint(restored)
        if left!=right:raise ValueError('S3 roundtrip mismatch: '+name)
        result['tables'][name]={'hdfs':left,'s3':right,'match':True}
    extremes=spark.read.parquet(root+'/audit/extreme_moves')
    result['overnight_review_flags']=[r.asDict() for r in extremes.orderBy('date','Name').collect()]
    result['review_policy']='Retained as audit flags, not automatically deleted or externally adjusted. Not model features.'
    client=boto3.client('s3',region_name='ap-southeast-2')
    client.put_object(Bucket=bucket,Key='evidence/task2/'+args.run_id+'/roundtrip-check.json',Body=json.dumps(result,indent=2,default=str).encode(),ContentType='application/json')
    print(json.dumps(result,indent=2,default=str))
    spark.stop()

if __name__=='__main__':main()
