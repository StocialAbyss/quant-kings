from pathlib import Path
from datetime import datetime,timezone
import argparse,json
from pyspark.sql import SparkSession,functions as F
import boto3

def main():
 p=argparse.ArgumentParser();p.add_argument('--plan',required=True);p.add_argument('--run-id',required=True);a=p.parse_args()
 plan=json.loads(Path(a.plan).read_text());s3=boto3.client('s3',region_name=plan['region'])
 spark=SparkSession.builder.appName('QuantKings-Execution-Quote-Diagnosis').config('spark.sql.shuffle.partitions','8').getOrCreate()
 spark.sparkContext.setLogLevel('WARN')
 m=spark.read.parquet('/user/hadoop/quant-kings/downside-actions/'+a.run_id+'/develop/business/missing_execution_quotes')
 bad=lambda c:F.col(c).isNull()|F.isnan(c)|(F.col(c)<=0)|(F.abs(c)==float('inf'))
 needed=m.where(bad('entry_open')).select('Name',F.col('anchor_date').alias('date')).unionByName(m.where(bad('exit_open')).select('Name',F.col('next_date').alias('date'))).distinct()
 raw=(spark.read.option('header','true').schema('date string,open double,high double,low double,close double,volume double,Name string').csv('s3://'+plan['bucket']+'/'+plan['raw_prices_key']).withColumn('date',F.to_date('date')).where(F.year('date')<=2016))
 joined=needed.join(raw,['Name','date'],'left')
 out={'application_id':spark.sparkContext.applicationId,'checked_utc':datetime.now(timezone.utc).isoformat(),'required_missing_quote_keys':needed.count(),'still_missing_open':joined.where(bad('open')).count(),'still_missing_close':joined.where(bad('close')).count(),'keys':[r.asDict() for r in joined.select('Name','date',F.col('open').isNull().alias('open_null'),F.col('close').isNull().alias('close_null')).collect()],'scope':'Availability audit only; no portfolio returns inspected'}
 s3.put_object(Bucket=plan['bucket'],Key='evidence/downside-actions/'+a.run_id+'/quote-diagnosis.json',Body=json.dumps(out,default=str).encode(),ContentType='application/json',ServerSideEncryption='AES256')
 print(json.dumps(out,default=str));spark.stop()
if __name__=='__main__':main()
