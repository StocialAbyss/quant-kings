import json, time
from datetime import datetime, timezone
import boto3
from pyspark.sql import SparkSession, functions as F, types as T

ROOT="/user/hadoop/quant-kings"
BUCKET="quant-kings-corpus-043472819396-ap-southeast-2-an"
start=time.monotonic()
spark=SparkSession.builder.appName("QuantKings-Task1-Integrity").getOrCreate()
schema=T.StructType([T.StructField("relative_path",T.StringType()),T.StructField("source_key",T.StringType()),T.StructField("bytes",T.LongType()),T.StructField("expected_sha256",T.StringType())])
expected=spark.read.schema(schema).json(ROOT+"/provenance/raw-manifest.jsonl")
actual=(spark.read.format("binaryFile").option("recursiveFileLookup","true").load(ROOT+"/raw")
        .select(F.regexp_extract("path",r"/raw/(.*)$",1).alias("relative_path"),F.col("length").alias("actual_bytes"),F.sha2("content",256).alias("actual_sha256")))
checked=(expected.join(actual,"relative_path","full")
         .withColumn("size_ok",F.coalesce(F.col("bytes")==F.col("actual_bytes"),F.lit(False)))
         .withColumn("hash_ok",F.col("expected_sha256").isNull() | (F.col("expected_sha256")==F.col("actual_sha256"))))
rows=[r.asDict() for r in checked.collect()]
failures=[r for r in rows if not r["size_ok"] or not r["hash_ok"] or not r["source_key"]]
summary={"completed_utc":datetime.now(timezone.utc).isoformat(),"files":len(rows),"failed_files":len(failures),"hashes_compared_to_receipts":sum(r["expected_sha256"] is not None for r in rows),"baseline_hashes_without_prior_receipt":sum(r["expected_sha256"] is None for r in rows),"audit_seconds":time.monotonic()-start,"spark_version":spark.version,"records":rows}
s3=boto3.client("s3",region_name="ap-southeast-2")
s3.put_object(Bucket=BUCKET,Key="evidence/task1/hdfs-sha256-audit.json",Body=json.dumps(summary,indent=2).encode(),ContentType="application/json")
print(json.dumps({k:v for k,v in summary.items() if k!="records"},indent=2))
spark.stop()
if failures or len(rows)!=1045:
    raise ValueError("HDFS integrity audit failed; see saved evidence")
