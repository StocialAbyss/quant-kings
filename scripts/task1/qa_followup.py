import argparse,bz2,collections,hashlib,io,json,subprocess,time,zipfile
from datetime import datetime,timezone
ROOT="/user/hadoop/quant-kings"
BUCKET="quant-kings-corpus-043472819396-ap-southeast-2-an"
def ids(row):
    with zipfile.ZipFile(io.BytesIO(row.content)) as z:
        for name in z.namelist():
            if name.endswith("/"):continue
            with z.open(name) as stream:
                for raw in stream:
                    first=raw.split(b"\t",1)[0]
                    if first.isdigit():yield (int(first),row.path.rsplit("/",1)[-1],hashlib.sha256(raw.rstrip(b"\r\n")).hexdigest())
def get(client,key):
    with client.get_object(Bucket=BUCKET,Key=key)["Body"] as b:return json.load(b)
def put(client,key,value):
    client.put_object(Bucket=BUCKET,Key=key,Body=json.dumps(value,indent=2,default=str).encode(),ContentType="application/json")
def export(client,source,dest):
    listing=subprocess.check_output(["hdfs","dfs","-ls","-R",source],text=True)
    count=0
    for line in listing.splitlines():
        p=line.split()
        if len(p)<8 or not p[0].startswith("-"):continue
        file=p[-1];suffix=file.split(source+"/",1)[1]
        proc=subprocess.Popen(["hdfs","dfs","-cat",file],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
        try:
            client.upload_fileobj(proc.stdout,BUCKET,dest+"/"+suffix)
            err=proc.stderr.read().decode(errors="replace")
            if proc.wait()!=0:raise RuntimeError(err[-2000:])
        finally:
            proc.stdout.close();proc.stderr.close()
            if proc.poll() is None:proc.terminate();proc.wait()
        count+=1
    return count
def main():
    import boto3
    from pyspark.sql import SparkSession,functions as F
    ap=argparse.ArgumentParser();ap.add_argument("--phase",required=True,choices=["gdelt_duplicates","wikinews_resume"])
    args=ap.parse_args();started=time.monotonic()
    spark=SparkSession.builder.appName("QuantKings-RawQA-"+args.phase).getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions","32")
    s3=boto3.client("s3",region_name="ap-southeast-2")
    prefix="evidence/task1/quality/full-20261030-v1/"
    dest="evidence/task1/quality/full-20261030-v2/"
    if args.phase=="gdelt_duplicates":
        details=get(s3,prefix+"gdelt-archive-details.json")
        ordered=sorted([r for r in details if r["min_id"] is not None],key=lambda r:r["min_id"])
        groups=[];current=[];end=None
        for r in ordered:
            if end is not None and r["min_id"]>end:
                if len(current)>1:groups.append(current)
                current=[];end=None
            current.append(r["file"]);end=r["max_id"] if end is None else max(end,r["max_id"])
        if len(current)>1:groups.append(current)
        chosen=sorted({x for g in groups for x in g})
        outside_duplicates=sum(r["counters"].get("duplicate_id_rows",0) for r in details if r["file"] not in chosen)
        if outside_duplicates:raise ValueError("Need exact duplicate-key analysis outside overlapping ranges")
        summary={"overlap_groups":groups,"archives_read_for_exact_check":len(chosen),"all_other_archive_id_ranges_disjoint":True}
        if chosen:
            rows=spark.read.format("binaryFile").load([ROOT+"/raw/gdelt/archives/"+f for f in chosen]).select("path","content").rdd.flatMap(ids)
            frame=spark.createDataFrame(rows,"event_id long, source string, payload_sha256 string")
            duplicate=(frame.groupBy("event_id").agg(F.count("*").alias("n"),F.countDistinct("payload_sha256").alias("distinct_payloads"),F.collect_set("source").alias("sources")).where("n>1").cache())
            stats=duplicate.agg(F.count("*").alias("duplicate_ids"),F.sum(F.col("n")-1).alias("extra_rows"),F.sum(F.when(F.col("distinct_payloads")>1,1).otherwise(0)).alias("conflicting_duplicate_ids")).first().asDict()
            summary.update({k:(v or 0) for k,v in stats.items()})
            summary["duplicate_examples"]=[r.asDict() for r in duplicate.orderBy("event_id").limit(100).collect()]
            duplicate.unpersist()
        else:summary.update({"duplicate_ids":0,"extra_rows":0,"conflicting_duplicate_ids":0,"duplicate_examples":[]})
        summary["scope"]="Exact ID and row-hash grouping in every connected overlapping ID-range component; disjoint ranges plus per-archive checks cover all other files."
    else:
        metadata=ROOT+"/audit/full-20261030-v1/wikinews_revision_metadata"
        saved=spark.read.parquet(metadata).cache()
        details=[json.loads(r.summary) for r in saved.where("kind = 'summary'").select("summary").collect()]
        if len(details)!=2:raise ValueError("Both Wikinews dump parses must finish before metadata recovery")
        rev=saved.where("kind = 'revision'")
        dup=(rev.where(F.col("revision_id").rlike("^[0-9]+$")).groupBy("revision_id").agg(F.count("*").alias("n"),F.countDistinct("page_id").alias("pages")).where("n>1"))
        dupstats=dup.agg(F.count("*").alias("duplicate_revision_ids"),F.sum(F.col("n")-1).alias("extra_revision_rows"),F.sum(F.when(F.col("pages")>1,1).otherwise(0)).alias("ids_shared_by_different_pages")).first().asDict()
        pagepairs=rev.select("source","page_id").distinct()
        cross=pagepairs.groupBy("page_id").count().where("count > 1").count()
        counts=collections.Counter();namespaces=collections.Counter()
        for d in details:counts.update(d["counters"]);namespaces.update(d["page_namespace_counts"])
        summary={"dumps":len(details),"counters":dict(counts),"page_namespace_counts":dict(namespaces),"timestamp_min":min(d["min_revision_timestamp"] for d in details),"timestamp_max":max(d["max_revision_timestamp"] for d in details),
                 "revision_id_duplicates":{k:(v or 0) for k,v in dupstats.items()},"page_ids_shared_across_dumps":cross,
                 "page_ids_represented_in_revisions":pagepairs.count(),
                 "page_identity_check_scope":"Distinct page identities represented by revision records; pages without any revisions are not represented.",
                 "scope_rule":"Namespace 0 article revisions dated 2013-01-01 through 2017-12-31 UTC. Originals unchanged.",
                 "raw_parse_repeated":False,"reused_hdfs_revision_metadata":metadata}
        put(s3,dest+"wikinews-dump-details.json",details)
        summary["metadata_files_uploaded_to_s3"]=export(s3,metadata,dest+"wikinews_revision_metadata")
        saved.unpersist()
    summary.update({"completed_utc":datetime.now(timezone.utc).isoformat(),"elapsed_seconds":time.monotonic()-started,
                    "spark_version":spark.version,"raw_inputs_modified":False,"script_sha256":hashlib.sha256(open(__file__,"rb").read()).hexdigest()})
    put(s3,dest+args.phase+"-summary.json",summary)
    print(json.dumps(summary,indent=2,default=str),flush=True)
    spark.stop()
if __name__=="__main__":main()
