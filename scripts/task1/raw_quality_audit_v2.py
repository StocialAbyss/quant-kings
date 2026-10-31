"""Read-only record audit of the four staged raw sources. Outputs are audit metadata."""
import argparse, bz2, collections, csv, hashlib, io, json, math, re, subprocess, time, zipfile
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

ROOT="/user/hadoop/quant-kings"
BUCKET="quant-kings-corpus-043472819396-ap-southeast-2-an"

_DAY_CACHE={}
def valid_day(value):
    if value in _DAY_CACHE:
        return _DAY_CACHE[value]
    try:
        datetime.strptime(value, "%Y%m%d")
        result=len(value)==8
    except (ValueError, TypeError):
        result=False
    _DAY_CACHE[value]=result
    return result

def gdelt_file(row):
    counters=collections.Counter()
    lengths=collections.Counter()
    ids={}
    date_min=date_max=added_min=added_max=None
    file_name=row.path.rsplit("/",1)[-1]
    low_id=high_id=None
    expanded_bytes=0
    with zipfile.ZipFile(io.BytesIO(row.content)) as archive:
        members=[x for x in archive.infolist() if not x.is_dir()]
        if len(members)!=1:
            raise ValueError("Expected one TSV member in "+file_name)
        for member in members:
            expanded_bytes+=member.file_size
            with archive.open(member) as stream:
                for raw in stream:
                    counters["rows"]+=1
                    fields=raw.rstrip(b"\r\n").split(b"\t")
                    lengths[len(fields)]+=1
                    if len(fields)!=58:
                        counters["bad_field_count"]+=1
                        continue
                    bad=False
                    if not fields[0].isdigit() or int(fields[0])<=0:
                        counters["invalid_event_id"]+=1; bad=True
                    else:
                        event_id=int(fields[0])
                        digest=hashlib.sha256(raw.rstrip(b"\r\n")).digest()
                        if event_id in ids:
                            counters["duplicate_id_rows"]+=1
                            counters["duplicate_same_fields" if ids[event_id]==digest else "duplicate_conflicting_fields"]+=1
                        else:
                            ids[event_id]=digest
                        low_id=event_id if low_id is None else min(low_id,event_id)
                        high_id=event_id if high_id is None else max(high_id,event_id)
                    day=fields[1].decode("ascii",errors="replace")
                    added=fields[56].decode("ascii",errors="replace")
                    if valid_day(day):
                        date_min=day if date_min is None else min(date_min,day)
                        date_max=day if date_max is None else max(date_max,day)
                    else:
                        counters["invalid_event_date"]+=1; bad=True
                    if valid_day(added):
                        added_min=added if added_min is None else min(added_min,added)
                        added_max=added if added_max is None else max(added_max,added)
                        if added!=file_name[:8]: counters["dateadded_differs_from_archive"]+=1
                        if valid_day(day) and day>added: counters["event_date_after_dateadded"]+=1
                        if valid_day(day) and day<added: counters["historical_event_backfills"]+=1
                    else:
                        counters["invalid_dateadded"]+=1; bad=True
                    if not fields[26].isdigit(): counters["invalid_event_code"]+=1; bad=True
                    if fields[25] not in [b"0",b"1"]: counters["invalid_root_flag"]+=1; bad=True
                    if fields[29] not in [b"1",b"2",b"3",b"4"]: counters["invalid_quadclass"]+=1; bad=True
                    for index,name in [(30,"goldstein"),(34,"tone")]:
                        try:
                            number=float(fields[index])
                            if not math.isfinite(number): raise ValueError()
                            bound=10 if index==30 else 100
                            if abs(number)>bound: counters["out_of_range_"+name]+=1; bad=True
                        except ValueError:
                            counters["invalid_"+name]+=1; bad=True
                    for index,name in [(31,"mentions"),(32,"sources"),(33,"articles")]:
                        if not fields[index].isdigit():
                            counters["invalid_"+name]+=1; bad=True
                    for index,name in [(6,"actor1_name"),(7,"actor1_country"),(16,"actor2_name"),(17,"actor2_country"),(57,"source_url")]:
                        if not fields[index]: counters["blank_"+name]+=1
                    counters["flagged_rows" if bad else "core_field_valid_rows"]+=1
    return json.dumps({"file":file_name,"counters":dict(counters),"field_counts":dict(lengths),
                      "unique_event_ids":len(ids),"min_id":low_id,"max_id":high_id,
                      "event_date_min":date_min,"event_date_max":date_max,
                      "dateadded_min":added_min,"dateadded_max":added_max,"expanded_bytes":expanded_bytes})

def sec_file(row, expected):
    filename=row.path.rsplit("/",1)[-1]
    accession=filename[:-4]
    target=expected[accession]
    body=bytes(row.content)
    header=body.split(b"</SEC-HEADER>",1)[0].decode("latin-1")
    def field(label):
        match=re.search(re.escape(label)+r"\s*([^\r\n]+)",header)
        return match.group(1).strip() if match else None
    actual_acc=field("ACCESSION NUMBER:")
    primary_cik=field("CENTRAL INDEX KEY:")
    header_ciks=re.findall(r"CENTRAL INDEX KEY:\s*(\d+)",header)
    cik=target["cik"]
    form=field("CONFORMED SUBMISSION TYPE:")
    filed=field("FILED AS OF DATE:")
    accepted=field("<ACCEPTANCE-DATETIME>")
    period=field("CONFORMED PERIOD OF REPORT:")
    checks={"accession_matches":actual_acc==accession,"cik_matches":int(cik) in [int(x) for x in header_ciks],
            "form_matches":form==target["form"],"filing_date_matches":filed==target["filed_at"].replace("-",""),
            "complete_submission":body.rstrip().endswith(b"</SEC-DOCUMENT>"),
            "sha256_matches":hashlib.sha256(body).hexdigest()==target["sha256"]}
    document_types=[x.decode("latin-1").strip() for x in re.findall(br"(?m)^<TYPE>([^\r\n]+)",body)]
    return json.dumps({"accession":accession,"cik":cik,"primary_header_cik":primary_cik,"all_header_ciks":header_ciks,"form":form,"filed_date":filed,"acceptance_datetime":accepted,
                      "report_period":period,"bytes":len(body),"document_count":body.count(b"<DOCUMENT>"),
                      "document_types":dict(collections.Counter(document_types)),"checks":checks,
                      "missing_acceptance_datetime":not accepted,"invalid_report_period":period is not None and not valid_day(period)})

def wiki_records(path):
    process=subprocess.Popen(["hdfs","dfs","-cat",path],stdout=subprocess.PIPE,stderr=subprocess.PIPE)
    name=path.rsplit("/",1)[-1]
    counts=collections.Counter()
    namespace_pages=collections.Counter()
    stack=[]
    page_id=namespace=title=None
    min_page=max_page=None
    min_ts=max_ts=None
    try:
        with bz2.BZ2File(process.stdout) as stream:
            root=None
            for event,element in ET.iterparse(stream,events=("start","end")):
                tag=element.tag.rsplit("}",1)[-1]
                if event=="start":
                    if root is None: root=element
                    stack.append(tag)
                    if tag=="page": page_id=namespace=title=None
                    continue
                parent=stack[-2] if len(stack)>1 else ""
                if parent=="page" and tag=="id": page_id=element.text
                if parent=="page" and tag=="ns": namespace=element.text
                if parent=="page" and tag=="title": title=element.text
                if tag=="revision":
                    def find(local):
                        return element.find("{*}"+local)
                    id_el=find("id"); ts_el=find("timestamp")
                    rev=id_el.text if id_el is not None else None
                    ts=ts_el.text if ts_el is not None else None
                    text_el=element.find(".//{*}text")
                    sha_el=element.find(".//{*}sha1")
                    try:
                        parsed=datetime.fromisoformat(ts.replace("Z","+00:00"))
                        valid_timestamp=parsed.tzinfo is not None
                    except (ValueError,TypeError,AttributeError):
                        valid_timestamp=False
                    valid_id=rev is not None and rev.isdigit()
                    in_scope=bool(valid_timestamp and namespace=="0" and "2013-01-01"<=ts[:10]<="2017-12-31")
                    missing_text=text_el is None or not text_el.text
                    deleted_text=text_el is not None and "deleted" in text_el.attrib
                    counts["revisions"]+=1
                    counts["article_revisions_2013_2017"]+=int(in_scope)
                    counts["invalid_revision_id"]+=int(not valid_id)
                    counts["invalid_timestamp"]+=int(not valid_timestamp)
                    counts["empty_or_missing_text"]+=int(missing_text)
                    counts["deleted_text"]+=int(deleted_text)
                    counts["missing_sha1"]+=int(sha_el is None or not sha_el.text)
                    counts["eligible_empty_text"]+=int(in_scope and missing_text)
                    if valid_timestamp:
                        min_ts=ts if min_ts is None else min(min_ts,ts)
                        max_ts=ts if max_ts is None else max(max_ts,ts)
                    yield ("revision",name,page_id,namespace,rev,ts,in_scope,missing_text,deleted_text,None)
                    element.clear()
                if tag=="page":
                    counts["pages"]+=1
                    namespace_pages[str(namespace)]+=1
                    if page_id and page_id.isdigit():
                        num=int(page_id)
                        min_page=num if min_page is None else min(min_page,num)
                        max_page=num if max_page is None else max(max_page,num)
                    else: counts["invalid_page_id"]+=1
                    counts["blank_page_title"]+=int(not title)
                    root.clear()
                stack.pop()
        err=process.stderr.read().decode("utf-8",errors="replace")
        if process.wait()!=0: raise RuntimeError("HDFS read failed: "+err[-2000:])
    finally:
        process.stdout.close(); process.stderr.close()
        if process.poll() is None:
            process.terminate(); process.wait()
    summary={"file":name,"counters":dict(counts),"page_namespace_counts":dict(namespace_pages),
             "min_page_id":min_page,"max_page_id":max_page,"min_revision_timestamp":min_ts,"max_revision_timestamp":max_ts}
    yield ("summary",name,None,None,None,None,False,False,False,json.dumps(summary))

def write_json(client,key,data):
    client.put_object(Bucket=BUCKET,Key=key,Body=json.dumps(data,indent=2,default=str).encode(),ContentType="application/json")

def prices_audit(spark,F,T,out):
    path=ROOT+"/raw/prices/all_stocks_5yr.csv"
    raw=spark.read.option("header","true").option("inferSchema","false").csv(path).cache()
    total=raw.count()
    def add_count(condition,alias): return F.sum(F.when(condition,1).otherwise(0)).alias(alias)
    columns=raw.columns
    p=raw
    for col in ["open","high","low","close","volume"]:
        p=p.withColumn(col+"_n",F.expr("try_cast("+col+" as double)"))
    date=F.to_date(F.col("date"),"yyyy-MM-dd")
    invalid_numeric=F.lit(False); nonpositive=F.lit(False)
    for col in ["open","high","low","close","volume"]:
        n=F.col(col+"_n")
        invalid_numeric=invalid_numeric | n.isNull() | F.isnan(n) | (F.abs(n)==float("inf"))
        if col!="volume": nonpositive=nonpositive | (n<=0)
    wrong_ohlc=(F.col("low_n")>F.least("open_n","close_n","high_n")) | (F.col("high_n")<F.greatest("open_n","close_n","low_n"))
    metrics=p.agg(F.min("date").alias("min_source_date"),F.max("date").alias("max_source_date"),
                  F.countDistinct("Name").alias("stocks"),add_count(date.isNull(),"invalid_dates"),
                  add_count(F.col("Name").isNull() | (F.trim("Name")==""),"missing_stock"),
                  add_count(invalid_numeric,"invalid_numeric_rows"),add_count(nonpositive,"nonpositive_price_rows"),
                  add_count(wrong_ohlc,"inconsistent_ohlc_rows"),add_count(F.col("volume_n")<0,"negative_volume_rows"),
                  add_count(F.col("volume_n")==0,"zero_volume_rows"),
                  add_count((F.col("volume_n")%1)!=0,"noninteger_volume_rows"),
                  add_count((date<F.lit("2013-02-08")) | (date>F.lit("2017-12-29")),"outside_project_date_scope")).first().asDict()
    metrics["missing_by_field"]=raw.agg(*[add_count(F.col(c).isNull() | (F.trim(F.col(c))==""),c) for c in columns]).first().asDict()
    grouped=raw.groupBy("Name","date").agg(F.count("*").alias("n"),F.countDistinct(F.struct(*[F.col(c) for c in columns])).alias("versions"))
    duplicates=grouped.filter("n > 1")
    dup=duplicates.agg(F.count("*").alias("duplicate_keys"),F.sum(F.col("n")-1).alias("extra_rows_on_duplicate_keys"),add_count(F.col("versions")>1,"conflicting_keys")).first().asDict()
    metrics["duplicate_stock_date_keys"]={k:(v or 0) for k,v in dup.items()}
    unique=raw.select("Name","date").where(F.col("Name").isNotNull() & F.to_date("date","yyyy-MM-dd").isNotNull()).distinct()
    calendar=unique.select("date").distinct()
    bounds=unique.groupBy("Name").agg(F.min("date").alias("first"),F.max("date").alias("last"))
    expected=bounds.crossJoin(F.broadcast(calendar)).where((F.col("date")>=F.col("first")) & (F.col("date")<=F.col("last"))).select("Name","date")
    gaps=expected.join(unique,["Name","date"],"left_anti")
    metrics["missing_stock_dates_within_observed_panel_calendar"]=gaps.count()
    metrics["gap_definition"]="Dates observed anywhere in the source panel, between each stock's first/last record; not an independently verified exchange calendar."
    metrics["gap_examples"]=[r.asDict() for r in gaps.orderBy("Name","date").limit(20).collect()]
    metrics["rows_in_project_date_scope"]=raw.filter((F.col("date")>="2013-02-08") & (F.col("date")<="2017-12-29")).count()
    field_counts=(spark.read.text(path).rdd.map(lambda r:len(next(csv.reader([r.value])))).countByValue())
    metrics["csv_field_counts_including_header"]=dict(field_counts)
    metrics["raw_rows"]=total
    raw.unpersist()
    duplicates.write.mode("errorifexists").json(out+"/price_duplicate_keys")
    return metrics

def main():
    import boto3
    from pyspark.sql import SparkSession, functions as F, types as T
    parser=argparse.ArgumentParser()
    parser.add_argument("--phase",choices=["prices","prices_detail","sec","gdelt","wikinews"],required=True)
    parser.add_argument("--run-id",required=True)
    args=parser.parse_args()
    start=time.monotonic()
    spark=SparkSession.builder.appName("QuantKings-RawQA-"+args.phase).getOrCreate()
    spark.conf.set("spark.sql.shuffle.partitions","32")
    client=boto3.client("s3",region_name="ap-southeast-2")
    out=ROOT+"/audit/"+args.run_id
    key="evidence/task1/quality/"+args.run_id+"/"+args.phase+"-summary.json"
    if args.phase=="prices_detail":
        raw=spark.read.option("header","true").csv(ROOT+"/raw/prices/all_stocks_5yr.csv")
        p=raw
        for c in ["open","high","low","close","volume"]:
            p=p.withColumn(c+"_n",F.expr("try_cast("+c+" as double)"))
        bad=F.lit(False); nonpositive=F.lit(False)
        for c in ["open","high","low","close","volume"]:
            x=F.col(c+"_n")
            bad=bad | x.isNull() | F.isnan(x) | (F.abs(x)==float("inf"))
            if c!="volume": nonpositive=nonpositive | (x<=0)
        wrong=(F.col("low_n")>F.least("open_n","close_n","high_n")) | (F.col("high_n")<F.greatest("open_n","close_n","low_n"))
        p=(p.withColumn("bad_numeric",bad).withColumn("bad_ohlc",F.coalesce(wrong,F.lit(False)))
           .withColumn("bad_nonpositive",F.coalesce(nonpositive,F.lit(False)))
           .withColumn("bad_volume",F.coalesce((F.col("volume_n")<0) | ((F.col("volume_n")%1)!=0),F.lit(False)))
           .withColumn("bad_key",F.to_date("date","yyyy-MM-dd").isNull() | F.col("Name").isNull() | (F.trim("Name")==""))
           .withColumn("in_project_scope",(F.col("date")>="2013-02-08") & (F.col("date")<="2017-12-29")))
        p=p.withColumn("any_quality_flag",F.col("bad_numeric") | F.col("bad_ohlc") | F.col("bad_nonpositive") | F.col("bad_volume") | F.col("bad_key")).cache()
        breakdown=[r.asDict() for r in p.groupBy("in_project_scope","bad_numeric","bad_ohlc","bad_nonpositive","bad_volume","bad_key").count().collect()]
        candidates=p.where("in_project_scope AND any_quality_flag")
        summary={"raw_rows":p.count(),"project_scope_rows":p.where("in_project_scope").count(),"project_scope_quality_flag_rows_union":candidates.count(),
                 "candidate_usable_rows":p.where("in_project_scope AND NOT any_quality_flag").count(),
                 "candidate_usable_zero_volume_rows":p.where("in_project_scope AND NOT any_quality_flag AND volume_n = 0").count(),
                 "mutually_exclusive_flag_breakdown":breakdown,
                 "flagged_row_examples":[r.asDict() for r in candidates.orderBy("Name","date").limit(50).collect()],
                 "interpretation":"Candidate exclusion reconciliation only. Raw source unchanged; zero volumes retained and flagged for later investigation."}
        p.unpersist()
    elif args.phase=="prices":
        summary=prices_audit(spark,F,T,out)
    elif args.phase=="sec":
        with client.get_object(Bucket=BUCKET,Key="metadata/sec/official-20261030/SEC_Filing_Inventory.csv")["Body"] as body:
            inventory=list(csv.DictReader(io.StringIO(body.read().decode("utf-8-sig"))))
        with client.get_object(Bucket=BUCKET,Key="metadata/sec/official-20261030/acquisition-status.json")["Body"] as body:
            receipt=json.load(body)
        hashes={r["accession"]:r["sha256"] for r in receipt["records"]}
        expected=spark.sparkContext.broadcast({r["accession"]:dict(r,sha256=hashes[r["accession"]]) for r in inventory})
        rows=(spark.read.format("binaryFile").load(ROOT+"/raw/sec/filings/*.txt").select("path","content").rdd.map(lambda r:sec_file(r,expected.value)).collect())
        details=[json.loads(x) for x in rows]
        summary={"filings":len(details),"unique_issuers":len(set(r["cik"] for r in details)),
                 "unique_primary_header_issuers":len(set(r["primary_header_cik"] for r in details)),
                 "multi_issuer_filings":sum(len(set(r["all_header_ciks"]))>1 for r in details),
                 "forms":dict(collections.Counter(r["form"] for r in details)),
                 "failed_files":[r for r in details if not all(r["checks"].values())],
                 "missing_acceptance_datetime":sum(r["missing_acceptance_datetime"] for r in details),
                 "invalid_report_period":sum(r["invalid_report_period"] for r in details),
                 "total_embedded_documents":sum(r["document_count"] for r in details),
                 "min_filing_date":min(r["filed_date"] for r in details),"max_filing_date":max(r["filed_date"] for r in details)}
        write_json(client,"evidence/task1/quality/"+args.run_id+"/sec-file-details.json",details)
    elif args.phase=="gdelt":
        rows=(spark.read.format("binaryFile").load(ROOT+"/raw/gdelt/archives/*.zip").select("path","content").rdd.map(gdelt_file).collect())
        details=[json.loads(x) for x in rows]
        counters=collections.Counter(); shapes=collections.Counter()
        for row in details:
            counters.update(row["counters"]); shapes.update(row["field_counts"])
        intervals=sorted([r for r in details if r["min_id"] is not None],key=lambda r:r["min_id"])
        overlaps=[]
        previous_max=None
        for r in intervals:
            if previous_max is not None and r["min_id"]<=previous_max: overlaps.append(r["file"])
            previous_max=r["max_id"] if previous_max is None else max(previous_max,r["max_id"])
        summary={"archives":len(details),"expanded_bytes":sum(r["expanded_bytes"] for r in details),"counters":dict(counters),"field_count_distribution":dict(shapes),
                 "event_date_min":min(r["event_date_min"] for r in details if r["event_date_min"]),
                 "event_date_max":max(r["event_date_max"] for r in details if r["event_date_max"]),
                 "dateadded_min":min(r["dateadded_min"] for r in details if r["dateadded_min"]),
                 "dateadded_max":max(r["dateadded_max"] for r in details if r["dateadded_max"]),
                 "archives_with_overlapping_event_id_ranges":overlaps,
                 "global_duplicate_check":"Proved by disjoint numeric ID ranges and within-file ID checks" if not overlaps else "Inconclusive across archives; exact duplicate shuffle required before claiming global uniqueness"}
        write_json(client,"evidence/task1/quality/"+args.run_id+"/gdelt-archive-details.json",details)
    else:
        paths=sorted(r.path for r in spark.read.format("binaryFile").load(ROOT+"/raw/wikinews/*.bz2").select("path").collect())
        schema="kind string, source string, page_id string, namespace string, revision_id string, timestamp string, in_scope boolean, missing_text boolean, deleted_text boolean, summary string"
        frame=spark.createDataFrame(spark.sparkContext.parallelize(paths,len(paths)).flatMap(wiki_records),schema)
        metadata=out+"/wikinews_revision_metadata"
        frame.write.mode("errorifexists").parquet(metadata)
        saved=spark.read.parquet(metadata)
        details=[json.loads(r.summary) for r in saved.where("kind = 'summary'").select("summary").collect()]
        revisions=saved.where("kind = 'revision'")
        dup=(revisions.where(F.col("revision_id").rlike("^[0-9]+$")).groupBy("revision_id")
             .agg(F.count("*").alias("n"),F.countDistinct("page_id").alias("pages")).where("n > 1"))
        dup_summary=dup.agg(F.count("*").alias("duplicate_revision_ids"),F.sum(F.col("n")-1).alias("extra_revision_rows"),F.sum(F.when(F.col("pages")>1,1).otherwise(0)).alias("ids_shared_by_different_pages")).first().asDict()
        counts=collections.Counter(); namespaces=collections.Counter()
        for d in details: counts.update(d["counters"]); namespaces.update(d["page_namespace_counts"])
        summary={"dumps":len(details),"counters":dict(counts),"page_namespace_counts":dict(namespaces),
                 "timestamp_min":min(d["min_revision_timestamp"] for d in details),"timestamp_max":max(d["max_revision_timestamp"] for d in details),
                 "revision_id_duplicates":{k:(v or 0) for k,v in dup_summary.items()},
                 "revision_metadata_hdfs":metadata,"scope_rule":"Namespace 0 article revisions timestamped 2013-01-01 through 2017-12-31 UTC; raw dumps unchanged.",
                 "page_id_duplicate_check":"Pending exact check; dump page-ID ranges retained for inspection"}
        write_json(client,"evidence/task1/quality/"+args.run_id+"/wikinews-dump-details.json",details)
        dup.write.mode("errorifexists").json(out+"/wiki_duplicate_revision_ids")
        # Preserve compact audit metadata outside ephemeral HDFS.
        subprocess.run(["hadoop","distcp","-update","-m","2",metadata,"s3://"+BUCKET+"/evidence/task1/quality/"+args.run_id+"/wikinews_revision_metadata"],check=True)
    summary.update({"phase":args.phase,"run_id":args.run_id,"completed_utc":datetime.now(timezone.utc).isoformat(),"elapsed_seconds":time.monotonic()-start,
                    "spark_version":spark.version,"raw_inputs_modified":False,"audit_scope":"Full staged source inputs; only aggregates and compact audit metadata collected on driver."})
    write_json(client,key,summary)
    print(json.dumps(summary,indent=2,default=str),flush=True)
    spark.stop()

if __name__=="__main__":
    main()
