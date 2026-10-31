import json, os, subprocess, tempfile, time
from datetime import datetime, timezone
import boto3

BUCKET = "quant-kings-corpus-043472819396-ap-southeast-2-an"
ROOT = "/user/hadoop/quant-kings"
s3 = boto3.client("s3", region_name="ap-southeast-2")

def run(*args):
    return subprocess.run(args, check=True, text=True, stdout=subprocess.PIPE).stdout

def read_json(key):
    with s3.get_object(Bucket=BUCKET, Key=key)["Body"] as body:
        return json.load(body)

def objects(prefix):
    return [o for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix) for o in page.get("Contents", [])]

def main():
    start = time.monotonic()
    sec = read_json("metadata/sec/official-20261030/acquisition-status.json")
    if not sec["complete"] or len(sec["records"]) != 311:
        raise ValueError("Official SEC acquisition is incomplete")
    groups = {
        "prices": [o for o in objects("raw/raw/all_stocks_5yr.csv") if o["Key"] == "raw/raw/all_stocks_5yr.csv"],
        "gdelt/archives": [o for o in objects("raw/raw/gdelt/archives/") if o["Key"].endswith(".zip")],
        "sec/filings": [{"Key":r["key"], "Size":r["bytes"], "sha256":r["sha256"]} for r in sec["records"]],
        "wikinews": [o for o in objects("raw/raw/wikinews/") if o["Key"].endswith(".bz2")]
    }
    expected = {"prices":1, "gdelt/archives":731, "sec/filings":311, "wikinews":2}
    manifest = []
    run("hdfs", "dfs", "-mkdir", "-p", ROOT+"/provenance")
    for name, files in groups.items():
        if len(files) != expected[name] or any(o["Size"] <= 0 for o in files):
            raise ValueError("Unexpected count or empty object: "+name)
        for o in files:
            digest = o.get("sha256")
            if name in ["gdelt/archives", "wikinews"]:
                receipt = read_json(o["Key"]+".receipt.json")
                if receipt["bytes"] != o["Size"]:
                    raise ValueError("Receipt size mismatch: "+o["Key"])
                digest = receipt["sha256"]
            relative = name+"/"+o["Key"].rsplit("/",1)[-1]
            manifest.append({"relative_path":relative,"source_key":o["Key"],"bytes":o["Size"],"expected_sha256":digest})
        target = ROOT+"/raw/"+name
        run("hdfs", "dfs", "-mkdir", "-p", target)
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt") as f:
            f.write("\n".join("s3://"+BUCKET+"/"+o["Key"] for o in files)+"\n")
            f.flush()
            listing = ROOT+"/provenance/"+name.replace("/","-")+"-sources.txt"
            run("hdfs", "dfs", "-put", "-f", f.name, listing)
            # Staging only: two concurrent copy maps, no transformation or concatenation.
            subprocess.run(["hadoop","distcp","-update","-m","2","-f",listing,target],check=True)
    with tempfile.NamedTemporaryFile(mode="w", suffix=".jsonl") as f:
        f.write("\n".join(json.dumps(r) for r in manifest)+"\n")
        f.flush()
        run("hdfs", "dfs", "-put", "-f", f.name, ROOT+"/provenance/raw-manifest.jsonl")
    listing = run("hdfs", "dfs", "-ls", "-R", ROOT+"/raw")
    actual = {}
    for line in listing.splitlines():
        parts = line.split()
        if len(parts) >= 8 and parts[0].startswith("-"):
            actual[parts[-1].split("/raw/",1)[1]] = int(parts[4])
    wanted = {r["relative_path"]:r["bytes"] for r in manifest}
    if actual != wanted:
        raise ValueError("HDFS file names/sizes differ from selected S3 inputs")
    elapsed = time.monotonic()-start
    summary = {"completed_utc":datetime.now(timezone.utc).isoformat(),"files":len(manifest),
               "bytes":sum(r["bytes"] for r in manifest),"staging_seconds":elapsed,
               "expected_counts":expected,"hdfs_names_and_sizes_match":True,
               "full_hash_validation":"pending","hdfs_root":ROOT}
    s3.put_object(Bucket=BUCKET,Key="evidence/task1/staging-summary.json",Body=json.dumps(summary,indent=2).encode(),ContentType="application/json")
    print(json.dumps(summary,indent=2),flush=True)

if __name__ == "__main__":
    main()
