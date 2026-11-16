"""Run and persist Task 2 on the EMR primary; never create cloud resources."""
import argparse
from collections import defaultdict
from datetime import datetime, timezone
import glob
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time
import traceback
import boto3

BUCKET = os.environ.get("QK_BUCKET", "")
RAW_ROOT = "/user/hadoop/quant-kings/raw"


def put(client, key, value):
    client.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(value, indent=2, default=str).encode(), ContentType="application/json")


def hdfs(*args):
    return subprocess.check_output(["hdfs", "dfs", *args], text=True)


def export_tree(client, source, destination):
    listing = hdfs("-ls", "-R", source)
    files = []
    for line in listing.splitlines():
        fields = line.split()
        if len(fields) < 8 or not fields[0].startswith("-"):
            continue
        path = fields[-1]
        key = destination + "/" + path.split(source + "/", 1)[1]
        with tempfile.TemporaryFile() as errors:
            process = subprocess.Popen(["hdfs", "dfs", "-cat", path], stdout=subprocess.PIPE, stderr=errors)
            try:
                client.upload_fileobj(process.stdout, BUCKET, key)
                if process.wait() != 0:
                    errors.seek(0)
                    raise RuntimeError(errors.read().decode(errors="replace")[-2000:])
            finally:
                process.stdout.close()
                if process.poll() is None:
                    process.terminate(); process.wait()
        files.append({"key": key, "bytes": int(fields[4])})
    return files


def restore(client, log_command):
    started = time.monotonic()
    if not BUCKET:
        raise ValueError("Set QK_BUCKET to the bucket containing the selected raw originals")
    manifest_path = Path(__file__).resolve().parents[2] / "evidence/task1/raw-manifest.jsonl"
    manifest = [json.loads(line) for line in manifest_path.read_text().splitlines() if line.strip()]
    if len(manifest) != 1045:
        raise ValueError("Unexpected selected corpus manifest")
    hdfs("-mkdir", "-p", "/user/hadoop/quant-kings/provenance")
    with tempfile.NamedTemporaryFile(mode="w") as handle:
        handle.write("\n".join(json.dumps(r) for r in manifest)+"\n"); handle.flush()
        hdfs("-put", "-f", handle.name, "/user/hadoop/quant-kings/provenance/raw-manifest.jsonl")
    groups = defaultdict(list)
    for row in manifest:
        groups[row["relative_path"].rsplit("/", 1)[0]].append(row)
    for name, rows in sorted(groups.items()):
        target = RAW_ROOT + "/" + name
        hdfs("-mkdir", "-p", target)
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt") as handle:
            handle.write("\n".join("s3://" + BUCKET + "/" + r["source_key"] for r in rows) + "\n")
            handle.flush()
            listing = "/user/hadoop/quant-kings/task2-stage-" + name.replace("/", "-") + ".txt"
            hdfs("-put", "-f", handle.name, listing)
            log_command("stage-" + name.replace("/", "-"), ["hadoop", "distcp", "-update", "-m", "2", "-f", listing, target])
    actual = {}
    for line in hdfs("-ls", "-R", RAW_ROOT).splitlines():
        p = line.split()
        if len(p) >= 8 and p[0].startswith("-"):
            actual[p[-1].split("/raw/", 1)[1]] = int(p[4])
    if actual != {r["relative_path"]: r["bytes"] for r in manifest}:
        raise ValueError("Restaged names/bytes differ from Task 1 selection")
    return {"files": len(manifest), "bytes": sum(r["bytes"] for r in manifest),
            "manifest_source": "evidence/task1/raw-manifest.jsonl", "staging_seconds": time.monotonic() - started,
            "names_and_sizes_match": True, "excluded_from_processing_time": True}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--stage-only", action="store_true")
    parser.add_argument("--archive-limit", type=int, default=731)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", args.run_id):
        raise ValueError("Unsafe run ID")
    if not 1 <= args.archive_limit <= 731:
        raise ValueError("Archive limit must be 1-731")
    home = Path(__file__).resolve().parent
    logs = home / ("logs-" + args.run_id)
    logs.mkdir(exist_ok=False)
    root = "/user/hadoop/quant-kings/task2/" + args.run_id
    database = "qk_t2_" + args.run_id.lower().replace("-", "_")
    prefix = "evidence/task2/" + args.run_id + "/"
    client = boto3.client("s3", region_name=os.environ.get("QK_REGION", "ap-southeast-2"))
    state = {"run_id": args.run_id, "started_utc": datetime.now(timezone.utc).isoformat(),
             "status": "running", "hdfs_root": root, "hive_database": database,
             "archive_limit": args.archive_limit, "stages": [], "commands": []}
    def save():
        put(client, prefix + "status.json", state)
    def command(name, argv):
        start = time.monotonic()
        print("START " + name, flush=True)
        state["commands"].append({"name": name, "argv": argv})
        save()
        path = logs / (name + ".log")
        with path.open("w") as output:
            process = subprocess.run(["/usr/bin/time", "-v", *argv], stdout=output, stderr=subprocess.STDOUT)
        stage = {"name": name, "seconds": time.monotonic() - start, "exit_code": process.returncode}
        state["stages"].append(stage)
        client.upload_file(str(path), BUCKET, prefix + "logs/" + path.name)
        save()
        print(json.dumps(stage), flush=True)
        if process.returncode:
            raise RuntimeError(name + " failed; " + path.read_text(errors="replace")[-5000:])
    try:
        save()
        if args.stage_only:
            state["staging"] = restore(client, command)
            integrity = logs / "integrity-summary.json"
            command("restore-sha256", ["spark-submit", "--master", "yarn", "--deploy-mode", "client",
                str(home / "verify_staged.py"), "--summary", str(integrity)])
            client.upload_file(str(integrity), BUCKET, prefix + "integrity-summary.json")
        else:
            hdfs("-mkdir", "-p", root)
            listing = sorted(p.split()[-1] for p in hdfs("-ls", RAW_ROOT + "/gdelt/archives/*.zip").splitlines() if p.startswith("-"))
            if len(listing) != 731:
                raise ValueError("Full original GDELT selection must be staged first")
            selected = listing[:args.archive_limit]
            with tempfile.NamedTemporaryFile(mode="w") as handle:
                handle.write("\n".join(selected) + "\n"); handle.flush()
                hdfs("-put", handle.name, root + "/archives.txt")
            client.put_object(Bucket=BUCKET, Key=prefix + "selected-archives.txt", Body=("\n".join(selected) + "\n").encode())
            processing_start = time.monotonic()
            jars = glob.glob("/usr/lib/hadoop-mapreduce/hadoop-streaming*.jar") + glob.glob("/usr/lib/hadoop/hadoop-streaming*.jar")
            if not jars:
                raise FileNotFoundError("Hadoop Streaming JAR not found")
            command("hadoop-streaming", ["hadoop", "jar", jars[0],
                "-D", "mapreduce.job.name=QuantKings-Task2-" + args.run_id,
                "-D", "mapreduce.input.lineinputformat.linespermap=10",
                "-D", "mapreduce.job.running.map.limit=4",
                "-D", "mapreduce.map.memory.mb=2048", "-D", "mapreduce.map.java.opts=-Xmx512m",
                "-D", "mapreduce.reduce.memory.mb=2048", "-D", "mapreduce.reduce.java.opts=-Xmx512m",
                "-D", "mapreduce.job.reduces=1", "-D", "mapreduce.output.textoutputformat.separator=",
                "-files", str(home / "gdelt_stream.py"),
                "-inputformat", "org.apache.hadoop.mapred.lib.NLineInputFormat",
                "-input", root + "/archives.txt", "-output", root + "/streaming",
                "-mapper", "python3 gdelt_stream.py mapper", "-reducer", "python3 gdelt_stream.py reducer"])
            command("hive-tez", ["hive", "--hivevar", "database=" + database,
                "--hivevar", "run_root=" + root, "-f", str(home / "02_task2_events.sql")])
            summary = logs / "preparation-summary.json"
            command("pyspark-features", ["spark-submit", "--master", "yarn", "--deploy-mode", "client",
                "--num-executors", "2", "--executor-cores", "2", "--executor-memory", "6g",
                str(home / "prepare_features.py"), "--root", root, "--database", database,
                "--config", str(home / "project.json"), "--expected-archives", str(args.archive_limit),
                "--summary", str(summary)])
            state["processing_seconds"] = time.monotonic() - processing_start
            state["preparation"] = json.loads(summary.read_text())
            client.upload_file(str(summary), BUCKET, prefix + "preparation-summary.json")
            state["exported_files"] = export_tree(client, root, "outputs/task2/" + args.run_id)
            all_logs = "\n".join(p.read_text(errors="replace") for p in logs.glob("*.log"))
            state["mapreduce_job_ids"] = sorted(set(re.findall(r"job_\d+_\d+", all_logs)))
            state["application_ids"] = sorted(set(re.findall(r"application_\d+_\d+", all_logs)))
            state["hive_query_ids"] = sorted(set(re.findall(r"hive_\d+_[a-zA-Z0-9_-]+", all_logs)))
            for app in state["application_ids"]:
                command("resource-" + app, ["yarn", "application", "-status", app])
        state["status"] = "completed"
        state["completed_utc"] = datetime.now(timezone.utc).isoformat()
    except Exception:
        state["status"] = "failed"
        state["error"] = traceback.format_exc()
        raise
    finally:
        save()
    print(json.dumps(state, indent=2, default=str), flush=True)


if __name__ == "__main__":
    main()

