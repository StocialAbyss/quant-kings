import argparse
import csv
from pathlib import Path
import hashlib
import json
import re
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

def inventory_records(inventory, manifest):
    originals = {Path(r['relative_path']).stem: r for r in manifest if r['relative_path'].startswith('sec/filings/')}
    with Path(inventory).open(newline='', encoding='utf-8-sig') as source:
        rows = list(csv.DictReader(source))
    if len(rows) != 311 or len({r['accession'] for r in rows}) != 311:
        raise ValueError('Expected the issued inventory of 311 distinct filings')
    if set(originals) != {r['accession'] for r in rows}:
        raise ValueError('SEC inventory and corpus manifest disagree')
    return [dict(r, s3_key=originals[r['accession']]['source_key'],
                 expected_bytes=originals[r['accession']]['bytes'],
                 expected_sha256=originals[r['accession']]['expected_sha256']) for r in rows]


def main():
    import boto3
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--contact", required=True)
    parser.add_argument("--region", default="ap-southeast-2")
    parser.add_argument("--inventory", type=Path, default=Path(__file__).resolve().parents[2] / "data/SEC_Filing_Inventory.csv")
    args = parser.parse_args()
    s3 = boto3.client("s3", region_name=args.region)
    manifest_path = Path(__file__).resolve().parents[2] / "evidence/task1/raw-manifest.jsonl"
    manifest = [json.loads(line) for line in manifest_path.read_text().splitlines() if line.strip()]
    report = {"filings": inventory_records(args.inventory, manifest)}
    records = []
    started = datetime.now(timezone.utc).isoformat()
    try:
        for row in report["filings"]:
            key = row["s3_key"]
            # Discover an existing object without fetching unrelated filings.
            objects = [o for page in s3.get_paginator("list_objects_v2").paginate(Bucket=args.bucket, Prefix=key)
                       for o in page.get("Contents", [])]
            existing = next((x for x in objects if x["Key"] == key), None)
            sha = hashlib.sha256()
            size = 0
            head = bytearray()
            tail = b""
            acquired = datetime.now(timezone.utc).isoformat()
            with tempfile.TemporaryFile() as temp:
                if existing:
                    response = s3.get_object(Bucket=args.bucket, Key=key, IfMatch=existing["ETag"])
                    stream = response["Body"]
                    origin = "existing_s3_object"
                else:
                    # Sequential requests; no proxy, mirror, or access-control workaround.
                    time.sleep(0.5)
                    request = urllib.request.Request(row["url"], headers={
                        "User-Agent": "SIT-Corpus/1.0 (academic research; contact: " + args.contact + ")",
                        "Accept-Encoding": "identity"
                    })
                    stream = urllib.request.urlopen(request, timeout=120)
                    origin = "sec_download"
                    response = {}
                try:
                    while True:
                        chunk = stream.read(1024 * 1024)
                        if not chunk:
                            break
                        sha.update(chunk)
                        size += len(chunk)
                        if len(head) < 65536:
                            head.extend(chunk[:65536-len(head)])
                        tail = (tail + chunk)[-65536:]
                        temp.write(chunk)
                finally:
                    stream.close()
                text = head.decode("latin-1")
                checks = {
                    "accession": bool(re.search(r"ACCESSION NUMBER:\s*" + re.escape(row["accession"]), text)),
                    "form": bool(re.search(r"CONFORMED SUBMISSION TYPE:\s*" + re.escape(row["form"]) + r"\s", text)),
                    "cik": bool(re.search(r"CENTRAL INDEX KEY:\s*0*" + str(int(row["cik"])) + r"\s", text)),
                    "filing_date": bool(re.search(r"FILED AS OF DATE:\s*" + row["filed_at"].replace("-", ""), text)),
                    "complete_submission": b"</SEC-DOCUMENT>" in tail,
                    "nonempty": size > 0
                }
                if not all(checks.values()):
                    raise ValueError("Header/completeness validation failed for " + key + ": " + str(checks))
                digest = sha.hexdigest()
                if size != row["expected_bytes"] or digest != row["expected_sha256"]:
                    raise ValueError("Downloaded SEC original differs from the corpus manifest: " + key)
                receipt_objects = [o for page in s3.get_paginator("list_objects_v2").paginate(Bucket=args.bucket, Prefix=key+".receipt.json")
                                   for o in page.get("Contents", [])]
                old_receipt = next((x for x in receipt_objects if x["Key"] == key+".receipt.json"), None)
                if old_receipt:
                    with s3.get_object(Bucket=args.bucket, Key=key+".receipt.json")["Body"] as body:
                        prior = json.load(body)
                    if prior.get("sha256") and prior["sha256"] != digest:
                        raise ValueError("Stored acquisition checksum mismatch: " + key)
                if not existing:
                    temp.seek(0)
                    # Conditional write preserves any object created by a concurrent run.
                    s3.put_object(Bucket=args.bucket, Key=key, Body=temp, ContentType="text/plain", IfNoneMatch="*")
                    receipt = dict(row, sha256=digest, bytes=size,
                                   acquisition_started_utc=acquired,
                                   acquisition_completed_utc=datetime.now(timezone.utc).isoformat(),
                                   checks=checks, expected_external_sha256_available=False)
                    s3.put_object(Bucket=args.bucket, Key=key+".receipt.json",
                                  Body=json.dumps(receipt, indent=2).encode(), ContentType="application/json")
                records.append(dict(accession=row["accession"], cik=row["cik"], form=row["form"],
                                    key=key, bytes=size, sha256=digest, origin=origin, checks=checks))
                print(str(len(records)) + "/311 " + row["accession"] + " " + origin, flush=True)
    finally:
        evidence = dict(started_utc=started, finished_utc=datetime.now(timezone.utc).isoformat(),
                        expected=311, verified=len(records), complete=len(records)==311, records=records)
        s3.put_object(Bucket=args.bucket, Key="metadata/sec/official-20261030/acquisition-status.json",
                      Body=json.dumps(evidence, indent=2).encode(), ContentType="application/json")
        print("Verified " + str(len(records)) + "/311. Progress saved in S3.", flush=True)

if __name__ == "__main__":
    main()

