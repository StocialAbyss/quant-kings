import argparse
import hashlib
import json
import re
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
import boto3

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--contact", required=True)
    args = parser.parse_args()
    s3 = boto3.client("s3", region_name="ap-southeast-2")
    report_key = "metadata/sec/official-20261030/reconciliation.json"
    with s3.get_object(Bucket=args.bucket, Key=report_key)["Body"] as body:
        report = json.load(body)
    records = []
    started = datetime.now(timezone.utc).isoformat()
    try:
        for row in report["filings"]:
            key = row["s3_key"]
            # Discover an existing object without fetching unrelated filings.
            objects = s3.list_objects_v2(Bucket=args.bucket, Prefix=key).get("Contents", [])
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
                receipt_objects = s3.list_objects_v2(Bucket=args.bucket, Prefix=key+".receipt.json").get("Contents", [])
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
