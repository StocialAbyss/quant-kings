"""Plan, acquire and inventory four raw sources. No financial-table processing."""
import argparse
import csv
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import time
from urllib.parse import urlparse
from urllib.request import Request, urlopen
import zipfile

SOURCES = ("prices", "gdelt", "sec", "wikinews")
ALLOWED_HOSTS = {"raw.githubusercontent.com", "data.gdeltproject.org",
                 "www.sec.gov", "dumps.wikimedia.org", "wikipedia.c3sl.ufpr.br"}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def safe_path(root, relative):
    root = Path(root).resolve()
    path = (root / relative).resolve()
    if not path.is_relative_to(root / "data" / "raw"):
        raise ValueError("Raw destinations must stay inside data/raw: " + relative)
    return path


def checksum(path, algorithm="sha256"):
    digest = hashlib.new(algorithm)
    with Path(path).open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def entries(root, config):
    result = [{"source": "prices", **config["prices"]["file"]}]
    day = date.fromisoformat(config["gdelt"]["start"])
    end = date.fromisoformat(config["gdelt"]["end"])
    while day <= end:
        name = day.strftime("%Y%m%d") + ".export.CSV.zip"
        result.append({"source": "gdelt", "url": config["gdelt"]["base_url"] + name,
                       "path": "data/raw/gdelt/archives/" + name,
                       "archive_date": day.isoformat()})
        day += timedelta(days=1)
    manifest = Path(root) / config["sec"]["filing_manifest"]
    if manifest.exists():
        with manifest.open(newline="", encoding="utf-8-sig") as handle:
            reader = csv.DictReader(handle)
            required = {"cik", "accession", "form", "filed_date", "url", "path", "sha256"}
            if not required.issubset(reader.fieldnames or []):
                raise ValueError("SEC manifest is missing required columns.")
            for row in reader:
                if row["form"] not in ("10-K", "10-Q"):
                    raise ValueError("SEC manifest must identify the selected 10-K/10-Q filings.")
                filed = date.fromisoformat(row["filed_date"])
                if not 2013 <= filed.year <= 2017:
                    raise ValueError("Unexpected SEC filing year; verify the documented selection.")
                result.append({"source": "sec", **row})
    result.extend({"source": "wikinews", **item} for item in config["wikinews"]["files"])
    paths = [item["path"] for item in result]
    if len(paths) != len(set(paths)):
        raise ValueError("Duplicate raw destination paths in corpus selection.")
    for item in result:
        safe_path(root, item["path"])
        parsed = urlparse(item["url"])
        if parsed.scheme != "https" or parsed.hostname not in ALLOWED_HOSTS:
            raise ValueError("Use a configured HTTPS source or documented mirror URL: " + item["url"])
    return result


def validate_file(path, item):
    actual = checksum(path)
    expected = item.get("sha256", "").strip().lower()
    if expected and actual != expected:
        raise ValueError("SHA-256 mismatch; original file left unchanged: " + str(path))
    expected_md5 = item.get("md5", "").strip().lower()
    if expected_md5 and checksum(path, "md5") != expected_md5:
        raise ValueError("MD5 mismatch against the published checksum copy: " + str(path))
    expected_size = item.get("expected_bytes")
    if expected_size is not None and path.stat().st_size != expected_size:
        raise ValueError("Unexpected bytes: " + str(path))
    if item.get("source") == "sec":
        with path.open("rb") as handle:
            prefix = handle.read(256 * 1024)
        if b"<SEC-DOCUMENT>" not in prefix or b"<SEC-HEADER>" not in prefix:
            raise ValueError("Expected an original SEC submission; possible HTML denial/error response.")
        if item.get("accession") and item["accession"].encode("ascii") not in prefix:
            raise ValueError("SEC accession missing from submission header.")
    if path.name.endswith(".zip"):
        with zipfile.ZipFile(path) as archive:
            if not archive.infolist():
                raise ValueError("Empty ZIP archive.")
        # Structure only: full CRC and parsed-row checks belong to the raw quality stage.
    elif path.name.endswith(".bz2"):
        with path.open("rb") as handle:
            if handle.read(3) != b"BZh":
                raise ValueError("Expected a bzip2 archive, not an HTML error response.")
    return actual


def acquire(root, item, user_agent):
    target = safe_path(root, item["path"])
    receipt = target.with_name(target.name + ".receipt.json")
    if target.exists():
        digest = validate_file(target, item)
        return {"source": item["source"], "path": item["path"], "status": "existing_checked",
                "bytes": target.stat().st_size, "sha256": digest,
                "note": "Existing bytes checked; original acquisition time not inferred."}
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(target.name + ".part")
    request = Request(item["url"], headers={"User-Agent": user_agent})
    started = utc_now()
    with urlopen(request, timeout=90) as response, partial.open("wb") as handle:
        final_url = response.geturl()
        if urlparse(final_url).hostname not in ALLOWED_HOSTS:
            raise ValueError("Unapproved redirect; review source before retrying.")
        while True:
            block = response.read(1024 * 1024)
            if not block:
                break
            handle.write(block)
    digest = validate_file(partial, {**item, "path": item["path"]})
    # Validate archive format against the intended filename, not the .part suffix.
    if target.name.endswith(".zip"):
        with zipfile.ZipFile(partial) as archive:
            if not archive.infolist():
                raise ValueError("Empty ZIP archive.")
    if target.name.endswith(".bz2"):
        with partial.open("rb") as handle:
            if handle.read(3) != b"BZh":
                raise ValueError("Expected bzip2 data.")
    if target.exists():
        raise FileExistsError("Destination appeared during download; refusing replacement.")
    partial.rename(target)
    record = {"source": item["source"], "path": item["path"], "url": item["url"],
              "canonical_url": item.get("canonical_url", item["url"]),
              "resolved_url": final_url, "status": "downloaded", "bytes": target.stat().st_size,
              "sha256": digest, "acquisition_started_utc": started,
              "acquisition_completed_utc": utc_now(),
              "quality_scope": "SHA-256; expected hashes/size and archive or SEC header checks when configured. Full raw quality pending.",
              "expected_sha256_available": bool(item.get("sha256")),
              "expected_md5_checked": bool(item.get("md5")),
              "expected_md5": item.get("md5"),
              "checksums_url": item.get("checksums_url")}
    receipt.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return record


def inventory(root, config, items):
    rows = []
    for item in items:
        path = safe_path(root, item["path"])
        row = {"source": item["source"], "path": item["path"], "url": item["url"],
               "canonical_url": item.get("canonical_url", item["url"])}
        if path.exists():
            try:
                row.update(status="present", bytes=path.stat().st_size,
                           sha256=validate_file(path, item))
            except (ValueError, zipfile.BadZipFile) as error:
                row.update(status="invalid", error=str(error))
        else:
            row["status"] = "missing"
        rows.append(row)
    groups = {}
    for source in SOURCES:
        selected = [r for r in rows if r["source"] == source]
        groups[source] = {
            "selection_confirmed": config[source]["selection_confirmed"],
            "catalogued_files": len(selected),
            "present_files": sum(r["status"] == "present" for r in selected),
            "missing_files": sum(r["status"] == "missing" for r in selected),
            "invalid_files": sum(r["status"] == "invalid" for r in selected),
            "measured_bytes": sum(r.get("bytes", 0) for r in selected),
            "local_files_complete": bool(selected)
                and config[source]["selection_confirmed"]
                and all(r["status"] == "present" for r in selected),
        }
    return {"created_at_utc": utc_now(), "sources": groups, "files": rows,
            "task1_complete": False,
            "note": "Local inventory only. HDFS staging, full raw-quality checks and evidence "
                    "are still required; file presence alone never completes Task 1."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("plan", "download", "inventory"))
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--source", choices=SOURCES)
    size = parser.add_mutually_exclusive_group()
    size.add_argument("--limit", type=int, default=None)
    size.add_argument("--all", action="store_true", help="Acquire the complete confirmed source.")
    parser.add_argument("--sec-user-agent", help="Project name and your real contact email.")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    root = args.project_root.resolve()
    config = json.loads((root / "config/corpus-sources.json").read_text(encoding="utf-8"))
    items = entries(root, config)
    if args.action == "plan":
        print(json.dumps({s: {"catalogued_files": sum(i["source"] == s for i in items),
                             "selection_confirmed": config[s]["selection_confirmed"],
                             "status": config[s]["status"]} for s in SOURCES}, indent=2))
        return
    if args.action == "inventory":
        report = inventory(root, config, items)
        if args.report:
            destination = (root / args.report).resolve()
            if not destination.is_relative_to(root / "evidence"):
                raise ValueError("Inventory reports must stay inside evidence/.")
            if destination.exists():
                raise FileExistsError("Use a new report filename to preserve earlier evidence.")
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report["sources"], indent=2))
        return
    if not args.source:
        parser.error("download requires --source")
    if not config[args.source]["selection_confirmed"]:
        parser.error("Selection is unconfirmed. Record the selected files and scope first.")
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")
    chosen = [item for item in items if item["source"] == args.source]
    if not chosen:
        parser.error("No files catalogued for this source.")
    if args.source == "sec" and not args.sec_user_agent:
        parser.error("SEC downloads require --sec-user-agent with project name/contact email.")
    agent = args.sec_user_agent or "SIT-Stock-Volatility-Corpus/1.0"
    failures = 0
    for item in chosen if args.all else chosen[:args.limit or 3]:
        try:
            print(json.dumps(acquire(root, item, agent)), flush=True)
        except Exception as error:
            failures += 1
            print(json.dumps({"source": item["source"], "path": item["path"],
                              "status": "failed", "error": str(error)}), flush=True)
        time.sleep(1.0 if args.source == "sec" else 0.2)
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
