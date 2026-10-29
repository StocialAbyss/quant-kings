"""Acquire SEC quarterly indexes and catalogue 2013-2017 10-K/10-Q candidates.

Indexes identify available filings; this does not select or download the final corpus.
"""
import argparse
import csv
from datetime import date
from pathlib import Path
import re
import time

from corpus import acquire, safe_path

FIELDS = ["cik", "accession", "form", "filed_date", "url", "path", "sha256",
          "company_name", "index_path"]
FILING_PATH = re.compile(r"edgar/data/(\d+)/(\d{10}-\d{2}-\d{6})\.txt")


def index_entries():
    return [{"source": "sec_index",
             "url": f"https://www.sec.gov/Archives/edgar/full-index/{year}/QTR{quarter}/master.idx",
             "path": f"data/raw/sec/indexes/{year}/QTR{quarter}/master.idx",
             "year": year, "quarter": quarter}
            for year in range(2013, 2018) for quarter in range(1, 5)]


def parse_index(path, item):
    """Parse SEC's pipe-delimited index, preserving issuer identity and provenance."""
    header_seen = False
    # Historical company names may contain Windows-1252 characters.
    with Path(path).open(encoding="cp1252", errors="strict") as handle:
        for line in handle:
            line = line.rstrip("\r\n")
            if not header_seen:
                header_seen = line == "CIK|Company Name|Form Type|Date Filed|Filename"
                continue
            if not line or set(line) == {"-"}:
                continue
            parts = line.split("|")
            if len(parts) != 5:
                raise ValueError(f"Unexpected index field count in {path}")
            cik, company, form, filed_text, filename = parts
            if form not in ("10-K", "10-Q"):
                continue
            filed = date.fromisoformat(filed_text)
            match = FILING_PATH.fullmatch(filename)
            if (not cik.isdigit() or not match or int(match[1]) != int(cik)
                    or filed.year != item["year"]
                    or (filed.month - 1) // 3 + 1 != item["quarter"]):
                raise ValueError(f"Invalid filing identity/date in {path}: {filename}")
            accession = match[2]
            yield {"cik": str(int(cik)), "accession": accession, "form": form,
                   "filed_date": filed_text,
                   "url": "https://www.sec.gov/Archives/" + filename,
                   "path": f"data/raw/sec/filings/{int(cik)}/{accession}.txt",
                   "sha256": "", "company_name": company,
                   "index_path": item["path"]}
    if not header_seen:
        raise ValueError(f"SEC index header missing; possible error response: {path}")


def write_catalogue(root):
    items = index_entries()
    missing = [item["path"] for item in items if not safe_path(root, item["path"]).is_file()]
    if missing:
        raise ValueError(f"Download all 20 quarterly indexes first; missing {len(missing)}.")
    destination = Path(root) / "data/sec-candidates.csv"
    if destination.exists():
        raise FileExistsError("Catalogue already exists; preserve or rename it before rerunning.")
    partial = destination.with_name(destination.name + ".part")
    # Publish only after every index parses successfully. An interrupted .part can be rebuilt.
    seen = set()
    count = 0
    with partial.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS)
        writer.writeheader()
        for item in items:
            for row in parse_index(safe_path(root, item["path"]), item):
                # A joint submission can be indexed under multiple registrant CIKs.
                # Preserve each association and its CIK-specific URL/destination.
                key = (row["cik"], row["accession"])
                if key in seen:
                    raise ValueError("Duplicate CIK/accession in indexes: " + "/".join(key))
                seen.add(key)
                writer.writerow(row)
                count += 1
    partial.rename(destination)
    return count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("download-indexes", "catalogue"))
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--user-agent", help="Project name and your real contact email.")
    parser.add_argument("--all", action="store_true", help="Download all 20 quarterly indexes.")
    args = parser.parse_args()
    root = args.project_root.resolve()
    if args.action == "catalogue":
        count = write_catalogue(root)
        print(f"Catalogued {count} candidate filing/registrant entries in data/sec-candidates.csv.")
        print("Candidates are not the selected corpus. Document selection in data/sec-filings.csv.")
        return
    if not args.user_agent or not re.search(r"\S+@\S+\.\S+", args.user_agent):
        parser.error("Provide --user-agent with project name and your real contact email.")
    items = index_entries()
    for item in items if args.all else items[:1]:
        print(acquire(root, item, args.user_agent), flush=True)
        # Catch HTML denial pages before treating an index as usable.
        list(parse_index(safe_path(root, item["path"]), item))
        time.sleep(1)


if __name__ == "__main__":
    main()
