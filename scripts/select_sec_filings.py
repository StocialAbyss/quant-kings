"""Select a bounded, reproducible SEC document-processing corpus from index metadata.

No price data or prediction outcomes are used. This does not establish ticker links.
"""
import argparse
from collections import Counter, defaultdict
import csv
from datetime import date
import hashlib
import io
import json
from pathlib import Path
import re

from corpus import checksum
from sec_catalog import FIELDS

MANIFEST_FIELDS = FIELDS[:7]
YEARS = range(2013, 2018)
FORMS = ("10-K", "10-Q")


def select_rows(rows, per_stratum=30, seed="2006"):
    if per_stratum < 1:
        raise ValueError("per_stratum must be positive")
    groups = defaultdict(list)
    seen = set()
    for row in rows:
        filed = date.fromisoformat(row["filed_date"])
        if filed.year not in YEARS or row["form"] not in FORMS:
            raise ValueError("Catalogue contains a form/date outside the declared scope")
        cik, accession = row["cik"], row["accession"]
        if not cik.isdigit() or not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession):
            raise ValueError("Invalid CIK/accession in catalogue")
        if row["url"] != f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{accession}.txt":
            raise ValueError("Unexpected SEC source URL")
        if row["path"] != f"data/raw/sec/filings/{int(cik)}/{accession}.txt":
            raise ValueError("Unexpected raw filing destination")
        key = (int(cik), accession)
        if key in seen:
            raise ValueError("Repeated CIK/accession in catalogue")
        seen.add(key)
        groups[accession].append(dict(row))

    buckets = defaultdict(list)
    for accession, registrants in groups.items():
        # Keep all associations, but acquire a submission once through one index URL.
        representative = min(registrants, key=lambda r: int(r["cik"]))
        buckets[(date.fromisoformat(representative["filed_date"]).year,
                 representative["form"])].append(representative)
    selected = []
    for year in YEARS:
        for form in FORMS:
            available = buckets[(year, form)]
            if len(available) < per_stratum:
                raise ValueError(f"Insufficient unique submissions for {year} {form}")
            def rank(row):
                digest = hashlib.sha256((str(seed) + "|" + row["accession"]).encode()).hexdigest()
                return digest, row["accession"]
            selected.extend(sorted(available, key=rank)[:per_stratum])
    selected.sort(key=lambda r: (r["filed_date"], r["accession"]))
    associations = [r for chosen in selected for r in
                    sorted(groups[chosen["accession"]], key=lambda r: int(r["cik"]))]
    stats = {"candidate_registrant_entries": len(seen), "candidate_unique_submissions": len(groups),
             "selected_unique_submissions": len(selected),
             "selected_primary_ciks": len({r["cik"] for r in selected}),
             "selected_associated_ciks": len({r["cik"] for r in associations}),
             "selected_registrant_associations": len(associations),
             "selected_by_year_form": dict(sorted(Counter(
                 r["filed_date"][:4] + "/" + r["form"] for r in selected).items()))}
    return selected, associations, stats


def csv_text(rows, fields):
    out = io.StringIO(newline="")
    writer = csv.DictWriter(out, fieldnames=fields, extrasaction="ignore", lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def prepare_selection(root, catalogue, per_stratum=30, seed="2006"):
    root = Path(root).resolve()
    catalogue = Path(catalogue).resolve()
    with catalogue.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if not set(FIELDS).issubset(reader.fieldnames or []):
            raise ValueError("Use the complete SEC candidate catalogue")
        chosen, associations, stats = select_rows(reader, per_stratum, seed)
    report = {"rule_version": 1, "seed": str(seed), "per_year_form": per_stratum,
              "years": list(YEARS), "forms": list(FORMS),
              "method": "Within each filing-year/form bucket, take the smallest SHA-256(seed|accession) ranks.",
              "joint_filings": "One submission per accession; lowest numeric CIK supplies its acquisition URL. Retain all indexed registrant associations separately.",
              "scope": "Document-processing sample from the SEC source; no historical ticker linkage or market representativeness is established.",
              "source_catalogue_sha256": checksum(catalogue),
              "raw_filing_downloads_verified": False,
              "reference_workload_note": "This project sample is not the brief's reference 311-filings/303-issuers collection.",
              **stats}
    outputs = {"data/sec-filings.csv": csv_text(chosen, MANIFEST_FIELDS),
               "data/sec-filing-registrants.csv": csv_text(associations, FIELDS),
               "config/sec-selection.json": json.dumps(report, indent=2) + "\n"}
    # Check every destination before changing any reviewed selection.
    for relative, text in outputs.items():
        target = root / relative
        if target.exists():
            old = target.read_text(encoding="utf-8-sig")
            empty_manifest = relative == "data/sec-filings.csv" and old.strip() == ",".join(MANIFEST_FIELDS)
            if old != text and not empty_manifest:
                raise FileExistsError("Existing selection differs; preserve it before changing scope: " + relative)
    config_path = root / "config/corpus-sources.json"
    config = json.loads(config_path.read_text(encoding="utf-8"))
    config["sec"].update(selection_confirmed=True,
                         status=f"Selected {len(chosen)} unique submissions by filing year/form; original filing downloads still pending.",
                         selection_record="config/sec-selection.json",
                         registrant_associations="data/sec-filing-registrants.csv")
    outputs["config/corpus-sources.json"] = json.dumps(config, indent=2) + "\n"
    for relative, text in outputs.items():
        target = root / relative
        if target.exists() and target.read_text(encoding="utf-8-sig") == text:
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        partial = target.with_name(target.name + ".part")
        with partial.open("w", encoding="utf-8", newline="") as handle:  # Path.write_text(newline=) needs 3.10; EMR has 3.9
            handle.write(text)
        partial.replace(target)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--catalogue", type=Path)
    parser.add_argument("--per-stratum", type=int, default=30)
    parser.add_argument("--seed", default="2006")
    args = parser.parse_args()
    root = args.project_root.resolve()
    report = prepare_selection(root, args.catalogue or root / "data/sec-candidates.csv",
                               args.per_stratum, args.seed)
    print(json.dumps(report, indent=2))
    print("Selection manifest prepared. Original filing documents have not been downloaded by this command.")


if __name__ == "__main__":
    main()
