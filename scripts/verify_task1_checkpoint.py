"""Offline consistency checks for the committed Task 1 corpus checkpoint."""
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[1]
    def read(path):
        return json.loads((root / path).read_text(encoding="utf-8"))
    def require(condition, message):
        if not condition:
            raise ValueError(message)
    source = root / "data/SEC_Filing_Inventory.csv"
    with source.open(encoding="utf-8-sig", newline="") as handle:
        official = list(csv.DictReader(handle))
    with (root / "data/sec-filings.csv").open(encoding="utf-8", newline="") as handle:
        projected = list(csv.DictReader(handle))
    selection = read("config/sec-selection.json")
    require(hashlib.sha256(source.read_bytes()).hexdigest() == selection["inventory_sha256"], "Official inventory bytes changed")
    require(len(official) == len(projected) == 311, "Expected 311 official submissions")
    require(len({r["accession"] for r in official}) == 311, "Repeated official accession")
    require(len({int(r["cik"]) for r in official}) == 303, "Expected 303 inventory issuers")
    require(Counter(r["form"] for r in official) == {"10-K": 156, "10-Q": 155}, "Unexpected forms")
    keyed = {r["accession"]: r for r in projected}
    require(len(keyed) == 311, "Repeated projected accession")
    for row in official:
        match = keyed[row["accession"]]
        require(all(match[k] == row[k] for k in ["cik", "form", "url", "company_name"]), "Projection differs: " + row["accession"])
        require(match["filed_date"] == row["filed_at"], "Projected date differs")
    manifest = [json.loads(line) for line in (root / "evidence/task1/raw-manifest.jsonl").read_text().splitlines() if line.strip()]
    require(len(manifest) == len({r["relative_path"] for r in manifest}) == 1045, "Manifest count/uniqueness failure")
    require(len({r["source_key"] for r in manifest}) == 1045, "Duplicate S3 key")
    require(Counter(r["relative_path"].split("/")[0] for r in manifest) == {"prices": 1, "gdelt": 731, "sec": 311, "wikinews": 2}, "Unexpected source counts")
    require(sum(r["bytes"] for r in manifest) == 13080675994, "Byte reconciliation failed")
    require(sum(r["expected_sha256"] is None for r in manifest) == 1, "Unexpected missing hashes")
    for row in manifest:
        path = row["relative_path"]
        require(not path.startswith("/") and ".." not in Path(path).parts and row["bytes"] > 0, "Invalid path/size")
        if path.startswith("sec/"):
            accession = Path(path).stem
            require(accession in keyed and row["expected_sha256"] == keyed[accession]["sha256"], "SEC receipt/projection differs")
    qa = read("evidence/task1/quality-summary-20261030.json")
    p = qa["prices_reconciliation"]
    require(p["raw_rows"] == p["project_scope_rows"] + qa["prices"]["outside_project_date_scope"], "Price scope reconciliation failed")
    require(p["project_scope_rows"] == p["candidate_usable_rows"] + p["project_scope_quality_flag_rows_union"], "Price flags reconciliation failed")
    g = qa["gdelt"]["counters"]
    require(g["rows"] == g["core_field_valid_rows"] + g["flagged_rows"], "GDELT reconciliation failed")
    require(qa["gdelt_duplicates"]["duplicate_ids"] == 0 and qa["sec"]["failed_files"] == [], "Final checks contain failures")
    require(qa["wikinews"]["revision_id_duplicates"]["duplicate_revision_ids"] == 0, "Duplicate revision IDs")
    require("Status: HEALTHY" in (root / "evidence/task1/hdfs-fsck-20261030.txt").read_text(), "Missing healthy final fsck")
    for name, expected in read("evidence/task1/script-sha256.json").items():
        require(hashlib.sha256((root / "scripts/task1" / name).read_bytes()).hexdigest() == expected, "Captured script bytes changed: " + name)
    print("PASS: official inventory, 1,045-file manifest, hashes and audit reconciliation. No AWS calls made.")


if __name__ == "__main__":
    main()
