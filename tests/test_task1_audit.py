"""Offline regressions: SEC joint filers and overlapping GDELT quality flags."""
import hashlib
import importlib.util
import io
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
import zipfile

spec = importlib.util.spec_from_file_location("task1_raw_v2", Path(__file__).resolve().parents[1] / "scripts/task1/raw_quality_audit_v2.py")
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)


class Task1AuditRegressionTests(unittest.TestCase):
    def test_inventory_cik_can_be_second_header_issuer(self):
        accession = "0000000001-13-000001"
        body = ("<SEC-DOCUMENT>\n<SEC-HEADER>\nACCESSION NUMBER: " + accession + "\n"
                "CONFORMED SUBMISSION TYPE: 10-Q\nFILED AS OF DATE: 20130114\n"
                "<ACCEPTANCE-DATETIME>20130114120000\nCONFORMED PERIOD OF REPORT: 20121231\n"
                "CENTRAL INDEX KEY: 0000000001\nCENTRAL INDEX KEY: 0000000002\n"
                "</SEC-HEADER>\n<DOCUMENT>\n<TYPE>10-Q\n</DOCUMENT>\n</SEC-DOCUMENT>\n").encode()
        target = {accession: {"cik": "0000000002", "form": "10-Q", "filed_at": "2013-01-14", "sha256": hashlib.sha256(body).hexdigest()}}
        row = SimpleNamespace(path="/raw/" + accession + ".txt", content=body)
        result = json.loads(audit.sec_file(row, target))
        self.assertTrue(all(result["checks"].values()))
        self.assertEqual(result["primary_header_cik"], "0000000001")
        target[accession]["cik"] = "0000000003"
        self.assertFalse(json.loads(audit.sec_file(row, target))["checks"]["cik_matches"])

    def test_multiple_field_flags_count_as_one_flagged_row(self):
        fields = [""] * 58
        for index, value in {0:"1",1:"20150701",25:"1",26:"010",29:"1",30:"0",31:"1",32:"1",33:"1",34:"0",56:"20150701",57:"citation"}.items():
            fields[index] = value
        bad = list(fields)
        bad[0] = "2"; bad[26] = "invalid"; bad[30] = ""
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as archive:
            archive.writestr("20150701.export.CSV", "\t".join(fields) + "\n" + "\t".join(bad) + "\n")
        result = json.loads(audit.gdelt_file(SimpleNamespace(path="/raw/20150701.export.CSV.zip", content=buf.getvalue())))
        counts = result["counters"]
        self.assertEqual((counts["rows"], counts["core_field_valid_rows"], counts["flagged_rows"]), (2, 1, 1))
        self.assertEqual((counts["invalid_event_code"], counts["invalid_goldstein"]), (1, 1))
        self.assertEqual(counts["blank_actor1_country"], 2)


if __name__ == "__main__":
    unittest.main()
