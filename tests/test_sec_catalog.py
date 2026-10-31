"""Offline SEC index tests; no live requests or project filings."""
from pathlib import Path
import csv
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import sec_catalog


class SecCatalogueTests(unittest.TestCase):
    def parse(self, text):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            path = Path(folder) / "master.idx"
            path.write_text(text, encoding="cp1252")
            return list(sec_catalog.parse_index(path, {"year": 2013, "quarter": 1,
                                                       "path": "data/raw/sec/indexes/test.idx"}))

    def test_filters_forms_and_preserves_filing_identity(self):
        rows = self.parse("Description: Master Index\n"
                          "CIK|Company Name|Form Type|Date Filed|Filename\n---\n"
                          "320193|APPLE INC|10-K|2013-02-01|edgar/data/320193/0001193125-13-000001.txt\n"
                          "320193|APPLE INC|8-K|2013-02-02|edgar/data/320193/0001193125-13-000002.txt\n")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["cik"], "320193")
        # Submission-agent CIK in accession may differ from the issuer's CIK.
        self.assertEqual(rows[0]["accession"], "0001193125-13-000001")
        self.assertEqual(rows[0]["sha256"], "")

    def test_rejects_error_pages_and_out_of_period_rows(self):
        with self.assertRaises(ValueError):
            self.parse("<html>Access Denied</html>")
        with self.assertRaises(ValueError):
            self.parse("CIK|Company Name|Form Type|Date Filed|Filename\n"
                       "320193|APPLE INC|10-Q|2014-02-01|edgar/data/320193/0001193125-14-000001.txt\n")

    def test_catalogue_preserves_joint_filing_registrants(self):
        item = sec_catalog.index_entries()[0]
        accession = "0001445305-13-000414"
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            root = Path(folder)
            index = root / item["path"]
            index.parent.mkdir(parents=True)
            index.write_text("CIK|Company Name|Form Type|Date Filed|Filename\n" + "".join(
                f"{cik}|{company}|10-K|2013-03-01|edgar/data/{cik}/{accession}.txt\n"
                for cik, company in [("1002910", "AMEREN CORP"),
                                     ("100826", "UNION ELECTRIC CO"),
                                     ("18654", "Ameren Illinois Co")]), encoding="cp1252")
            with patch.object(sec_catalog, "index_entries", return_value=[item]):
                self.assertEqual(sec_catalog.write_catalogue(root), 3)
            with (root / "data/sec-candidates.csv").open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual({r["cik"] for r in rows}, {"1002910", "100826", "18654"})
            self.assertEqual({r["accession"] for r in rows}, {accession})
            self.assertEqual(len({r["url"] for r in rows}), 3)
            self.assertEqual(len({r["path"] for r in rows}), 3)
            self.assertFalse((root / "data/sec-candidates.csv.part").exists())

    def test_repeated_same_registrant_does_not_publish_partial_catalogue(self):
        item = sec_catalog.index_entries()[0]
        row = ("1002910|AMEREN CORP|10-K|2013-03-01|"
               "edgar/data/1002910/0001445305-13-000414.txt\n")
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            root = Path(folder)
            index = root / item["path"]
            index.parent.mkdir(parents=True)
            index.write_text("CIK|Company Name|Form Type|Date Filed|Filename\n" + row * 2,
                             encoding="cp1252")
            with patch.object(sec_catalog, "index_entries", return_value=[item]):
                with self.assertRaisesRegex(ValueError, "Duplicate CIK/accession"):
                    sec_catalog.write_catalogue(root)
            self.assertFalse((root / "data/sec-candidates.csv").exists())


if __name__ == "__main__":
    unittest.main()
