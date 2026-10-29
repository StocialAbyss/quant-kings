"""Offline SEC index tests; no live requests or project filings."""
from pathlib import Path
import sys
import tempfile
import unittest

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


if __name__ == "__main__":
    unittest.main()
