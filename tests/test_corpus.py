"""Offline tests: no project downloads and no network requests."""
import io
import bz2
import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import corpus

CONFIG = json.loads((Path(__file__).resolve().parents[1] /
                     "config/corpus-sources.json").read_text(encoding="utf-8"))


class Response(io.BytesIO):
    def geturl(self):
        return "https://data.gdeltproject.org/events/20150701.export.CSV.zip"


class CorpusTests(unittest.TestCase):
    def test_catalogue_has_exact_daily_range_and_all_sources(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            items = corpus.entries(folder, CONFIG)
            events = [r for r in items if r["source"] == "gdelt"]
            self.assertEqual(len(events), 731)
            self.assertEqual(events[0]["archive_date"], "2015-07-01")
            self.assertEqual(events[-1]["archive_date"], "2017-06-30")
            report = corpus.inventory(folder, CONFIG, items)
            self.assertEqual(set(report["sources"]), set(corpus.SOURCES))
            self.assertFalse(report["sources"]["sec"]["local_files_complete"])
            self.assertFalse(report["task1_complete"])

    def test_rejects_destination_escape(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            with self.assertRaises(ValueError):
                corpus.safe_path(folder, "../outside.csv")
            with self.assertRaises(ValueError):
                corpus.safe_path(folder, "README.md")

    def test_existing_mismatch_does_not_overwrite(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            path = corpus.safe_path(folder, "data/raw/source.csv")
            path.parent.mkdir(parents=True)
            path.write_bytes(b"original")
            item = {"source": "prices", "path": "data/raw/source.csv", "sha256": "0" * 64}
            with self.assertRaises(ValueError):
                corpus.acquire(folder, item, "test")
            self.assertEqual(path.read_bytes(), b"original")

    def test_download_receipt_and_bad_archive(self):
        item = {"source": "gdelt", "path": "data/raw/gdelt/archives/day.zip",
                "url": "https://data.gdeltproject.org/events/20150701.export.CSV.zip"}
        data = io.BytesIO()
        with zipfile.ZipFile(data, "w") as archive:
            archive.writestr("day.CSV", "synthetic\\trow\n")
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            with patch("corpus.urlopen", return_value=Response(data.getvalue())):
                record = corpus.acquire(folder, item, "test")
            self.assertEqual(record["status"], "downloaded")
            self.assertTrue(corpus.safe_path(folder, item["path"] + ".receipt.json").exists())
            with patch("corpus.urlopen") as request:
                corpus.acquire(folder, item, "test")
                request.assert_not_called()
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            with patch("corpus.urlopen", return_value=Response(b"<html>Error</html>")):
                with self.assertRaises(zipfile.BadZipFile):
                    corpus.acquire(folder, item, "test")
            self.assertFalse(corpus.safe_path(folder, item["path"]).exists())

    def test_sec_rejects_success_status_error_page_and_checks_accession(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            path = corpus.safe_path(folder, "data/raw/sec/filing.txt.part")
            path.parent.mkdir(parents=True)
            item = {"source": "sec", "accession": "0001193125-13-000001"}
            path.write_bytes(b"<html>Request rate threshold exceeded</html>")
            with self.assertRaisesRegex(ValueError, "Expected an original SEC submission"):
                corpus.validate_file(path, item)
            path.write_bytes(b"<SEC-DOCUMENT>0001193125-13-000001.txt\n<SEC-HEADER>\n")
            self.assertEqual(len(corpus.validate_file(path, item)), 64)
            with self.assertRaisesRegex(ValueError, "accession missing"):
                corpus.validate_file(path, dict(item, accession="0001193125-13-000002"))

    def test_mirror_archive_checksum_size_and_canonical_provenance(self):
        data = bz2.compress(b"<mediawiki>Synthetic test only</mediawiki>")
        item = {"source": "wikinews", "path": "data/raw/wikinews/test.xml.bz2",
                "url": "https://wikipedia.c3sl.ufpr.br/enwikinews/test.xml.bz2",
                "canonical_url": "https://dumps.wikimedia.org/enwikinews/test.xml.bz2",
                "expected_bytes": len(data), "md5": hashlib.md5(data).hexdigest()}
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            with patch("corpus.urlopen", return_value=Response(data)):
                record = corpus.acquire(folder, item, "test")
            self.assertTrue(record["expected_md5_checked"])
            self.assertEqual(record["canonical_url"], item["canonical_url"])
            path = corpus.safe_path(folder, item["path"])
            with self.assertRaisesRegex(ValueError, "MD5 mismatch"):
                corpus.validate_file(path, dict(item, md5="0" * 32))


if __name__ == "__main__":
    unittest.main()
