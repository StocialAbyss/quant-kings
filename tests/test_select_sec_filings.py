"""SEC selection tests using synthetic metadata only."""
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import select_sec_filings as selection


def candidates():
    rows = []
    for year in range(2013, 2018):
        for form_index, form in enumerate(("10-K", "10-Q")):
            for n in range(3):
                cik = str(1000 + (year - 2013) * 10 + form_index * 3 + n)
                accession = f"0000001000-{year % 100:02d}-{form_index * 3 + n:06d}"
                rows.append({"cik": cik, "accession": accession, "form": form,
                             "filed_date": f"{year}-02-01", "sha256": "",
                             "url": f"https://www.sec.gov/Archives/edgar/data/{cik}/{accession}.txt",
                             "path": f"data/raw/sec/filings/{cik}/{accession}.txt",
                             "company_name": "Synthetic", "index_path": "synthetic.idx"})
    return rows


class SelectionTests(unittest.TestCase):
    def test_balanced_and_independent_of_catalogue_order(self):
        rows = candidates()
        a, _, stats = selection.select_rows(rows, per_stratum=2)
        b, _, _ = selection.select_rows(list(reversed(rows)), per_stratum=2)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 20)
        self.assertEqual(len({r["accession"] for r in a}), 20)
        self.assertEqual(set(stats["selected_by_year_form"].values()), {2})

    def test_joint_submission_is_acquired_once_with_associations_preserved(self):
        rows = candidates()
        extra = dict(rows[0], cik="9999")
        extra["url"] = extra["url"].replace("/1000/", "/9999/")
        extra["path"] = extra["path"].replace("/1000/", "/9999/")
        rows.append(extra)
        chosen, associations, stats = selection.select_rows(rows, per_stratum=3)
        self.assertEqual(len(chosen), 30)
        self.assertEqual(len(associations), 31)
        self.assertEqual(stats["candidate_unique_submissions"], 30)

    def test_existing_selection_is_preserved_and_same_rerun_is_safe(self):
        with tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parents[1]) as folder:
            root = Path(folder)
            (root / "config").mkdir()
            (root / "config/corpus-sources.json").write_text(json.dumps({"sec": {}}))
            catalogue = root / "candidates.csv"
            catalogue.write_text(selection.csv_text(candidates(), selection.FIELDS))
            selection.prepare_selection(root, catalogue, per_stratum=1)
            manifest = root / "data/sec-filings.csv"
            original = manifest.read_bytes()
            selection.prepare_selection(root, catalogue, per_stratum=1)
            self.assertEqual(manifest.read_bytes(), original)
            with self.assertRaises(FileExistsError):
                selection.prepare_selection(root, catalogue, per_stratum=2)
            self.assertEqual(manifest.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
