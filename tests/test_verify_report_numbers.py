"""The report's headline numbers must match the submitted evidence (scripts/verify_report_numbers.py)."""
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts'))
import verify_report_numbers as v  # noqa: E402

EVIDENCE = ROOT / 'evidence' / 'project' / 'final-full-ref-1' / 'downside-train.json'


@unittest.skipUnless(EVIDENCE.exists(), 'final-run evidence not present')
class ReportNumbersTests(unittest.TestCase):
    def test_every_report_number_matches_evidence(self):
        rows = v.run()
        self.assertGreaterEqual(len(rows), 60)
        bad = [(r['claim'], r['report'], r['recomputed']) for r in rows if not r['match']]
        self.assertEqual(bad, [])

    def test_every_cited_source_exists(self):
        for r in v.run():
            src = r['source']
            found = any(ROOT.glob(src)) if '*' in src else (ROOT / src).exists()
            self.assertTrue(found, src)


if __name__ == '__main__':
    unittest.main()
