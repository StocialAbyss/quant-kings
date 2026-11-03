"""Synthetic edge-case tests for the price audit Streaming job.

Runs mapper -> sort -> reducer as Hadoop Streaming would (byte-order sort
on ticker then date, done in Python so it also runs on Windows) and checks every raw row is classified once.
Run from the repo root: python3 -m unittest tests/test_price_audit_streaming.py -v
"""
import os
import subprocess
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
JOB = os.path.join(HERE, "..", "scripts", "task2", "price_audit")

CSV = """date,open,high,low,close,volume,Name
2013-02-11,10,11,9,10,100,AAA
2013-02-08,10,11,9,10,100,AAA
2013-02-12,10,11,9,10,100,AAA
2013-02-12,10,11,9,10,100,AAA
2013-02-13,5,5.5,4.5,5,100,AAA
2013-02-14,10,11,9,10,100,AAA
2013-02-15,,11,9,10,100,AAA
2013-02-18,10,9,11,10,100,AAA
2013-02-19,10,11,9,10,-5,AAA
2013-02-20,10,11,9,10,0,AAA
2013-02-21,-1,11,9,10,100,AAA
2013-02-22,10,11,9,10,100,
2013-02-30,10,11,9,10,100,BBB
2018-01-02,10,11,9,10,100,BBB
2013-02-08,20,21,19,20,1.5,BBB
"""


def run(csv_text):
    def py(name):
        return [sys.executable, os.path.join(JOB, name)]
    mapped = subprocess.run(py("mapper.py"), input=csv_text, text=True,
                            capture_output=True, check=True).stdout
    # Emulate the Hadoop shuffle: byte-order sort on (ticker, date).
    lines = mapped.splitlines()
    lines.sort(key=lambda l: [f.encode() for f in l.split("\t")[:2]])
    ordered = "".join(line + "\n" for line in lines)
    out = subprocess.run(py("reducer.py"), input=ordered, text=True,
                         capture_output=True, check=True).stdout
    return [line.split("\t") for line in out.splitlines()]


class PriceAuditTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = run(CSV)
        cls.by = {}
        for r in cls.rows:
            cls.by.setdefault((r[0], r[1]), []).append(r)

    def reasons(self, ticker, d, i=0):
        return self.by[(ticker, d)][i][8]

    def test_every_raw_row_classified_once(self):
        self.assertEqual(len(self.rows), len(CSV.strip().splitlines()) - 1)
        for r in self.rows:
            self.assertEqual(len(r), 13)
            self.assertIn(r[7], {"ACCEPTED", "REJECTED", "OUT_OF_SCOPE"})

    def test_duplicate_key_keeps_first(self):
        first, second = self.by[("AAA", "2013-02-12")]
        self.assertEqual(first[7], "ACCEPTED")
        self.assertEqual(second[8], "DUPLICATE_KEY")

    def test_rejection_reasons(self):
        self.assertEqual(self.reasons("AAA", "2013-02-15"), "MISSING_NUMERIC")
        self.assertEqual(self.reasons("AAA", "2013-02-18"), "OHLC_INCONSISTENT")
        self.assertEqual(self.reasons("AAA", "2013-02-19"), "NEGATIVE_VOLUME")
        self.assertEqual(self.reasons("AAA", "2013-02-21"), "NONPOSITIVE_PRICE")
        self.assertEqual(self.reasons("", "2013-02-22"), "MISSING_TICKER")
        self.assertEqual(self.reasons("BBB", "2013-02-30"), "BAD_DATE")
        self.assertEqual(self.reasons("BBB", "2013-02-08"), "BAD_VOLUME")

    def test_scope_and_zero_volume(self):
        self.assertEqual(self.by[("BBB", "2018-01-02")][0][7], "OUT_OF_SCOPE")
        zero = self.by[("AAA", "2013-02-20")][0]
        self.assertEqual((zero[7], zero[9]), ("ACCEPTED", "ZERO_VOLUME"))

    def test_jump_and_spike_reversal(self):
        spike = self.by[("AAA", "2013-02-13")][0]
        self.assertIn("JUMP_REVIEW", spike[9])
        self.assertIn("SPIKE_REVERSAL", spike[9])
        self.assertAlmostEqual(float(spike[11]), -0.5)
        self.assertAlmostEqual(float(spike[12]), 1.0)

    def test_output_in_ticker_date_order(self):
        keys = [(r[0], r[1]) for r in self.rows]
        self.assertEqual(keys, sorted(keys))


if __name__ == "__main__":
    unittest.main()
