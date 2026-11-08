"""Small actual ZIP fixtures exercise rejected-byte preservation and reducer rollups."""
import base64
import importlib.util
import io
import json
from pathlib import Path
import unittest
import zipfile

spec = importlib.util.spec_from_file_location("gdelt_stream", Path(__file__).resolve().parents[1] / "scripts/task2/gdelt_stream.py")
stream = importlib.util.module_from_spec(spec); spec.loader.exec_module(stream)


class StreamingTests(unittest.TestCase):
    def test_rollup_and_rejected_row_reconciliation(self):
        fields = [b""] * 58
        for i, v in {0:b"1",1:b"20150630",25:b"1",26:b"010",28:b"01",29:b"1",30:b"0",31:b"1",32:b"1",33:b"1",34:b"2",56:b"20150701"}.items():
            fields[i] = v
        row1 = b"\t".join(fields) + b"\n"
        fields[0] = b"2"; fields[28] = b"14"; fields[29] = b"4"
        row2 = b"\t".join(fields) + b"\n"
        fields[0] = b"3"; fields[30] = b""; fields[26] = b"invalid"
        bad = b"\t".join(fields) + b"\n"
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as z:
            z.writestr("20150701.export.CSV", row1 + row2 + bad)
        records = list(stream.archive_records(buf.getvalue(), "20150701.export.CSV.zip"))
        output = io.StringIO()
        stream.reducer([k + "\t" + json.dumps(v) + "\n" for k, v in sorted(records, key=lambda item: item[0])], output)
        result = [json.loads(line) for line in output.getvalue().splitlines()]
        daily = next(x for x in result if x["record_type"] == "daily")
        audit = next(x for x in result if x["record_type"] == "audit")
        rejected = next(x for x in result if x["record_type"] == "rejected")
        self.assertEqual((daily["events"], daily["category_partials"], daily["conflict_events"], daily["backfills"]), (2, 2, 1, 2))
        self.assertEqual((audit["raw_rows"], audit["accepted_rows"], audit["rejected_rows"]), (3, 2, 1))
        self.assertEqual(base64.b64decode(rejected["raw_base64"]), bad)
        self.assertEqual(set(rejected["reasons"].split(",")), {"goldstein", "event_code"})

    def test_field_shape_is_rejected_without_losing_original(self):
        fields, rejected = stream.inspect_line(b"bad\tshape\n", "fixture.zip", 1)
        self.assertIsNone(fields)
        self.assertEqual(rejected["reasons"], "field_count")
        self.assertEqual(base64.b64decode(rejected["raw_base64"]), b"bad\tshape\n")


if __name__ == "__main__":
    unittest.main()
