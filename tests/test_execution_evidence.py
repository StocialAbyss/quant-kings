import hashlib
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts/pipeline'))
from execution_evidence import execution_ids, query_index, verify_query_index
from redact_execution_logs import redact


class ExecutionEvidenceTests(unittest.TestCase):
    def test_actual_hive_format_and_existing_job_ids(self):
        query = 'hadoop_20261116043702_981b71c6-04ae-410d-a1f8-ffbb16da1327'
        parsed = execution_ids('Query ID = ' + query + '\njob_1794801724708_0006 application_1794801724708_0006')
        self.assertEqual(parsed['hive_query_ids'], [query])
        self.assertEqual(parsed['mapreduce_job_ids'], ['job_1794801724708_0006'])
        self.assertEqual(parsed['application_ids'], ['application_1794801724708_0006'])

    def test_whitespace_prefixes_and_deduplication(self):
        text = 'Query ID = analyst_123_a\nQuery\tID\t=\nother_456_b\nQuery ID = analyst_123_a\nhive_123_not_a_query'
        self.assertEqual(execution_ids(text)['hive_query_ids'], ['analyst_123_a', 'other_456_b'])
        self.assertEqual(execution_ids('No queries here')['hive_query_ids'], [])

    def test_index_preserves_originals_and_detects_changed_log(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'logs').mkdir()
            record = b'{"run_id":"example-run","source_commit":"original"}\n'
            (root / 'run.json').write_bytes(record)
            (root / 'logs/hive_events.log').write_bytes(b'Query ID = hadoop_123_abc\n')
            index = query_index(root / 'logs', root / 'run.json', '2026-11-16T00:00:00Z')
            self.assertEqual((root / 'run.json').read_bytes(), record)
            self.assertFalse(index['execution_performed'])
            self.assertEqual(index['source_run_record_sha256'], hashlib.sha256(record).hexdigest())
            self.assertEqual(index['logs'][0]['path'], 'logs/hive_events.log')
            self.assertEqual(verify_query_index(index, root), 1)
            (root / 'logs/hive_events.log').write_text('Changed')
            with self.assertRaises(ValueError):
                verify_query_index(index, root)

    def test_redaction_retains_hive_queries_without_infrastructure(self):
        source = ('Query ID = hadoop_123_abc\n10.12.30.40 ip-172-31-1-238.compute.internal '
                  's3://private-bucket/output /home/hadoop/run application_123_0001')
        output = redact(source)
        for private in ['10.12.30.40', 'ip-172-31', 'private-bucket', '/home/hadoop', 'application_123_0001']:
            self.assertNotIn(private, output)
        self.assertEqual(execution_ids(output)['hive_query_ids'], ['hadoop_123_abc'])

    def test_bundled_index_matches_labelled_log_copies(self):
        evidence = ROOT / 'evidence/project/submission-full-20261116-1'
        index = json.loads((evidence / 'hive-query-index.json').read_text())
        self.assertEqual(verify_query_index(index, evidence), 22)
        self.assertTrue(all(row.get('redacted') and row.get('original_sha256') for row in index['logs']))
        self.assertEqual(json.loads((evidence / 'run.json').read_text())['hive_query_ids'], [])


if __name__ == '__main__':
    unittest.main()
