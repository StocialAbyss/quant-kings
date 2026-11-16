"""Index saved execution logs without changing their original run record."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re


def execution_ids(text):
    return {
        'mapreduce_job_ids': sorted(set(re.findall(r'\bjob_\d+_\d+\b', text))),
        'application_ids': sorted(set(re.findall(r'\bapplication_\d+_\d+\b', text))),
        'hive_query_ids': sorted(set(re.findall(r'\bQuery\s+ID\s*=\s*([^\s]+)', text))),
    }


def query_index(logs, run_record, extracted_utc=None):
    logs, run_record = Path(logs), Path(run_record)
    original = run_record.read_bytes()
    run = json.loads(original)
    provenance = logs.parent / 'logs-original-sha256.json'
    originals = {row['path']: row for row in json.loads(provenance.read_text())['files']} if provenance.exists() else {}
    files = []
    for path in sorted(logs.glob('*.log')):
        content = path.read_bytes()
        ids = execution_ids(content.decode('utf-8', errors='replace'))['hive_query_ids']
        row = {'path': 'logs/' + path.name, 'bytes': len(content),
               'sha256': hashlib.sha256(content).hexdigest(), 'query_ids': ids}
        if originals:
            source = originals[row['path']]
            row.update(original_sha256=source['sha256'], original_bytes=source['bytes'], redacted=True)
        files.append(row)
    if not files:
        raise ValueError('No saved stage logs found: ' + str(logs))
    return {
        'run_id': run['run_id'], 'executed_source_commit': run['source_commit'],
        'extracted_utc': extracted_utc or datetime.now(timezone.utc).isoformat(),
        'execution_performed': False,
        'scope': ('Derived index of labelled redacted log copies; original hashes are recorded separately.' if originals
                  else 'Derived index of existing saved logs; original run.json and notebook are unchanged.'),
        'tool': 'scripts/pipeline/execution_evidence.py',
        'tool_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        'source_run_record': 'run.json',
        'source_run_record_sha256': hashlib.sha256(original).hexdigest(),
        'hive_query_ids': sorted({query for row in files for query in row['query_ids']}), 'logs': files,
    }


def verify_query_index(index, evidence):
    """Check bundled originals and extracted IDs, not just index metadata."""
    evidence = Path(evidence).resolve()
    fresh = query_index(evidence / 'logs', evidence / 'run.json', index['extracted_utc'])
    for key in ['run_id', 'executed_source_commit', 'source_run_record_sha256', 'hive_query_ids', 'logs']:
        if fresh[key] != index[key]:
            raise ValueError('Saved query index differs from original evidence: ' + key)
    if index.get('execution_performed') is not False:
        raise ValueError('A derived query index must not claim a new execution')
    return len(index['hive_query_ids'])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--out', type=Path)
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    output = args.out or args.evidence / 'hive-query-index.json'
    if args.check:
        count = verify_query_index(json.loads(output.read_text()), args.evidence)
        print('Verified saved logs and %d Hive query IDs' % count)
    else:
        index = query_index(args.evidence / 'logs', args.evidence / 'run.json')
        with output.open('x', encoding='utf-8', newline='\n') as target:
            target.write(json.dumps(index, indent=2) + '\n')
        print('Wrote %d Hive query IDs to %s' % (len(index['hive_query_ids']), output))


if __name__ == '__main__':
    main()
