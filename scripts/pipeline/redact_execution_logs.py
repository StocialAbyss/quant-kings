"""Create labelled shareable log copies; retain hashes of the private originals."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re

PATTERNS = [
    ('URI', r'(?:s3a?|hdfs|file|https?)://[^\s\"\'<>]+'),
    ('ARN', r'arn:aws[\w-]*:[^\s\"\'<>]+'),
    ('HOST', r'\bip-\d+(?:-\d+){3}(?:\.[A-Za-z0-9.-]+)?\b'),
    ('HOST', r'\b[A-Za-z0-9.-]+\.(?:compute\.internal|ec2\.internal|amazonaws\.com(?:\.cn)?)\b'),
    ('IP', r'(?<![\w])(?:\d{1,3}\.){3}\d{1,3}(?![\w])'),
    ('WINDOWS_PATH', r'\b[A-Za-z]:[\\/][^\s\"\'<>]+'),
    ('PATH', r'(?<![\w.])/(?:[^\s\"\'<>(),;]+)'),
    ('APPLICATION_ID', r'\b(?:application|job)_\d+_\d+\b'),
    ('ACCOUNT', r'\b\d{12}\b'),
]


def redact(text):
    for label, pattern in PATTERNS:
        text = re.sub(pattern, '[' + label + ']', text)
    return text


def create_copies(source, evidence):
    source, evidence = Path(source).resolve(), Path(evidence).resolve()
    output = evidence / 'logs'
    if output.resolve() == source:
        raise ValueError('Do not redact the originals in place')
    output.mkdir(parents=True, exist_ok=True)
    originals = []
    for path in sorted(source.glob('*.log')):
        content = path.read_bytes()
        original = {'path': 'logs/' + path.name, 'bytes': len(content),
                    'sha256': hashlib.sha256(content).hexdigest()}
        copied = ('REDACTED COPY: infrastructure identifiers removed; see logs-original-sha256.json.\n'
                  + redact(content.decode('utf-8', errors='replace'))).encode('utf-8')
        (output / path.name).write_bytes(copied)
        originals.append(original)
    if not originals:
        raise ValueError('No original logs found')
    record = {'created_utc': datetime.now(timezone.utc).isoformat(), 'execution_performed': False,
              'scope': 'SHA-256 and byte counts of private originals; logs/ contains labelled redacted derivatives.',
              'retained': 'Hive query IDs, stage results and numerical diagnostics',
              'removed': [label for label, _ in PATTERNS], 'files': originals}
    (evidence / 'logs-original-sha256.json').write_text(json.dumps(record, indent=2) + '\n', encoding='utf-8')
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    args = parser.parse_args()
    print('Created %d redacted copies; originals unchanged' % len(create_copies(args.source, args.evidence)['files']))


if __name__ == '__main__':
    main()
