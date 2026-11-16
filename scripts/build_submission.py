"""Validate an extracted project and build a ZIP. The final report is supplied unchanged.

python3 scripts/build_submission.py --report /path/to/report.pdf --out submission/QuantKings.zip
python3 scripts/build_submission.py --check --technical-only

Technical-only checks are not a completed submission. Historical executed evidence is labelled
separately from the current portable runner; no evidence is rewritten or invented.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
import zipfile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'scripts/pipeline'))
from portable_inputs import checkpoint_files, check_reference_files, repository_path
from execution_evidence import verify_query_index

EXCLUDED = {'.git', '.aws', '.codex', '.agents', '__pycache__', 'runs', 'submission', 'node_modules', '.venv'}
SECRET_NAME = re.compile(r'^(\.env(?:\..*)?|credentials|id_rsa|id_ed25519)$', re.I)
SECRET_VALUE = re.compile(rb'(?:AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}|-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----)')


def selected_files(root):
    root = Path(root).resolve()
    for path in sorted(root.rglob('*')):
        relative = path.relative_to(root)
        if any(p in EXCLUDED for p in relative.parts) or relative.parts[:2] == ('data', 'raw'):
            continue
        if path.is_symlink():
            raise ValueError('Symlink is not portable: ' + str(relative))
        if not path.is_file():
            continue
        if SECRET_NAME.match(path.name) or path.suffix.lower() in {'.pem', '.key'}:
            raise ValueError('Credential-like file must be removed: ' + str(relative))
        content = path.read_bytes()
        if SECRET_VALUE.search(content):
            raise ValueError('Credential-like content must be removed: ' + str(relative))
        # Raw originals are excluded even when accidentally placed outside data/raw.
        if path.suffix.lower() in {'.bz2', '.zip'} or path.name == 'all_stocks_5yr.csv':
            raise ValueError('Unexpected archive/raw original: ' + str(relative))
        yield relative.as_posix(), path


def validate_notebook(path, expected_commit):
    nb = json.loads(Path(path).read_text(encoding='utf-8'))
    code = [c for c in nb['cells'] if c['cell_type'] == 'code']
    if not code or any(c.get('execution_count') is None for c in code):
        raise ValueError('Definitive notebook contains unexecuted cells')
    if any(o.get('output_type') == 'error' for c in code for o in c.get('outputs', [])):
        raise ValueError('Definitive notebook contains an execution error')
    if nb.get('metadata', {}).get('quant_kings', {}).get('source_commit') != expected_commit:
        raise ValueError('Executed notebook source commit differs from submission manifest')
    return len(code)


def validate(root, report=None, technical_only=False):
    root = Path(root).resolve()
    spec = json.loads((root / 'config/submission.json').read_text())
    for relative in spec['required'] + [spec['executed_notebook']]:
        if not repository_path(root, relative).is_file():
            raise FileNotFoundError('Missing required submission asset: ' + relative)
    check_reference_files(root)
    for model in spec['models']:
        checkpoint_files(repository_path(root, model))
    cells = validate_notebook(root / spec['executed_notebook'], spec['executed_source_commit'])
    run = json.loads((root / 'evidence/project' / spec['executed_run'] / 'run.json').read_text())
    if run['status'] != 'completed' or run['source_commit'] != spec['executed_source_commit']:
        raise ValueError('Dated execution record does not match the definitive notebook')
    reload = json.loads((root / 'evidence/project' / spec['executed_run'] / 'downside-reload.json').read_text())
    if reload['fit_called'] is not False or not all(x['passed'] for x in reload['reload'].values()):
        raise ValueError('Missing successful fresh-session reload without fitting')
    if spec.get('execution_log_index'):
        index = json.loads(repository_path(root, spec['execution_log_index']).read_text())
        if index['run_id'] != spec['executed_run']:
            raise ValueError('Log index belongs to a different definitive run')
        verify_query_index(index, root / 'evidence/project' / spec['executed_run'])
    paths = list(selected_files(root))
    if not technical_only:
        report = Path(report or root / 'report.pdf')
        if not report.is_file() or not report.read_bytes().startswith(b'%PDF-'):
            raise ValueError('Supply the completed report PDF with --report')
    return {'technical_checks_passed': True, 'report_included': not technical_only,
            'executed_cells': cells, 'executed_source_commit': spec['executed_source_commit'],
            'execution_scope': spec['scope'], 'files': len(paths)}


def build(root, out, report=None, technical_only=False):
    root, out = Path(root).resolve(), Path(out).resolve()
    result = validate(root, report, technical_only)
    if out.is_relative_to(root) and out.relative_to(root).parts[0] != 'submission':
        raise ValueError('Write generated packages under submission/ or outside the source tree')
    files = [(name, path) for name, path in selected_files(root) if name != 'report.pdf']
    if not technical_only:
        files.append(('report.pdf', Path(report or root / 'report.pdf')))
    entries = [{'path': name, 'bytes': path.stat().st_size, 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
               for name, path in files]
    result['artifacts'] = entries
    out.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out, 'x', compression=zipfile.ZIP_DEFLATED) as archive:
        for name, path in files:
            archive.write(path, name)
        archive.writestr('PACKAGE-MANIFEST.json', json.dumps(result, indent=2) + '\n')
    # Verify the actual ZIP bytes and inventory, rather than trusting only the source paths.
    with zipfile.ZipFile(out) as archive:
        if archive.testzip() is not None:
            raise ValueError('ZIP CRC verification failed')
        if set(archive.namelist()) != {x['path'] for x in entries} | {'PACKAGE-MANIFEST.json'}:
            raise ValueError('ZIP inventory differs from package manifest')
        for item in entries:
            content = archive.read(item['path'])
            if len(content) != item['bytes'] or hashlib.sha256(content).hexdigest() != item['sha256']:
                raise ValueError('ZIP content differs from package manifest: ' + item['path'])
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--root', type=Path, default=ROOT)
    p.add_argument('--report', type=Path)
    p.add_argument('--out', type=Path)
    p.add_argument('--check', action='store_true')
    p.add_argument('--technical-only', action='store_true')
    a = p.parse_args()
    if not a.check and a.out is None:
        p.error('Use --check or supply --out')
    result = validate(a.root, a.report, a.technical_only) if a.check else build(a.root, a.out, a.report, a.technical_only)
    print(json.dumps({k: v for k, v in result.items() if k != 'artifacts'}, indent=2))


if __name__ == '__main__':
    main()
