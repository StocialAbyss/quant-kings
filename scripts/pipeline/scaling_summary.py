"""Fixed-plus-variable cost fit of the reference configuration against GDELT input size.

    python3 scripts/pipeline/scaling_summary.py [--evidence evidence/project] [--write]

Reads completed reference runs from the evidence folders (the bundle from collect_submission_evidence.sh):
  t4-dev-ref-*     42 archives   (assessed timing series)
  sc-quarter-ref-* 183 archives  (scaling series, scaling_runs.sh)
  sc-half-ref-*    365 archives  (scaling series)
  t4-full-ref-*    731 archives  (assessed timing series)
and fits seconds = fixed + per_archive x archives by least squares over every run, for Streaming, for the
other processing stages, and for total processing time. Linearity is checked by drawing the line through
the dev and full medians only and reporting how far the intermediate medians fall from it.
The scaling runs ran on a different cluster of the same type, so a fresh full run on that cluster
(final-full-ref-2, the Appendix A rerun) is compared with the t4 full median as a cluster-to-cluster check.
Standard library only (EMR's python3 is 3.9, so no statistics.linear_regression).
"""
import argparse
import json
from pathlib import Path
import re
import statistics

REPO = Path(__file__).resolve().parents[2]
SERIES = [(r't4-dev-ref-\d+', 42), (r'sc-quarter-ref-\d+', 183), (r'sc-half-ref-\d+', 365), (r't4-full-ref-\d+', 731)]
CHECK = r'final-full-ref-2'  # the Appendix A rerun on the scaling cluster
MEASURES = ['streaming_seconds', 'other_processing_seconds', 'processing_seconds']


def read_run(folder):
    path = folder / 'run.json'
    if not path.exists():
        return None
    state = json.loads(path.read_text())
    if state.get('status') != 'completed':
        return None
    streaming = sum(s['seconds'] for s in state['stages'] if s['name'] == 'streaming')
    processing = state['timing']['processing_seconds']
    return {'run': folder.name, 'archives': state.get('streaming_input_archives', state.get('archive_limit')),
            'streaming_seconds': streaming, 'other_processing_seconds': processing - streaming,
            'processing_seconds': processing, 'all_exit_zero': all(s.get('exit_code', 0) == 0 for s in state['stages'])}


def load(evidence):
    runs, checks = [], []
    for folder in sorted(Path(evidence).iterdir()):
        if not folder.is_dir():
            continue
        for pattern, archives in SERIES:
            if re.fullmatch(pattern, folder.name):
                r = read_run(folder)
                if r:
                    if r['archives'] != archives:
                        raise SystemExit('%s staged %s archives, expected %d' % (folder.name, r['archives'], archives))
                    runs.append(r)
        if re.fullmatch(CHECK, folder.name):
            r = read_run(folder)
            if r:
                checks.append(r)
    return runs, checks


def fit(xs, ys):
    n = len(xs)
    mx, my = sum(xs) / n, sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sxx
    intercept = my - slope * mx
    ss_res = sum((y - intercept - slope * x) ** 2 for x, y in zip(xs, ys))
    ss_tot = sum((y - my) ** 2 for y in ys)
    se = (ss_res / (n - 2) / sxx) ** 0.5 if n > 2 else None
    return {'fixed_seconds': intercept, 'seconds_per_archive': slope, 'slope_standard_error': se,
            'r_squared': 1 - ss_res / ss_tot if ss_tot else None, 'runs': n}


def summarise(runs, checks):
    sizes = sorted({r['archives'] for r in runs})
    medians = {a: {m: statistics.median(r[m] for r in runs if r['archives'] == a) for m in MEASURES} for a in sizes}
    counts = {a: sum(r['archives'] == a for r in runs) for a in sizes}
    out = {'sizes': sizes, 'runs_per_size': {str(a): counts[a] for a in sizes},
           'medians': {str(a): medians[a] for a in sizes}, 'fits': {}, 'linearity': {}, 'cluster_check': None,
           'all_exit_zero': all(r['all_exit_zero'] for r in runs + checks)}
    if len(sizes) >= 2:
        for m in MEASURES:
            out['fits'][m] = fit([r['archives'] for r in runs], [r[m] for r in runs])
    if 42 in medians and 731 in medians:
        for m in MEASURES:
            lo, hi = medians[42][m], medians[731][m]
            slope = (hi - lo) / (731 - 42)
            out['linearity'][m] = {str(a): {'median': medians[a][m], 'two_point_line': lo + slope * (a - 42),
                                            'deviation_percent': 100 * (medians[a][m] - lo - slope * (a - 42)) / (lo + slope * (a - 42))}
                                   for a in sizes if a not in (42, 731)}
        out['linearity'] = {k: v for k, v in out['linearity'].items() if v}
        if 731 in medians:
            share = {str(a): medians[a]['streaming_seconds'] / medians[a]['processing_seconds'] for a in sizes}
            out['streaming_share_of_processing'] = share
    if checks and 731 in medians:
        ref = medians[731]
        out['cluster_check'] = {'runs': [c['run'] for c in checks],
                                **{m: {'fresh': statistics.median(c[m] for c in checks), 't4_full_median': ref[m],
                                       'difference_percent': 100 * (statistics.median(c[m] for c in checks) - ref[m]) / ref[m]}
                                   for m in MEASURES}}
    return out


def markdown(out, runs):
    lines = ['# Scaling of the reference configuration with GDELT input size', '',
             '| archives | runs | Streaming median (s) | other processing median (s) | total processing median (s) |',
             '|---:|---:|---:|---:|---:|']
    for a in out['sizes']:
        m = out['medians'][str(a)]
        lines.append('| %d | %d | %.0f | %.0f | %.0f |' % (a, out['runs_per_size'][str(a)], m['streaming_seconds'],
                                                          m['other_processing_seconds'], m['processing_seconds']))
    lines += ['', '| measure | fixed (s) | per archive (s) | slope s.e. | R^2 | runs |', '|---|---:|---:|---:|---:|---:|']
    for k, f in out['fits'].items():
        lines.append('| %s | %.1f | %.3f | %s | %.4f | %d |' % (k, f['fixed_seconds'], f['seconds_per_archive'],
                     '%.3f' % f['slope_standard_error'] if f['slope_standard_error'] is not None else '-',
                     f['r_squared'] if f['r_squared'] is not None else float('nan'), f['runs']))
    if out['linearity']:
        lines += ['', 'Deviation of the intermediate medians from the straight line through the dev and full medians:', '']
        for k, v in out['linearity'].items():
            lines.append('- %s: ' % k + '; '.join('%s archives %+.1f%%' % (a, d['deviation_percent']) for a, d in v.items()))
    if out['cluster_check']:
        c = out['cluster_check']
        lines += ['', 'Cluster check (%s against the t4 full median): Streaming %+.1f%%, total processing %+.1f%%.'
                  % (', '.join(c['runs']), c['streaming_seconds']['difference_percent'], c['processing_seconds']['difference_percent'])]
    lines += ['', 'Runs: ' + ', '.join(r['run'] for r in runs)]
    return '\n'.join(lines) + '\n'


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--evidence', default=str(REPO / 'evidence' / 'project'))
    p.add_argument('--write', action='store_true', help='write evidence/project/scaling-summary/scaling.{json,md}')
    a = p.parse_args()
    runs, checks = load(a.evidence)
    out = summarise(runs, checks)
    text = markdown(out, runs)
    print(text)
    if a.write:
        folder = Path(a.evidence) / 'scaling-summary'
        folder.mkdir(parents=True, exist_ok=True)
        (folder / 'scaling.json').write_text(json.dumps({'runs': runs, 'checks': checks, **out}, indent=2))
        (folder / 'scaling.md').write_text(text)


if __name__ == '__main__':
    main()
