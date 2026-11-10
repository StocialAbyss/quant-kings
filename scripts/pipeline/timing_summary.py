"""Summarise the assessed timing series (scripts/pipeline/timed_runs.sh) from each run's evidence.

    python3 scripts/pipeline/timing_summary.py [--prefix t4] [--upload]

Reads runs/<prefix>-<profile>-<ref|alt>-<n>/evidence/{run.json,reproduction.json}. Writes
timing-summary.json and timing-summary.csv and, with --upload, copies them to
s3://<bucket>/evidence/project/timing-summary-<prefix>/.
"""
import argparse
import csv
import json
from pathlib import Path
import re
import statistics

REPO = Path(__file__).resolve().parents[2]
GROUPS = [('streaming', ['streaming']), ('hive_events', ['hive_events']), ('spark_features', ['spark_features']),
          ('downside', ['downside_train', 'downside_reload']),
          ('task3b', ['task3b_prepare', 'task3b_train', 'task3b_evaluate']), ('hive_task3b', ['hive_task3b']),
          ('task4', ['task4_analytics', 'task4_report']), ('export', ['export'])]


def load(prefix):
    runs = []
    for folder in sorted((REPO / 'runs').glob(prefix + '-*')):
        m = re.fullmatch(re.escape(prefix) + r'-(dev|full)-(ref|alt)-(\d+)', folder.name)
        ev = folder / 'evidence'
        if not m or not (ev / 'run.json').exists():
            continue
        state = json.loads((ev / 'run.json').read_text())
        if state.get('status') != 'completed':
            continue
        seconds = {}
        for s in state['stages']:
            seconds[s['name']] = seconds.get(s['name'], 0) + s['seconds']
        rep = json.loads((ev / 'reproduction.json').read_text()) if (ev / 'reproduction.json').exists() else {}
        res = state.get('resources_observed') or {}
        runs.append({'run': folder.name, 'profile': m.group(1), 'config': m.group(2), 'repeat': int(m.group(3)),
                     'processing_seconds': state['timing']['processing_seconds'],
                     'staging_seconds': seconds.get('stage_raw', 0.0),
                     **{g: sum(seconds.get(n, 0.0) for n in names) for g, names in GROUPS},
                     'yarn_peak_mb_max_node': max((res.get('yarn_peak_used_mb_by_node') or {0: None}).values() or [None]),
                     'primary_peak_mb': res.get('primary_host_peak_used_mb'),
                     # Per-datanode disk sampling exists from commit after 3d3ce88; older runs report None.
                     'datanode_peak_used_gib': max((d['peak_total_used'] for d in (res.get('datanode_disk_gib') or {}).values()),
                                                   default=None),
                     'datanode_min_remaining_gib': min((d['min_remaining'] for d in (res.get('datanode_disk_gib') or {}).values()
                                                        if d['min_remaining'] is not None), default=None),
                     'all_exit_zero': all(s.get('exit_code', 0) == 0 for s in state['stages']),
                     'task2_checks': (rep.get('task2') or {}).get('checks_all_true'),
                     'downside_reproduced': all((rep.get('downside') or {'x': False}).values()),
                     'task3b_reproduced': (rep.get('task3b') or {}).get('reproduced'),
                     'task3b_same_selected': (rep.get('task3b') or {}).get('same_selected'),
                     'task4_reconciled': (rep.get('task4') or {}).get('hive_counts_match_spark_evaluation')})
    return runs


def summarise(runs):
    cells = {}
    for profile in ['dev', 'full']:
        for config in ['ref', 'alt']:
            rs = [r for r in runs if r['profile'] == profile and r['config'] == config]
            if not rs:
                continue
            cell = {'runs': len(rs)}
            for k in ['processing_seconds'] + [g for g, _ in GROUPS]:
                v = [r[k] for r in rs]
                cell[k] = {'median': statistics.median(v), 'min': min(v), 'max': max(v)}
            cells[profile + '_' + config] = cell
    speedup = {}
    for profile in ['dev', 'full']:
        a, b = cells.get(profile + '_ref'), cells.get(profile + '_alt')
        if a and b:
            speedup[profile] = {'processing': a['processing_seconds']['median'] / b['processing_seconds']['median'],
                                'streaming': a['streaming']['median'] / b['streaming']['median']}
    return {'cells': cells, 'speedup_ref_over_alt': speedup}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--prefix', default='t4')
    p.add_argument('--upload', action='store_true')
    a = p.parse_args()
    runs = load(a.prefix)
    out = {'prefix': a.prefix, 'runs': runs, **summarise(runs)}
    js, cs = REPO / 'timing-summary.json', REPO / 'timing-summary.csv'
    js.write_text(json.dumps(out, indent=2))
    with cs.open('w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=list(runs[0]))
        w.writeheader()
        w.writerows(runs)
    print('%-16s %7s %6s %6s %6s %6s %6s %6s %6s %6s  %s' % ('run', 'proc', 'strm', 'hive', 'feat', 'down', 't3b',
                                                           'hv3b', 't4', 'exp', 'checks t2/down/3b/t4'))
    for r in runs:
        print('%-16s %7.0f %6.0f %6.0f %6.0f %6.0f %6.0f %6.0f %6.0f %6.0f  %s/%s/%s/%s exit0=%s' % (
            r['run'], r['processing_seconds'], *[r[g] for g, _ in GROUPS], r['task2_checks'], r['downside_reproduced'],
            r['task3b_reproduced'], r['task4_reconciled'], r['all_exit_zero']))
    for k, c in out['cells'].items():
        p_ = c['processing_seconds']
        print('%-9s n=%d processing median %.0f s (%.1f min), range %.0f-%.0f; streaming median %.0f s' % (
            k, c['runs'], p_['median'], p_['median'] / 60, p_['min'], p_['max'], c['streaming']['median']))
    for k, v in out['speedup_ref_over_alt'].items():
        print('speed-up %s: processing x%.3f, streaming x%.3f' % (k, v['processing'], v['streaming']))
    if a.upload:
        import boto3
        import project_stages as ps
        s3 = boto3.client('s3', region_name=ps.REGION)
        for path in [js, cs]:
            s3.upload_file(str(path), ps.BUCKET, 'evidence/project/timing-summary-%s/%s' % (a.prefix, path.name),
                           ExtraArgs={'ServerSideEncryption': 'AES256'})
        print('Uploaded to s3://%s/evidence/project/timing-summary-%s/' % (ps.BUCKET, a.prefix))


if __name__ == '__main__':
    main()
