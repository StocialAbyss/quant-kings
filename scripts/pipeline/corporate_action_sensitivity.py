#!/usr/bin/env python3
"""Corporate-action sensitivity for the frozen downside model.

No refit, no re-ranking, no new 2017 selection. Reads one pipeline run's saved
2016/2017 frames, model scores (S0_risk_only) and history_frequency baseline
alerts, reproduces the recorded metrics exactly, then recomputes them after
excluding outcomes whose outcome or feature window touches a reviewed price
event (spin-off, other corporate action, adjustment inconsistency, bad bar).

Alerts stay as originally selected (alert selection precedes outcome
filtering), so excluded rows are treated like unavailable outcomes.

Rules reported:
  recorded           no exclusion; must equal the recorded test.json values
  existing_40pct     rows the pipeline already flags (source_jump_window:
                     a close-to-close move above 40% inside the outcome window)
  reviewed_events    rows touching a reviewed event, by outcome or feature window
  both               union of the two

Runs in CloudShell with pandas + pyarrow (Python 3.9+); no EMR cluster needed.
"""
import argparse
import csv
import json
import math
import sys
from pathlib import Path

import pandas as pd

EXCLUDED_CATEGORIES = {'SPIN_OFF', 'CORPORATE_ACTION', 'ADJUSTMENT_INCONSISTENCY', 'BAD_BAR'}
FEATURE_SESSIONS = 20          # sigma_20 uses the 20 returns ending at history_date
SCOPE = ('2013-02-08', '2017-12-29')
MODEL, BASELINE = 'S0_risk_only', 'history_frequency'
METRIC_KEYS = ['rows', 'events', 'alerts', 'tp', 'mean_weekly_ap',
               'precision_at_alert_budget', 'recall_at_alert_budget', 'brier']


def arguments():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--data', required=True, help='folder holding frames/, scores/, baselines/ and all_stocks_5yr.csv')
    p.add_argument('--review', required=True, help='config/price_event_review.csv')
    p.add_argument('--recorded', required=True, help='evidence/downside-test/downside-test-20261108/test.json')
    p.add_argument('--out', required=True, help='output folder for sensitivity.json and sensitivity.md')
    p.add_argument('--use-suggested', action='store_true',
                   help='use suggested_category where confirmed_category is blank (results labelled UNCONFIRMED)')
    p.add_argument('--tolerance', type=float, default=1e-9)
    return p.parse_args()


# ---------- metrics: same definitions as scripts/recovery/downside_metrics.py ----------

def weekly_ap(week):
    """Tie-aware non-interpolated AP; missing scores rank last (Spark DESC NULLS LAST)."""
    total = week['downside_label'].sum()
    if total <= 0:
        return None
    score = week['risk_score'].astype(float).fillna(-math.inf)
    g = (week.assign(_s=score).groupby('_s')['downside_label'].agg(['sum', 'count'])
         .sort_index(ascending=False))
    cum_p, cum_n = g['sum'].cumsum(), g['count'].cumsum()
    return float(((g['sum'] / total) * (cum_p / cum_n)).sum())


def evaluate(rows):
    """rows: realised outcomes with risk_score, probability_event, alert, downside_label."""
    weeks = []
    for _, w in rows.groupby('anchor_date'):
        prob = w['probability_event'].astype(float)
        sq = (prob - w['downside_label']) ** 2
        weeks.append({'ap': weekly_ap(w), 'brier': float(sq.mean()) if sq.notna().any() else None})
    alerts = rows['alert'].astype(bool)
    tp = int((alerts & (rows['downside_label'] == 1)).sum())
    events, n_alerts = int(rows['downside_label'].sum()), int(alerts.sum())

    def mean(key):
        x = [w[key] for w in weeks if w[key] is not None and math.isfinite(w[key])]
        return sum(x) / len(x) if x else None
    return {'rows': int(len(rows)), 'events': events, 'alerts': n_alerts, 'tp': tp, 'weeks': len(weeks),
            'mean_weekly_ap': mean('ap'),
            'precision_at_alert_budget': tp / n_alerts if n_alerts else None,
            'recall_at_alert_budget': tp / events if events else None,
            'brier': mean('brier')}


# ---------- inputs ----------

def read_parquet(path):
    if not Path(path).exists():
        sys.exit('Missing input folder: ' + str(path))
    df = pd.read_parquet(path)
    for c in ('anchor_date', 'history_date', 'label_end_date'):
        if c in df.columns:
            df[c] = pd.to_datetime(df[c])
    return df


def load_year(data, year):
    frame = read_parquet(Path(data) / 'frames' / str(year))
    keep = ['Name', 'anchor_date', 'history_date', 'label_end_date', 'label_complete',
            'downside_label', 'source_jump_window']
    frame = frame[keep]
    model = read_parquet(Path(data) / 'scores' / str(year))[['Name', 'anchor_date', 'risk_score', 'alert']]
    base = read_parquet(Path(data) / 'baselines' / BASELINE / str(year))[['Name', 'anchor_date', 'risk_score', 'alert']]
    out = {}
    for name, scored in ((MODEL, model), (BASELINE, base)):
        m = frame.merge(scored, on=['Name', 'anchor_date'], how='inner', validate='one_to_one')
        if len(m) != len(frame) or len(m) != len(scored):
            sys.exit('Key mismatch between frames and %s scores for %d' % (name, year))
        m['probability_event'] = m['risk_score']   # both are probabilities for these two ids
        out[name] = m
    return out


def realised(df, year):
    end = pd.Timestamp(str(year + 1) + '-01-01')
    return df[df['label_complete'].fillna(False).astype(bool) & (df['label_end_date'] < end)].copy()


def load_events(review_path, use_suggested):
    events, unconfirmed = [], 0
    with open(review_path, newline='') as f:
        for r in csv.DictReader(f):
            category = (r.get('confirmed_category') or '').strip()
            if not category and use_suggested:
                category = (r.get('suggested_category') or '').strip()
                unconfirmed += category in EXCLUDED_CATEGORIES
            if category in EXCLUDED_CATEGORIES:
                events.append({'Name': r['ticker'], 'event_date': pd.Timestamp(r['trade_date']),
                               'category': category, 'source': (r.get('official_source_url') or '').strip()})
    return events, unconfirmed


def session_positions(price_csv):
    """Session index per ticker over valid in-scope bars (same rules as the Task 2 price cleaning)."""
    p = pd.read_csv(price_csv, parse_dates=['date'])
    p = p[(p['date'] >= SCOPE[0]) & (p['date'] <= SCOPE[1])].dropna(subset=['open', 'high', 'low', 'close'])
    p = p[(p['low'] <= p[['open', 'close']].min(axis=1)) & (p['high'] >= p[['open', 'close']].max(axis=1))]
    p = p.sort_values(['Name', 'date'])
    p['pos'] = p.groupby('Name').cumcount()
    return {(n, d): i for n, d, i in zip(p['Name'], p['date'], p['pos'])}


def touches(frame, events, positions):
    """Flag rows whose outcome window (anchor, label_end] or feature window
    [history_date - 19 sessions, history_date] contains an event date."""
    flag = pd.Series(False, index=frame.index)
    detail = []
    for e in events:
        rows = frame[frame['Name'] == e['Name']]
        if rows.empty:
            continue
        t = e['event_date']
        outcome = (rows['anchor_date'] < t) & (t <= rows['label_end_date'])
        ev_pos = positions.get((e['Name'], t))
        if ev_pos is None:
            sys.exit('Event date %s for %s is not a session in the price file' % (t.date(), e['Name']))
        hist_pos = rows['history_date'].map(lambda h: positions.get((e['Name'], h)))
        feature = hist_pos.notna() & (hist_pos - (FEATURE_SESSIONS - 1) <= ev_pos) & (ev_pos <= hist_pos)
        hit = outcome | feature
        flag.loc[rows.index[hit.values]] = True
        if hit.any():
            detail.append({'ticker': e['Name'], 'event_date': str(t.date()), 'category': e['category'],
                           'outcome_window_rows': int(outcome.sum()), 'feature_window_rows': int(feature.sum()),
                           'rows_excluded': int(hit.sum())})
    return flag, detail


# ---------- main ----------

def main():
    a = arguments()
    recorded = json.load(open(a.recorded))
    expected = {(r['id'], r['year']): r['metrics'] for r in recorded['results']
                if r['fraction'] == 0.1 and r['id'] in (MODEL, BASELINE)}
    events, unconfirmed = load_events(a.review, a.use_suggested)
    if not events:
        sys.exit('No reviewed events with an excluded category. Fill confirmed_category, or pass --use-suggested.')
    positions = session_positions(Path(a.data) / 'all_stocks_5yr.csv')

    report = {'purpose': __doc__.split('\n\n')[0], 'categories_excluded': sorted(EXCLUDED_CATEGORIES),
              'events_used': [dict(e, event_date=str(e['event_date'].date())) for e in events],
              'unconfirmed_events_used': unconfirmed, 'reproduction': {}, 'results': [], 'excluded_by_event': {}}
    for year in (2016, 2017):
        data = load_year(a.data, year)
        flag, detail = touches(data[MODEL], events, positions)
        report['excluded_by_event'][str(year)] = detail
        for name, df in data.items():
            df = df.assign(reviewed=flag.values, existing=df['source_jump_window'].fillna(False).astype(bool).values)
            rules = {'recorded': pd.Series(False, index=df.index), 'existing_40pct': df['existing'],
                     'reviewed_events': df['reviewed'], 'both': df['existing'] | df['reviewed']}
            for rule, drop in rules.items():
                m = evaluate(realised(df[~drop], year))
                m.update({'id': name, 'year': year, 'rule': rule,
                          'alerted_rows_excluded': int((drop & df['alert'].astype(bool)).sum()),
                          'cutoff_rows_excluded': int(drop.sum())})
                report['results'].append(m)
                if rule == 'recorded':
                    ref = expected[(name, year)]
                    gaps = {k: abs((m[k] or 0) - (ref[k] or 0)) for k in METRIC_KEYS}
                    ok = all(g <= a.tolerance for g in gaps.values())
                    report['reproduction']['%s_%d' % (name, year)] = {'matches_recorded': ok, 'max_gap': max(gaps.values())}
                    if not ok:
                        sys.exit('Reproduction failed for %s %d: %s' % (name, year, gaps))

    index = {(r['id'], r['year'], r['rule']): r for r in report['results']}
    for r in report['results']:
        if r['id'] == MODEL:
            b = index[(BASELINE, r['year'], r['rule'])]
            r['ap_minus_history_frequency'] = r['mean_weekly_ap'] - b['mean_weekly_ap']
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / 'sensitivity.json').write_text(json.dumps(report, indent=2))
    (out / 'sensitivity.md').write_text(markdown(report))
    print(markdown(report))


def markdown(report):
    pct = lambda x: '%.2f%%' % (100 * x) if x is not None else 'n/a'
    lines = ['# Corporate-action sensitivity (frozen model, no refit)', '']
    if report['unconfirmed_events_used']:
        lines += ['**UNCONFIRMED:** %d events use suggested categories, not team-confirmed ones.' %
                  report['unconfirmed_events_used'], '']
    lines += ['Reproduction of recorded metrics: ' + ', '.join(
        '%s %s' % (k, 'OK' if v['matches_recorded'] else 'FAILED') for k, v in report['reproduction'].items()), '',
        '| Year | Rule | Model | Rows | Events | Weekly AP | Precision | Recall | Brier | AP vs history_frequency |',
        '|---|---|---|---:|---:|---:|---:|---:|---:|---:|']
    for r in report['results']:
        diff = r.get('ap_minus_history_frequency')
        lines.append('| %d | %s | %s | %d | %d | %.4f | %s | %s | %s | %s |' % (
            r['year'], r['rule'], r['id'], r['rows'], r['events'], r['mean_weekly_ap'],
            pct(r['precision_at_alert_budget']), pct(r['recall_at_alert_budget']),
            '%.4f' % r['brier'] if r['brier'] is not None else 'n/a',
            '%+.4f' % diff if diff is not None else ''))
    lines += ['', '## Rows excluded by reviewed event', '',
              '| Year | Ticker | Event date | Category | Outcome-window rows | Feature-window rows | Rows excluded |',
              '|---|---|---|---|---:|---:|---:|']
    for year, rows in report['excluded_by_event'].items():
        for d in rows:
            lines.append('| %s | %s | %s | %s | %d | %d | %d |' % (year, d['ticker'], d['event_date'], d['category'],
                         d['outcome_window_rows'], d['feature_window_rows'], d['rows_excluded']))
    return '\n'.join(lines) + '\n'


if __name__ == '__main__':
    main()
