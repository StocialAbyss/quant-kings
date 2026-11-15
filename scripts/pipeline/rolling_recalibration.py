#!/usr/bin/env python3
"""Rolling intercept recalibration of the frozen downside model.

Exploratory follow-up to the calibration finding (2017 probabilities averaged
27.1% against 20.9% realised). 2017 had already been read once, so this is
not a new held-out test. All settings below were fixed and committed before
this script was first run; nothing is tuned on its results.

Rule, applied to every weekly cutoff t in 2016 and 2017:
  1. Trailing set: saved model forecasts with anchor_date in [t - 364 days, t)
     whose 20-session outcome was complete AND ended before t
     (label_end_date < anchor_date of t), so every outcome used was already
     observable at the cutoff. No outcome from t or later is used.
  2. If the trailing set covers fewer than 13 distinct weeks, leave the
     week's probabilities unchanged.
  3. Otherwise find the single shift d with
         mean(sigmoid(logit(p) + d)) = observed event rate
     over the trailing set (the maximum-likelihood intercept-only Platt
     update), and publish p' = sigmoid(logit(p) + d) for every stock at t.
The shift is the same for every stock in a week, so within-week ranking,
alerts, AP, precision and recall are unchanged (checked, not assumed).

Compared on identical realised rows: the original frozen probabilities, the
recalibrated probabilities, a rolling constant (the trailing event rate
itself, same trailing set) and the constant training rate. Brier uses the
pipeline's definition: mean over weeks of each week's mean squared error.
Paired 8-week circular block bootstrap, 2,000 resamples, seed 1234.

Inputs (the same CloudShell folder as corporate_action_sensitivity.py):
  data/frames/{2016,2017}, data/scores/{2016,2017}, and test.json.
Runs with pandas + pyarrow + numpy; no EMR cluster needed.
"""
import argparse
import json
import math
import sys
from pathlib import Path

import numpy as np
import pandas as pd

WINDOW_DAYS = 364
MIN_WEEKS = 13
BLOCK_WEEKS, REPLICATES, SEED = 8, 2000, 1234
EPS = 1e-12
YEARS = (2016, 2017)


def arguments():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('--data', required=True)
    p.add_argument('--recorded', required=True, help='evidence/downside-test/downside-test-20261108/test.json')
    p.add_argument('--out', required=True)
    p.add_argument('--tolerance', type=float, default=1e-9)
    return p.parse_args()


def logit(p):
    p = np.clip(np.asarray(p, dtype=float), EPS, 1 - EPS)
    return np.log(p / (1 - p))


def sigmoid(x):
    return 1.0 / (1.0 + np.exp(-x))


def solve_shift(probabilities, rate):
    """d such that mean(sigmoid(logit(p) + d)) == rate (monotone in d; bisection)."""
    z = logit(probabilities)
    lo, hi = -10.0, 10.0
    for _ in range(200):
        mid = (lo + hi) / 2
        if sigmoid(z + mid).mean() < rate:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


def weekly_ap(week, score):
    total = week['downside_label'].sum()
    if total <= 0:
        return None
    g = (week.assign(_s=week[score].astype(float)).groupby('_s')['downside_label']
         .agg(['sum', 'count']).sort_index(ascending=False))
    return float(((g['sum'] / total) * (g['sum'].cumsum() / g['count'].cumsum())).sum())


def load(data):
    parts = []
    for year in YEARS:
        f = pd.read_parquet(Path(data) / 'frames' / str(year))[
            ['Name', 'anchor_date', 'label_end_date', 'label_complete', 'downside_label']]
        s = pd.read_parquet(Path(data) / 'scores' / str(year))[['Name', 'anchor_date', 'risk_score', 'alert']]
        m = f.merge(s, on=['Name', 'anchor_date'], how='inner', validate='one_to_one')
        if len(m) != len(f) or len(m) != len(s):
            sys.exit('Key mismatch between frames and scores for %d' % year)
        m['score_year'] = year
        parts.append(m)
    d = pd.concat(parts, ignore_index=True)
    for c in ('anchor_date', 'label_end_date'):
        d[c] = pd.to_datetime(d[c])
    d['label_complete'] = d['label_complete'].fillna(False).astype(bool)
    return d


def recalibrate(d):
    """Adds p_recal and p_rolling_constant; returns per-cutoff shift records."""
    d = d.copy()
    d['p_recal'] = d['risk_score'].astype(float)
    d['p_rolling_constant'] = np.nan
    known = d[d['label_complete']]
    shifts = []
    for t in sorted(d['anchor_date'].unique()):
        t = pd.Timestamp(t)
        trail = known[(known['anchor_date'] >= t - pd.Timedelta(days=WINDOW_DAYS)) &
                      (known['anchor_date'] < t) & (known['label_end_date'] < t)]
        weeks = trail['anchor_date'].nunique()
        rows = d['anchor_date'] == t
        rec = {'cutoff': str(t.date()), 'trailing_rows': int(len(trail)), 'trailing_weeks': int(weeks),
               'applied': weeks >= MIN_WEEKS}
        if weeks > 0:
            rate = float(trail['downside_label'].mean())
            d.loc[rows, 'p_rolling_constant'] = rate
            rec.update({'trailing_event_rate': rate, 'trailing_mean_prediction': float(trail['risk_score'].mean())})
        if rec['applied']:
            shift = solve_shift(trail['risk_score'].values, rate)
            d.loc[rows, 'p_recal'] = sigmoid(logit(d.loc[rows, 'risk_score'].values) + shift)
            rec['shift_logit'] = shift
        shifts.append(rec)
    return d, shifts


def realised(d, year):
    end = pd.Timestamp(str(year + 1) + '-01-01')
    return d[(d['score_year'] == year) & d['label_complete'] & (d['label_end_date'] < end)]


def weekly_briers(rows, column):
    out = {}
    for t, w in rows.groupby('anchor_date'):
        p = w[column].astype(float)
        if p.notna().all():
            out[t] = float(((p - w['downside_label']) ** 2).mean())
    return out


def block_interval(diffs):
    x = np.asarray(diffs, dtype=float)
    n = len(x)
    rng = np.random.default_rng(SEED)
    starts_per = math.ceil(n / BLOCK_WEEKS)
    means = np.empty(REPLICATES)
    for i in range(REPLICATES):
        idx = np.concatenate([(s + np.arange(BLOCK_WEEKS)) % n for s in rng.integers(0, n, starts_per)])[:n]
        means[i] = x[idx].mean()
    return [float(np.quantile(means, .025)), float(np.quantile(means, .975))]


def main():
    a = arguments()
    recorded = json.load(open(a.recorded))
    prior = recorded['plan']['training_through_2015']['prior']
    expected = {r['year']: r['metrics'] for r in recorded['results']
                if r['id'] == 'S0_risk_only' and r['fraction'] == 0.1}
    d, shifts = recalibrate(load(a.data))
    d['p_training_constant'] = prior
    report = {'purpose': __doc__.split('\n\n')[0],
              'settings': {'window_days': WINDOW_DAYS, 'minimum_trailing_weeks': MIN_WEEKS,
                           'shift': 'intercept-only, mean-matching (MLE)', 'bootstrap':
                           {'block_weeks': BLOCK_WEEKS, 'replicates': REPLICATES, 'seed': SEED},
                           'training_constant': prior},
              'years': {}, 'shifts': shifts}
    for year in YEARS:
        rows = realised(d, year)
        # Gate 1: the original probabilities reproduce the recorded Brier and AP.
        weeks = {c: weekly_briers(rows, c) for c in
                 ('risk_score', 'p_recal', 'p_rolling_constant', 'p_training_constant')}
        common = sorted(set.intersection(*(set(w) for w in weeks.values())))
        brier = {c: float(np.mean([w[t] for t in common])) for c, w in weeks.items()}
        original_all = float(np.mean(list(weeks['risk_score'].values())))
        ap = {c: [weekly_ap(w, c) for _, w in rows.groupby('anchor_date')] for c in ('risk_score', 'p_recal')}
        ap_mean = {c: float(np.mean([x for x in v if x is not None])) for c, v in ap.items()}
        gaps = {'brier': abs(original_all - expected[year]['brier']),
                'ap': abs(ap_mean['risk_score'] - expected[year]['mean_weekly_ap'])}
        if max(gaps.values()) > a.tolerance:
            sys.exit('Reproduction failed for %d: %s' % (year, gaps))
        # Gate 2: ranking unchanged, so AP is identical week by week.
        max_ap_change = max(abs(x - y) for x, y in zip(ap['risk_score'], ap['p_recal']) if x is not None)
        if max_ap_change > 1e-12:
            sys.exit('Recalibration changed the ranking in %d (AP change %g)' % (year, max_ap_change))
        diffs = {c: [weeks['p_recal'][t] - weeks[c][t] for t in common]
                 for c in ('risk_score', 'p_rolling_constant', 'p_training_constant')}
        quarters = []
        for q, w in rows.groupby(rows['anchor_date'].dt.quarter):
            quarters.append({'quarter': int(q), 'rows': int(len(w)), 'realised_rate': float(w['downside_label'].mean()),
                             'mean_original': float(w['risk_score'].mean()), 'mean_recalibrated': float(w['p_recal'].mean())})
        compared = {str(pd.Timestamp(t).date()) for t in common}
        applied = [s for s in shifts if s['applied'] and s['cutoff'] in compared]
        report['years'][str(year)] = {
            'rows': int(len(rows)), 'weeks_compared': len(common), 'weeks_recalibrated': len(applied),
            'realised_rate': float(rows['downside_label'].mean()),
            'mean_prediction': {'original': float(rows['risk_score'].mean()), 'recalibrated': float(rows['p_recal'].mean())},
            'brier': brier, 'recorded_brier_reproduced': True, 'max_weekly_ap_change': max_ap_change,
            'recalibrated_minus': {c: {'brier_difference': float(np.mean(v)), 'interval_95': block_interval(v)}
                                   for c, v in diffs.items()},
            'quarters': quarters}
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / 'recalibration.json').write_text(json.dumps(report, indent=2))
    (out / 'recalibration.md').write_text(markdown(report))
    print(markdown(report))


def markdown(r):
    pct = lambda x: '%.1f%%' % (100 * x)
    s = r['settings']
    lines = ['# Rolling intercept recalibration (frozen model, ranking unchanged)', '',
             'Window %d days of matured outcomes, at least %d weeks; intercept-only shift. Exploratory: 2017 was read before.' %
             (s['window_days'], s['minimum_trailing_weeks']), '',
             '| Year | Weeks recalibrated | Realised rate | Mean original | Mean recalibrated | Brier original | Brier recalibrated | Brier rolling constant | Brier training constant |',
             '|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    for y, v in r['years'].items():
        b = v['brier']
        lines.append('| %s | %d of %d | %s | %s | %s | %.4f | %.4f | %.4f | %.4f |' % (
            y, v['weeks_recalibrated'], v['weeks_compared'], pct(v['realised_rate']), pct(v['mean_prediction']['original']),
            pct(v['mean_prediction']['recalibrated']), b['risk_score'], b['p_recal'], b['p_rolling_constant'],
            b['p_training_constant']))
    lines += ['', '| Year | Recalibrated minus | Brier difference | 95% block interval |', '|---|---|---:|---|']
    names = {'risk_score': 'original', 'p_rolling_constant': 'rolling constant', 'p_training_constant': 'training constant'}
    for y, v in r['years'].items():
        for c, x in v['recalibrated_minus'].items():
            lines.append('| %s | %s | %+.4f | [%+.4f, %+.4f] |' % (y, names[c], x['brier_difference'], *x['interval_95']))
    lines += ['', '| Year | Quarter | Rows | Realised | Mean original | Mean recalibrated |', '|---|---:|---:|---:|---:|---:|']
    for y, v in r['years'].items():
        for q in v['quarters']:
            lines.append('| %s | Q%d | %d | %s | %s | %s |' % (y, q['quarter'], q['rows'], pct(q['realised_rate']),
                         pct(q['mean_original']), pct(q['mean_recalibrated'])))
    lines += ['', 'Checks: recorded Brier and AP reproduced; weekly AP unchanged by recalibration (max change %s).' %
              ', '.join('%s %.1e' % (y, v['max_weekly_ap_change']) for y, v in r['years'].items())]
    return '\n'.join(lines) + '\n'


if __name__ == '__main__':
    main()
