"""Permutation tests for the frozen downside model's saved 2016 and 2017 scores.

No fitting, selection or rescoring: this reads the scores the downside stage already saved and tests them.

1. Model against chance: within each week, shuffle the realised labels across stocks (scores fixed) and
   recompute mean weekly average precision (AP). Exchangeability holds within a week, so weeks keep their
   own size and event count. One-sided p = (1 + #null >= observed) / (R + 1).
2. Model against the history_frequency baseline: flip the sign of the weekly AP difference in blocks of
   8 consecutive weeks (overlapping 20-session outcomes make neighbouring weeks dependent). A year has
   only 6-7 blocks, so all 2**k patterns are enumerated and the two-sided p is exact, with a floor of
   2 / 2**k (0.031 for 2017). The test is coarse by construction; the floor is written to the output.

AP is the same tie-aware, non-interpolated AP as scripts/recovery/downside_metrics.rank_metrics, so the
observed values must equal the recorded mean weekly AP; the script stops if they do not.

    spark-submit downside_significance.py --downside-root <run root>/downside \
        --recorded downside-train.json --out downside-significance.json
"""
import argparse
import json
from pathlib import Path

import numpy as np

YEARS = (2016, 2017)
FRACTION = 0.1
BLOCK_WEEKS = 8


def week_layout(scores):
    """Sort one week's rows by descending score; return the order and the start index of each tie group."""
    scores = np.asarray(scores, dtype=float)
    order = np.argsort(-scores, kind='mergesort')
    s = scores[order]
    starts = np.flatnonzero(np.r_[True, s[1:] != s[:-1]])
    return order, starts


def average_precision(labels, order, starts):
    """Tie-aware AP: sum over score groups of (group events / all events) x (cumulative precision)."""
    y = np.asarray(labels, dtype=float)[order]
    p = np.add.reduceat(y, starts)
    n = np.diff(np.r_[starts, len(y)])
    total = p.sum()
    if total <= 0:
        return None
    return float(np.sum((p / total) * (np.cumsum(p) / np.cumsum(n))))


def mean_weekly_ap(weeks, key):
    """weeks: list of dicts with 'labels' and a (order, starts) layout under key."""
    values = [average_precision(w['labels'], *w[key]) for w in weeks]
    values = [v for v in values if v is not None]
    return sum(values) / len(values), values


def label_permutation(weeks, key, replicates, seed):
    rng = np.random.default_rng(seed)
    observed, _ = mean_weekly_ap(weeks, key)
    null = np.empty(replicates)
    for r in range(replicates):
        total, count = 0.0, 0
        for w in weeks:
            ap = average_precision(rng.permutation(w['labels']), *w[key])
            if ap is not None:
                total += ap
                count += 1
        null[r] = total / count
    return {'observed': observed, 'p_value': float((1 + np.sum(null >= observed - 1e-12)) / (replicates + 1)),
            'null_mean': float(null.mean()), 'null_q95': float(np.quantile(null, 0.95)),
            'null_q99': float(np.quantile(null, 0.99)), 'replicates': replicates, 'seed': seed}


def block_sign_flip(differences, replicates, seed, block=BLOCK_WEEKS, exact_limit=16):
    """With k blocks there are only 2**k sign patterns, so for k <= exact_limit every pattern is enumerated
    and the p-value is exact; the smallest attainable two-sided p is then 2 / 2**k (k=6 gives 0.031)."""
    d = np.asarray(differences, dtype=float)
    blocks = np.arange(len(d)) // block
    k = int(blocks.max()) + 1
    observed = float(d.mean())
    if k <= exact_limit:
        codes = np.arange(2 ** k)[:, None]
        signs = np.where((codes >> np.arange(k)) & 1, -1.0, 1.0)
        null = (signs[:, blocks] * d).mean(axis=1)
        p = float(np.mean(np.abs(null) >= abs(observed) - 1e-12))
        method, floor = 'exact enumeration of all %d block sign patterns' % 2 ** k, 2.0 / 2 ** k
    else:
        rng = np.random.default_rng(seed)
        signs = rng.choice([-1.0, 1.0], size=(replicates, k))
        null = (signs[:, blocks] * d).mean(axis=1)
        p = float((1 + np.sum(np.abs(null) >= abs(observed) - 1e-12)) / (replicates + 1))
        method, floor = 'Monte Carlo, %d replicates, seed %d' % (replicates, seed), 1.0 / (replicates + 1)
    return {'observed_mean_difference': observed, 'weeks': len(d), 'block_weeks': block, 'blocks': k,
            'p_value_two_sided': p, 'minimum_attainable_p': floor, 'method': method,
            'null_q025': float(np.quantile(null, 0.025)), 'null_q975': float(np.quantile(null, 0.975))}


def build_weeks(rows):
    """rows: (anchor_date, label, model_score, baseline_score) for realised forecasts, any order."""
    missing = sum(1 for r in rows if r[1] is None or r[2] is None or r[3] is None)
    if missing:  # Spark groups NULL scores as one tie; NaN here would not, so refuse rather than differ
        raise SystemExit('%d realised rows have a missing label or score' % missing)
    by_week = {}
    for anchor, label, model, base in rows:
        by_week.setdefault(str(anchor), []).append((label, model, base))
    weeks = []
    for anchor in sorted(by_week):
        r = by_week[anchor]
        weeks.append({'anchor_date': anchor, 'labels': np.array([x[0] for x in r], dtype=float),
                      'model': week_layout([x[1] for x in r]), 'baseline': week_layout([x[2] for x in r])})
    return weeks


def analyse(weeks, replicates, seed):
    model = label_permutation(weeks, 'model', replicates, seed)
    base = label_permutation(weeks, 'baseline', replicates, seed + 1)
    paired = [(average_precision(w['labels'], *w['model']), average_precision(w['labels'], *w['baseline'])) for w in weeks]
    diffs = [m - b for m, b in paired if m is not None and b is not None]
    return {'weeks': len(weeks), 'rows': int(sum(len(w['labels']) for w in weeks)),
            'model_vs_chance': model, 'baseline_vs_chance': base,
            'model_minus_baseline': block_sign_flip(diffs, replicates, seed + 2)}


def recorded_ap(train, model_id, year):
    for r in train['results']:
        if r['id'] == model_id and r['year'] == year and abs(r['fraction'] - FRACTION) < 1e-12:
            return r['metrics']['mean_weekly_ap']
    raise KeyError((model_id, year))


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--downside-root', required=True)
    p.add_argument('--recorded', required=True, help='downside-train.json from the same run')
    p.add_argument('--out', required=True)
    p.add_argument('--replicates', type=int, default=1000)
    p.add_argument('--seed', type=int, default=1234)
    a = p.parse_args()
    from pyspark.sql import SparkSession, functions as F
    spark = SparkSession.builder.appName('qk-downside-significance').getOrCreate()
    train = json.loads(Path(a.recorded).read_text())
    out = {'scope': 'Permutation tests on the saved scores of the frozen model and baseline; no fitting, '
                    'selection or rescoring. 2017 was read for the single recorded test; this re-analyses those '
                    'fixed scores.', 'application_id': spark.sparkContext.applicationId, 'years': {}}
    for year in YEARS:
        root = a.downside_root
        frame = spark.read.parquet(root + '/frames/' + str(year)).where(
            F.col('label_complete') & (F.col('label_end_date') < F.lit('%d-01-01' % (year + 1)).cast('date')))
        model = spark.read.parquet(root + '/scores/' + str(year)).select('Name', 'anchor_date', F.col('risk_score').alias('m'))
        base = spark.read.parquet(root + '/baselines/history_frequency/' + str(year)).select(
            'Name', 'anchor_date', F.col('risk_score').alias('b'))
        rows = (frame.select('Name', 'anchor_date', 'downside_label').join(model, ['Name', 'anchor_date'])
                .join(base, ['Name', 'anchor_date']).select('anchor_date', 'downside_label', 'm', 'b').collect())
        weeks = build_weeks([(r[0], r[1], r[2], r[3]) for r in rows])
        result = analyse(weeks, a.replicates, a.seed + year)
        for key, model_id in [('model_vs_chance', 'S0_risk_only'), ('baseline_vs_chance', 'history_frequency')]:
            recorded = recorded_ap(train, model_id, year)
            result[key]['recorded_mean_weekly_ap'] = recorded
            if abs(result[key]['observed'] - recorded) > 1e-9:
                raise SystemExit('%d %s: recomputed AP %.12f differs from recorded %.12f'
                                 % (year, model_id, result[key]['observed'], recorded))
        recorded_diff = train['intervals'][str(year)]['history_frequency']['average_precision']['mean']
        paired = result['model_minus_baseline']
        paired['recorded_interval_mean'] = recorded_diff
        if abs(paired['observed_mean_difference'] - recorded_diff) > 1e-9:
            raise SystemExit('%d: recomputed AP difference %.12f differs from recorded %.12f'
                             % (year, paired['observed_mean_difference'], recorded_diff))
        out['years'][str(year)] = result
    Path(a.out).write_text(json.dumps(out, indent=2))
    print(json.dumps({y: {'model_p': v['model_vs_chance']['p_value'],
                          'model_minus_baseline': v['model_minus_baseline']['observed_mean_difference'],
                          'paired_p': v['model_minus_baseline']['p_value_two_sided']} for y, v in out['years'].items()}, indent=2))
    spark.stop()


if __name__ == '__main__':
    main()
