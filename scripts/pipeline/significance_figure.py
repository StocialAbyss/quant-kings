"""Plot the resampling tests behind Section 4 (Appendix figure): the 1,000-shuffle Monte Carlo null of
mean weekly AP against chance, and the exact block sign-flip null of model minus baseline.

The replicates were not saved by downside_significance.py, so this reruns the same tests with the same
seeds on the saved 2016/2017 scores, without Spark, and stops unless the result agrees with the recorded
run (R2/downside-significance.json): observed AP and AP difference equal to 1e-9, exact sign-flip p equal,
Monte Carlo p equal, null mean within 0.002 (row order inside a week can differ from Spark's collect order,
so individual shuffles differ while their distribution does not).

    python3 significance_figure.py --data data \
        --recorded evidence/project/final-full-ref-2/downside-significance.json --out out
"""
import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from downside_significance import BLOCK_WEEKS, average_precision, build_weeks, mean_weekly_ap  # noqa: E402

YEARS = (2016, 2017)
SEED = 1234
NULL_MEAN_TOL = 0.002
SURFACE, INK, INK_2, MUTED, GRID, AXIS = '#fcfcfb', '#0b0b0b', '#52514e', '#898781', '#e1e0d9', '#c3c2b7'
MODEL_COLOR, BASELINE_COLOR = '#2a78d6', '#eb6834'
MODEL_LIGHT, BASELINE_LIGHT, NULL_FILL = '#9ec5f4', '#f6b896', '#c3c2b7'


def load_weeks(data, year):
    def read(*parts):
        path = Path(data).joinpath(*parts, str(year))
        if not path.exists():
            sys.exit('Missing input folder: %s' % path)
        df = pd.read_parquet(path)
        for c in ('anchor_date', 'label_end_date'):
            if c in df.columns:
                df[c] = pd.to_datetime(df[c])
        return df
    frame = read('frames')
    frame = frame[frame['label_complete'].fillna(False).astype(bool)
                  & (frame['label_end_date'] < pd.Timestamp('%d-01-01' % (year + 1)))]
    model = read('scores')[['Name', 'anchor_date', 'risk_score']].rename(columns={'risk_score': 'm'})
    base = read('baselines', 'history_frequency')[['Name', 'anchor_date', 'risk_score']].rename(columns={'risk_score': 'b'})
    rows = (frame[['Name', 'anchor_date', 'downside_label']]
            .merge(model, on=['Name', 'anchor_date'], validate='one_to_one')
            .merge(base, on=['Name', 'anchor_date'], validate='one_to_one')
            .sort_values(['anchor_date', 'Name']))
    return build_weeks([(a.date(), float(l), float(m), float(b))
                        for a, l, m, b in rows[['anchor_date', 'downside_label', 'm', 'b']].itertuples(index=False)])


def shuffle_null(weeks, key, replicates, seed):
    """Same loop as downside_significance.label_permutation, keeping every replicate."""
    rng = np.random.default_rng(seed)
    observed, _ = mean_weekly_ap(weeks, key)
    null = np.empty(replicates)
    for r in range(replicates):
        values = [average_precision(rng.permutation(w['labels']), *w[key]) for w in weeks]
        values = [v for v in values if v is not None]
        null[r] = sum(values) / len(values)
    p = float((1 + np.sum(null >= observed - 1e-12)) / (replicates + 1))
    return observed, null, p


def sign_flip_null(weeks):
    """Exact enumeration, as downside_significance.block_sign_flip does for 6-7 blocks."""
    d = []
    for w in weeks:
        m, b = average_precision(w['labels'], *w['model']), average_precision(w['labels'], *w['baseline'])
        if m is not None and b is not None:
            d.append(m - b)
    d = np.asarray(d)
    blocks = np.arange(len(d)) // BLOCK_WEEKS
    k = int(blocks.max()) + 1
    sums = np.array([d[blocks == i].sum() for i in range(k)])
    codes = np.arange(2 ** k)[:, None]
    signs = np.where((codes >> np.arange(k)) & 1, -1.0, 1.0)
    null = signs @ sums / len(d)
    observed = float(d.mean())
    return observed, null, float(np.mean(np.abs(null) >= abs(observed) - 1e-12)), k


def check(year, rec, res):
    problems = []
    mc, bc, mb = rec['model_vs_chance'], rec['baseline_vs_chance'], rec['model_minus_baseline']
    for name, (obs, null, p), r in (('model', res['model'], mc), ('baseline', res['baseline'], bc)):
        if abs(obs - r['observed']) > 1e-9:
            problems.append('%d %s observed AP %.12f != recorded %.12f' % (year, name, obs, r['observed']))
        if abs(p - r['p_value']) > 1e-12:
            problems.append('%d %s Monte Carlo p %.6f != recorded %.6f' % (year, name, p, r['p_value']))
        if abs(null.mean() - r['null_mean']) > NULL_MEAN_TOL:
            problems.append('%d %s null mean %.4f vs recorded %.4f' % (year, name, null.mean(), r['null_mean']))
    obs, null, p, _ = res['flip']
    if abs(obs - mb['observed_mean_difference']) > 1e-9:
        problems.append('%d AP difference %.12f != recorded %.12f' % (year, obs, mb['observed_mean_difference']))
    if abs(p - mb['p_value_two_sided']) > 1e-12:
        problems.append('%d sign-flip p %.6f != recorded %.6f' % (year, p, mb['p_value_two_sided']))
    return problems


def plot(results, path):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    from matplotlib.patches import Patch
    plt.rcParams.update({'figure.facecolor': SURFACE, 'axes.facecolor': SURFACE, 'savefig.facecolor': SURFACE,
                         'axes.edgecolor': AXIS, 'axes.labelcolor': INK_2, 'xtick.color': INK_2, 'ytick.color': INK_2,
                         'text.color': INK, 'font.size': 9, 'axes.titlesize': 10, 'axes.titleweight': 'bold',
                         'axes.titlelocation': 'left', 'legend.frameon': False,
                         'font.family': 'DejaVu Sans'})  # same font in CloudShell and locally
    fig, axes = plt.subplots(2, 2, figsize=(11, 7.0))
    for col, year in enumerate(YEARS):
        res = results[year]
        ax = axes[0][col]
        (m_obs, m_null, _), (b_obs, b_null, _) = res['model'], res['baseline']
        lo = min(m_null.min(), b_null.min()) - 0.005
        hi = max(m_obs, b_obs) + 0.03
        bins = np.linspace(lo, hi, 90)
        ax.hist(m_null, bins=bins, color=MODEL_LIGHT, edgecolor=SURFACE, linewidth=0.4)
        ax.hist(b_null, bins=bins, color=BASELINE_LIGHT, edgecolor=SURFACE, linewidth=0.4, alpha=0.85)
        top = ax.get_ylim()[1]
        right = max(m_obs, b_obs)
        for obs, color, label in ((m_obs, MODEL_COLOR, 'model'), (b_obs, BASELINE_COLOR, 'baseline')):
            ax.axvline(obs, color=color, linewidth=2)
            outer = obs == right   # rightmost line labelled on its right, the other on its left: never crossing
            ax.annotate('%s %.3f' % (label, obs), (obs, top * (0.92 if outer else 0.78)), xytext=(4 if outer else -4, 0),
                        textcoords='offset points', ha='left' if outer else 'right', va='center', fontsize=8, color=INK_2)
        ax.annotate('shuffled labels\nmean %.3f' % m_null.mean(), (m_null.max(), top * 0.45), xytext=(6, 0),
                    textcoords='offset points', ha='left', fontsize=8, color=INK_2)
        ax.set_title('%d%s vs chance: %s shuffles, model p = %.3f' % (year, ' (held-out)' if year == 2017 else '', format(len(m_null), ','), res['model'][2]))
        ax.set_xlabel('Mean weekly AP')
        ax.set_ylabel('Shuffles')

        ax = axes[1][col]
        obs, null, p, k = res['flip']
        width = max(abs(null).max(), abs(obs)) * 1.15
        bins = np.linspace(-width, width, 25)
        extreme = np.abs(null) >= abs(obs) - 1e-12
        ax.hist(null[~extreme], bins=bins, color=NULL_FILL, edgecolor=SURFACE, linewidth=0.6)
        ax.hist(null[extreme], bins=bins, color=MUTED, edgecolor=SURFACE, linewidth=0.6)
        ax.axvline(obs, color=MODEL_COLOR if obs > 0 else BASELINE_COLOR, linewidth=2)
        ax.set_ylim(0, ax.get_ylim()[1] * 1.22)   # headroom so the label sits above the tallest bar
        ax.annotate('observed %+.3f\n(%s ahead)' % (obs, 'model' if obs > 0 else 'baseline'),
                    (obs, ax.get_ylim()[1] * 0.97), xytext=(6 if obs < 0 else -6, 0), textcoords='offset points',
                    ha='left' if obs < 0 else 'right', va='top', fontsize=8, color=INK_2,
                    bbox=dict(boxstyle='square,pad=0.25', facecolor=SURFACE, edgecolor='none'))
        ax.set_title('%d model − baseline: all %d block sign flips, p = %.2f' % (year, 2 ** k, p))
        ax.set_xlabel('Mean weekly AP difference, model − history_frequency')
        ax.set_ylabel('Sign patterns')
    for ax in axes.flat:
        ax.spines[['top', 'right', 'left']].set_visible(False)
        ax.grid(axis='y', color=GRID, linewidth=0.6)
        ax.set_axisbelow(True)
        ax.tick_params(length=0)
    handles = [Patch(color=MODEL_LIGHT, label='Model AP, labels shuffled within week'),
               Patch(color=BASELINE_LIGHT, label='Baseline AP, labels shuffled'),
               Line2D([], [], color=MODEL_COLOR, linewidth=2, label='S0_risk_only observed'),
               Line2D([], [], color=BASELINE_COLOR, linewidth=2, label='history_frequency observed'),
               Patch(color=MUTED, label='Sign patterns at least as extreme')]
    fig.legend(handles=handles, loc='upper left', bbox_to_anchor=(0.005, 0.955), ncol=5, fontsize=8)
    fig.suptitle('Both rankings sit far outside chance; the gap between them does not', x=0.01, ha='left',
                 fontweight='bold', fontsize=12)
    fig.tight_layout(rect=(0, 0, 1, 0.93))
    fig.savefig(path, dpi=200)


def main():
    a = argparse.ArgumentParser()
    a.add_argument('--data', required=True, help='folder holding frames/, scores/ and baselines/history_frequency/')
    a.add_argument('--recorded', required=True, help='evidence/project/final-full-ref-2/downside-significance.json')
    a.add_argument('--out', required=True)
    a.add_argument('--replicates', type=int, default=1000)
    args = a.parse_args()
    recorded = json.loads(Path(args.recorded).read_text())['years']
    results, problems, summary = {}, [], {}
    for year in YEARS:
        weeks = load_weeks(args.data, year)
        res = {'model': shuffle_null(weeks, 'model', args.replicates, SEED + year),
               'baseline': shuffle_null(weeks, 'baseline', args.replicates, SEED + year + 1),
               'flip': sign_flip_null(weeks)}
        results[year] = res
        problems += check(year, recorded[str(year)], res)
        summary[str(year)] = {
            'weeks': len(weeks),
            'model_vs_chance': {'observed': res['model'][0], 'p_value': res['model'][2],
                                'null_mean': float(res['model'][1].mean()), 'null': res['model'][1].round(6).tolist()},
            'baseline_vs_chance': {'observed': res['baseline'][0], 'p_value': res['baseline'][2],
                                   'null_mean': float(res['baseline'][1].mean()), 'null': res['baseline'][1].round(6).tolist()},
            'model_minus_baseline': {'observed': res['flip'][0], 'p_value_two_sided': res['flip'][2], 'blocks': res['flip'][3],
                                     'null': res['flip'][1].round(6).tolist()}}
    if problems:
        sys.exit('Does not match the recorded run, figure not written:\n  ' + '\n  '.join(problems))
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / 'significance-replicates.json').write_text(json.dumps(
        {'scope': 'Rerun of downside_significance.py tests with replicates kept; matches ' + args.recorded,
         'seeds': {'model': 'SEED + year', 'baseline': 'SEED + year + 1', 'SEED': SEED}, 'years': summary}, indent=1))
    plot(results, out / 'significance-tests.png')
    for y in YEARS:
        s = summary[str(y)]
        print('%d  model AP %.3f (null mean %.3f, p %.3f)  baseline AP %.3f  difference %+.3f (sign-flip p %.3f)' % (
            y, s['model_vs_chance']['observed'], s['model_vs_chance']['null_mean'], s['model_vs_chance']['p_value'],
            s['baseline_vs_chance']['observed'], s['model_minus_baseline']['observed'],
            s['model_minus_baseline']['p_value_two_sided']))
    print('All checks match the recorded run. Wrote', out / 'significance-tests.png')


if __name__ == '__main__':
    main()
