"""Task 4 report step: read the small Hive summary, reconcile it, state findings and draw the charts.

Input is only the aggregate CSV written by sql/05_task4_downside.sql (a few hundred rows), so this
runs on the primary node. Every financial row was grouped and counted on the cluster by Hive.

    python downside_report.py --summary summary.csv --cuts cuts.csv \
        --downside-train downside-train.json --out-dir evidence/task4
"""
import argparse
import json
import math
from pathlib import Path

SUMMARY_COLUMNS = [('question', str), ('score_year', int), ('dim1', str), ('dim2', str), ('weeks', int),
                   ('forecast_rows', int), ('events', float), ('alerts', int), ('alert_events', float),
                   ('event_rate', float), ('alert_share', float), ('precision_at_budget', float),
                   ('recall_at_budget', float), ('lift', float), ('mean_risk_score', float),
                   ('base_alerts', int), ('base_alert_events', float), ('base_precision', float), ('base_lift', float)]
CUT_COLUMNS = [('measure', str), ('observations', int), ('c1', float), ('c2', float), ('c3', float), ('c4', float)]
ORDER = {'q1_quarter': ['Q1', 'Q2', 'Q3', 'Q4'], 'q1_volatility': ['low', 'medium', 'high'],
         'q2_volume': ['V1', 'V2', 'V3', 'V4', 'V5'], 'q3_tone': ['negative', 'middle', 'positive'],
         'q3_intensity': ['quiet', 'normal', 'busy'],
         'q1_calibration': ['D%02d' % d for d in range(1, 11)]}
YEARS = (2016, 2017)
PRIMARY_FRACTION = 0.1
MODEL_ID = 'S0_risk_only'
BASELINE_ID = 'history_frequency'

# Chart tokens: the dataviz reference palette (light mode), validated with validate_palette.js.
# Model vs baseline (Q1 charts): slots 1-2, CVD dE 24.7, normal dE 33.6, both >= 3:1 on the surface.
# 2016 vs 2017 (Q2/Q3 charts, never drawn with the model/baseline pair): slots 3 and 7, CVD dE 27.1,
# normal dE 32.8; aqua is below 3:1, so those charts carry direct labels and a legend.
SURFACE, INK, INK_2, MUTED, GRID, AXIS = '#fcfcfb', '#0b0b0b', '#52514e', '#898781', '#e1e0d9', '#c3c2b7'
MODEL_COLOR, BASELINE_COLOR = '#2a78d6', '#eb6834'
YEAR_COLOR = {2016: '#1baf7a', 2017: '#6250d6'}
SEQUENTIAL = ['#cde2fb', '#9ec5f4', '#6da7ec', '#3987e5', '#256abf', '#184f95']  # reference blue ramp 100-600


def _value(text, kind):
    text = text.strip()
    if text in ('\\N', '', 'NULL', 'null'):
        return None
    if kind is int:
        return int(float(text))
    return kind(text)


def parse(text, columns):
    rows = []
    for line in text.splitlines():
        if not line.strip():
            continue
        parts = line.split(',')
        if len(parts) != len(columns):
            raise ValueError('Expected %d fields, got %d: %r' % (len(columns), len(parts), line))
        rows.append({name: _value(part, kind) for (name, kind), part in zip(columns, parts)})
    return rows


def pick(summary, question, year=None, dim2='all'):
    out = [r for r in summary if r['question'] == question and (year is None or r['score_year'] == year)
           and (dim2 is None or r['dim2'] == dim2)]
    order = ORDER.get(question)
    if order:
        out.sort(key=lambda r: (r['score_year'], order.index(r['dim1']) if r['dim1'] in order else len(order), r['dim1']))
    else:
        out.sort(key=lambda r: (r['score_year'], r['dim1'], r['dim2']))
    return out


def confusion(row, prefix=''):
    """TP/FP/FN/TN at the alert budget from one summary row; prefix '' = model, 'base_' = baseline."""
    alerts, hits = row[prefix + 'alerts'], row[prefix + 'alert_events']
    fn = row['events'] - hits
    return {'tp': hits, 'fp': alerts - hits, 'fn': fn, 'tn': row['forecast_rows'] - alerts - fn}


def reconcile(summary, downside_train):
    """Hive's overall counts must equal the recorded Spark evaluation of the same alerts, model and baseline."""
    recorded = {(r['id'], r['year']): r['metrics'] for r in downside_train['results']
                if abs(r['fraction'] - PRIMARY_FRACTION) < 1e-12}
    out = {}
    for year in YEARS:
        hive = next((r for r in summary if r['question'] == 'overall' and r['score_year'] == year), None)
        model, base = recorded.get((MODEL_ID, year)), recorded.get((BASELINE_ID, year))
        if hive is None or model is None or base is None:
            out[str(year)] = {'matches': False, 'reason': 'missing Hive or recorded row'}
            continue
        pairs = {'rows': (hive['forecast_rows'], model['rows']), 'events': (hive['events'], model['events']),
                 'alerts': (hive['alerts'], model['alerts']), 'alert_events': (hive['alert_events'], model['tp']),
                 'weeks': (hive['weeks'], model['weeks']),
                 'baseline_alerts': (hive['base_alerts'], base['alerts']),
                 'baseline_alert_events': (hive['base_alert_events'], base['tp'])}
        out[str(year)] = {'pairs': {k: {'hive': a, 'spark': b} for k, (a, b) in pairs.items()},
                          'matches': all(a is not None and abs(float(a) - float(b)) < 1e-9 for a, b in pairs.values())}
    out['all_match'] = all(v['matches'] for k, v in out.items() if k in map(str, YEARS))
    return out


def _fmt(x, pct=False):
    if x is None or (isinstance(x, float) and not math.isfinite(x)):
        return 'n/a'
    return '%.1f%%' % (100 * x) if pct else '%.2f' % x


def findings(summary):
    """Plain statements computed from the table, so the report quotes numbers the run produced."""
    f = {}
    for year in YEARS:
        overall = pick(summary, 'overall', year)
        if overall:
            o = overall[0]
            f['overall_%d' % year] = ('%d: watchlist precision %s (model) vs %s (history_frequency baseline) vs %s '
                                      'event rate for all names; model lift %s, recall %s.' % (
                                          year, _fmt(o['precision_at_budget'], True), _fmt(o['base_precision'], True),
                                          _fmt(o['event_rate'], True), _fmt(o['lift']), _fmt(o['recall_at_budget'], True)))
            c, b = confusion(o), confusion(o, 'base_')
            f['confusion_%d' % year] = ('%d at the 10%% budget: model TP %d, FP %d, FN %d, TN %d; baseline TP %d, FP %d, '
                                        'FN %d, TN %d.' % (year, c['tp'], c['fp'], c['fn'], c['tn'],
                                                           b['tp'], b['fp'], b['fn'], b['tn']))
        quarters = [r for r in pick(summary, 'q1_quarter', year) if r['precision_at_budget'] is not None]
        if quarters:
            wins = [r['dim1'] for r in quarters if r['base_precision'] is not None
                    and r['precision_at_budget'] > r['base_precision']]
            f['q1_quarters_%d' % year] = '%d: model precision above the baseline in %d of %d quarters (%s); ' % (
                year, len(wins), len(quarters), ', '.join(wins) or 'none') + '; '.join(
                '%s %s vs %s' % (r['dim1'], _fmt(r['precision_at_budget'], True), _fmt(r['base_precision'], True))
                for r in quarters) + '.'
        vol = [r for r in pick(summary, 'q1_volatility', year) if r['dim1'] in ORDER['q1_volatility']]
        total, base_total = sum(v['alerts'] for v in vol), sum(v['base_alerts'] or 0 for v in vol)
        if vol and total:
            f['q1_volatility_%d' % year] = '%d: ' % year + '; '.join(
                '%s volatility: model %s of alerts (precision %s), baseline %s of alerts (precision %s), base rate %s' % (
                    r['dim1'], _fmt(r['alerts'] / total, True), _fmt(r['precision_at_budget'], True),
                    _fmt((r['base_alerts'] or 0) / base_total if base_total else None, True),
                    _fmt(r['base_precision'], True), _fmt(r['event_rate'], True)) for r in vol) + '.'
        vq = {r['dim1']: r for r in pick(summary, 'q2_volume', year)}
        if 'V1' in vq and 'V5' in vq:
            f['q2_volume_%d' % year] = ('%d: event rate %s in the lowest relative-volume fifth vs %s in the highest.'
                                        % (year, _fmt(vq['V1']['event_rate'], True), _fmt(vq['V5']['event_rate'], True)))
        gaps = []
        for group in ORDER['q1_volatility']:
            cells = {r['dim1']: r for r in pick(summary, 'q2_volume_volatility', year, dim2=group)}
            if 'V1' in cells and 'V5' in cells:
                gaps.append('%s vol %+.1f pts' % (group, 100 * (cells['V5']['event_rate'] - cells['V1']['event_rate'])))
        if gaps:
            f['q2_within_volatility_%d' % year] = '%d: high-minus-low volume event-rate gap within volatility terciles: %s.' % (
                year, ', '.join(gaps))
        tone = [r for r in pick(summary, 'q3_tone', year) if r['dim1'] in ORDER['q3_tone']]
        if tone:
            f['q3_tone_%d' % year] = '%d: ' % year + '; '.join(
                '%s tone (%d weeks): event rate %s, precision %s' % (r['dim1'], r['weeks'], _fmt(r['event_rate'], True),
                                                                     _fmt(r['precision_at_budget'], True)) for r in tone) + '.'
        cover = {r['dim1']: r for r in pick(summary, 'q3_tone', year)}
        covered = sum(r['forecast_rows'] for k, r in cover.items() if k != 'no_coverage')
        total_rows = sum(r['forecast_rows'] for r in cover.values())
        if total_rows:
            f['q3_coverage_%d' % year] = '%d: %d of %d realised forecasts (%s) have GDELT context.' % (
                year, covered, total_rows, _fmt(covered / total_rows, True))
        cal = calibration(summary, year)
        if cal:
            f['q1_calibration_%d' % year] = (
                '%d: mean predicted probability %s against a realised event rate %s (calibration in the large %+.1f pts); '
                'decile-weighted mean absolute gap %.1f pts; top decile predicted %s, realised %s; bottom decile predicted %s, '
                'realised %s; realised rate rises in %d of 9 steps between adjacent deciles.' % (
                    year, _fmt(cal['mean_predicted'], True), _fmt(cal['event_rate'], True), 100 * cal['in_the_large'],
                    100 * cal['weighted_absolute_gap'], _fmt(cal['top']['predicted'], True), _fmt(cal['top']['realised'], True),
                    _fmt(cal['bottom']['predicted'], True), _fmt(cal['bottom']['realised'], True), cal['rising_steps']))
    return f


def calibration(summary, year):
    """Reliability by predicted-probability decile: mean predicted (AVG risk_score) against realised event rate."""
    deciles = [r for r in pick(summary, 'q1_calibration', year) if r['dim1'] in ORDER['q1_calibration']]
    if len(deciles) != 10 or any(r['mean_risk_score'] is None for r in deciles):
        return None
    n = sum(r['forecast_rows'] for r in deciles)
    predicted = sum(r['mean_risk_score'] * r['forecast_rows'] for r in deciles) / n
    realised = sum(r['events'] for r in deciles) / n
    return {'year': year, 'rows': n, 'mean_predicted': predicted, 'event_rate': realised,
            'in_the_large': predicted - realised,
            'weighted_absolute_gap': sum(abs(r['mean_risk_score'] - r['event_rate']) * r['forecast_rows'] for r in deciles) / n,
            'max_absolute_gap': max(abs(r['mean_risk_score'] - r['event_rate']) for r in deciles),
            'rising_steps': sum(b['event_rate'] > a['event_rate'] for a, b in zip(deciles, deciles[1:])),
            'top': {'predicted': deciles[-1]['mean_risk_score'], 'realised': deciles[-1]['event_rate']},
            'bottom': {'predicted': deciles[0]['mean_risk_score'], 'realised': deciles[0]['event_rate']},
            'deciles': [{'decile': r['dim1'], 'rows': r['forecast_rows'], 'events': r['events'],
                         'mean_predicted': r['mean_risk_score'], 'realised': r['event_rate']} for r in deciles]}


def tables(summary):
    keep = ['score_year', 'dim1', 'dim2', 'weeks', 'forecast_rows', 'events', 'alerts', 'alert_events', 'event_rate',
            'precision_at_budget', 'recall_at_budget', 'lift', 'mean_risk_score', 'base_alerts', 'base_alert_events',
            'base_precision', 'base_lift']
    out = {q: [{k: r[k] for k in keep} for r in pick(summary, q, dim2=None)]
           for q in ['overall', 'q1_quarter', 'q1_volatility', 'q1_quarter_volatility', 'q1_calibration', 'q2_volume',
                     'q2_volume_volatility', 'q3_tone', 'q3_intensity', 'q3_tone_volatility']}
    out['confusion'] = [{'score_year': r['score_year'], 'model': confusion(r), 'baseline': confusion(r, 'base_')}
                        for r in pick(summary, 'overall')]
    out['calibration'] = [c for c in (calibration(summary, y) for y in YEARS) if c]
    return out


# ---- charts -------------------------------------------------------------------------------------
def _style(plt):
    plt.rcParams.update({'figure.facecolor': SURFACE, 'axes.facecolor': SURFACE, 'savefig.facecolor': SURFACE,
                         'axes.edgecolor': AXIS, 'axes.labelcolor': INK_2, 'xtick.color': INK_2, 'ytick.color': INK_2,
                         'text.color': INK, 'font.size': 9, 'axes.titlesize': 10, 'axes.titleweight': 'bold',
                         'axes.titlelocation': 'left', 'svg.fonttype': 'none', 'legend.frameon': False})


def _tidy(ax, reference=None):
    ax.spines[['top', 'right', 'left']].set_visible(False)
    ax.spines['bottom'].set_color(AXIS)
    ax.grid(axis='y', color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)
    if reference is not None:
        ax.axhline(reference, color=MUTED, linewidth=1, linestyle=(0, (4, 3)), zorder=1)


def _legend(fig, handles=None, labels=None, ax=None):
    """One legend for the figure, top right beside the title, clear of every plotted mark."""
    if handles is None:
        handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc='upper right', bbox_to_anchor=(0.99, 0.995), ncol=len(labels), fontsize=8)


def _year_bars(ax, summary, question, metric, scale=1.0, dim2='all'):
    """Grouped bars, one per year, with week counts under each group (Q3)."""
    import numpy as np
    order = ORDER[question]
    x = np.arange(len(order))
    width = 0.38
    drawn = False
    for k, year in enumerate(YEARS):
        cells = {r['dim1']: r for r in pick(summary, question, year, dim2=dim2)}
        values = [cells[g][metric] * scale if g in cells and cells[g][metric] is not None else np.nan for g in order]
        if all(np.isnan(values)):
            continue
        drawn = True
        bars = ax.bar(x + (k - 0.5) * width, values, width - 0.04, color=YEAR_COLOR[year], label=str(year), zorder=2)
        for bar, value in zip(bars, values):
            if not np.isnan(value):
                ax.annotate(('%.0f%%' if scale == 100 else '%.2f') % value, (bar.get_x() + bar.get_width() / 2, value),
                            xytext=(0, 2), textcoords='offset points', ha='center', va='bottom', fontsize=7, color=INK_2)
    labels = []
    for g in order:
        n = [str(r['weeks']) for y in YEARS for r in pick(summary, question, y, dim2=dim2) if r['dim1'] == g]
        labels.append(g + ('\n' + '/'.join(n) + ' wks' if n else ''))
    ax.set_xticks(x, labels)
    return drawn


def _model_vs_baseline(ax, summary, question, year):
    """Q1: precision of the model and the baseline per group, with the group's own event rate as a tick."""
    import numpy as np
    order = ORDER[question]
    cells = {r['dim1']: r for r in pick(summary, question, year)}
    x = np.arange(len(order))
    width = 0.36
    for k, (metric, color, label) in enumerate([('precision_at_budget', MODEL_COLOR, 'S0_risk_only model'),
                                                ('base_precision', BASELINE_COLOR, 'history_frequency baseline')]):
        values = [100 * cells[g][metric] if g in cells and cells[g][metric] is not None else np.nan for g in order]
        ax.bar(x + (k - 0.5) * width, values, width - 0.04, color=color, label=label, zorder=2)
        for xi, (g, v) in enumerate(zip(order, values)):
            if np.isnan(v) and g in cells and not cells[g]['alerts' if k == 0 else 'base_alerts']:
                ax.annotate('no\nalerts', (xi + (k - 0.5) * width, 0), xytext=(0, 3), textcoords='offset points',
                            ha='center', va='bottom', fontsize=7, color=INK_2, annotation_clip=False)
    rates = [100 * cells[g]['event_rate'] if g in cells else np.nan for g in order]
    ax.scatter(x, rates, marker='_', s=900, linewidths=2, color=INK_2, zorder=3, label='Event rate, all names in group')
    counts = ['%s\n%s rows\nalerts %s / %s' % (g, format(cells[g]['forecast_rows'], ','), format(cells[g]['alerts'], ','),
                                             format(cells[g]['base_alerts'] or 0, ',')) if g in cells else g for g in order]
    ax.set_xticks(x, counts)
    _tidy(ax)


def charts(summary, out_dir):
    try:
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
        import matplotlib.dates as mdates
        from matplotlib.lines import Line2D
        from matplotlib.patches import Patch
        import numpy as np
        from datetime import date
    except ImportError as error:
        return {'skipped': 'matplotlib unavailable: ' + str(error)}
    _style(plt)
    out_dir = Path(out_dir)
    made = []

    def save(fig, name, note):
        fig.text(0.01, 0.005, note, fontsize=7, color=MUTED, ha='left', va='bottom')
        for ext in ('png', 'svg'):
            fig.savefig(out_dir / (name + '.' + ext), dpi=150, bbox_inches='tight', metadata={'Date': None} if ext == 'svg' else None)
        plt.close(fig)
        made.append(name)

    # Q1a: model vs baseline precision by quarter and by volatility tercile, one row per year.
    fig, axes = plt.subplots(2, 2, figsize=(11, 7.2), sharey=True, gridspec_kw={'width_ratios': [4, 3]})
    for row, year in enumerate(YEARS):
        _model_vs_baseline(axes[row][0], summary, 'q1_quarter', year)
        _model_vs_baseline(axes[row][1], summary, 'q1_volatility', year)
        axes[row][0].set_title('%d%s, by quarter' % (year, ' (held-out test)' if year == 2017 else ' (validation)'))
        axes[row][1].set_title('%d, by volatility tercile' % year)
        axes[row][0].set_ylabel('% of alerted names with an event')
    handles = [Patch(color=MODEL_COLOR, label='S0_risk_only model'),
               Patch(color=BASELINE_COLOR, label='history_frequency baseline'),
               Line2D([], [], color=INK_2, linewidth=2, label='Event rate, all names in group')]
    fig.legend(handles=handles, loc='upper left', bbox_to_anchor=(0.005, 0.955), ncol=3, fontsize=8)
    fig.suptitle('Q1  Where is the watchlist reliable, and does it beat the Task 3 baseline?', x=0.01, ha='left',
                 fontweight='bold', fontsize=12)
    fig.tight_layout(rect=(0, 0.035, 1, 0.92))
    save(fig, 'task4-q1-reliability', 'Bars: precision of each top-10% weekly watchlist (alerts: model / baseline). Tick: event '
         'rate of all names in the group (random picks). Volatility terciles use 2016 cut points; Q4 2017 forecasts maturing after 31 Dec are excluded.')

    # Q1b: confusion matrices at the 10% budget, 2017 held-out test, model and baseline.
    overall = {r['score_year']: r for r in pick(summary, 'overall')}
    if 2017 in overall:
        fig, axes = plt.subplots(1, 2, figsize=(9, 3.9))
        o = overall[2017]
        for ax, prefix, title in [(axes[0], '', 'S0_risk_only model'), (axes[1], 'base_', 'history_frequency baseline')]:
            c = confusion(o, prefix)
            grid = np.array([[c['tp'], c['fn']], [c['fp'], c['tn']]], dtype=float)
            share = grid / grid.sum()
            steps = np.clip((share * len(SEQUENTIAL) / share.max()).astype(int), 0, len(SEQUENTIAL) - 1)
            for i in range(2):
                for j in range(2):
                    color = SEQUENTIAL[steps[i, j]]
                    ax.add_patch(plt.Rectangle((j, 1 - i), 0.98, 0.98, color=color))
                    ink = SURFACE if steps[i, j] >= 4 else INK
                    ax.text(j + 0.49, 1.49 - i, '%s\n%.1f%%' % (format(int(grid[i, j]), ','), 100 * share[i, j]),
                            ha='center', va='center', fontsize=10, color=ink)
            ax.set_xlim(0, 2)
            ax.set_ylim(0, 2)
            ax.set_xticks([0.49, 1.49], ['Alerted', 'Not alerted'])
            ax.set_yticks([1.49, 0.49], ['Event', 'No event'])
            ax.tick_params(length=0)
            for spine in ax.spines.values():
                spine.set_visible(False)
            ax.set_title('%s: precision %s, recall %s' % (title, _fmt(c['tp'] / (c['tp'] + c['fp']), True),
                                                         _fmt(c['tp'] / (c['tp'] + c['fn']), True)))
            ax.set_aspect('equal')
        fig.suptitle('Q1  2017 held-out confusion matrices at the 10% alert budget', x=0.01, ha='left',
                     fontweight='bold', fontsize=12)
        fig.tight_layout(rect=(0, 0.06, 1, 0.93))
        save(fig, 'task4-q1-confusion', 'Realised 2017 forecasts (%s). Both rankings alert the same number of names each week; '
             'shade = share of all forecasts.' % format(o['forecast_rows'], ','))

    # Q1c: reliability of the probabilities, realised event rate against mean predicted, by decile.
    curves = [c for c in (calibration(summary, y) for y in YEARS) if c]
    if curves:
        fig, ax = plt.subplots(figsize=(6.4, 5.4))
        top = 100 * max(max(max(d['mean_predicted'], d['realised']) for d in c['deciles']) for c in curves)
        limit = min(100.0, 10 * math.ceil(top / 10 + 0.05))
        ax.plot([0, limit], [0, limit], color=MUTED, linewidth=1, linestyle=(0, (4, 3)), zorder=1,
                label='Predicted = realised')
        for c in curves:
            xs = [100 * d['mean_predicted'] for d in c['deciles']]
            ys = [100 * d['realised'] for d in c['deciles']]
            label = '%d%s' % (c['year'], ' (held-out test)' if c['year'] == 2017 else ' (validation)')
            ax.plot(xs, ys, color=YEAR_COLOR[c['year']], linewidth=2, marker='o', markersize=6,
                    markeredgecolor=SURFACE, markeredgewidth=1.5, label=label, zorder=3)
            above = c['year'] == 2016
            ax.annotate('%d top decile' % c['year'], (xs[-1], ys[-1]), xytext=(-6, 6) if above else (6, -10),
                        textcoords='offset points', ha='right' if above else 'left', fontsize=7, color=INK_2)
        ax.set_xlim(0, limit)
        ax.set_ylim(0, limit)
        ax.set_aspect('equal')
        ax.set_xlabel('Mean predicted probability in decile (%)')
        ax.set_ylabel('Realised downside event rate (%)')
        _tidy(ax)
        ax.grid(axis='x', color=GRID, linewidth=0.6)
        ax.legend(loc='upper left', fontsize=8)
        ax.set_title('Q1  Are the model\'s probabilities calibrated?', fontsize=12)
        fig.tight_layout(rect=(0, 0.06, 1, 1))
        save(fig, 'task4-q1-calibration', 'One point per tenth of each year\'s realised forecasts, ranked by the saved '
             'probability. Points above the line: more events than predicted.')

    # Q1d: weekly precision, model vs baseline vs event rate (4-week pooled, from weekly counts).
    weekly = pick(summary, 'q1_week', None)
    fig, ax = plt.subplots(figsize=(10, 3.6))
    if weekly:
        def pooled(numerator, denominator):
            out = []
            for i in range(len(weekly)):
                window = [w for w in weekly[max(0, i - 3):i + 1] if w['score_year'] == weekly[i]['score_year']]
                d = sum(w[denominator] or 0 for w in window)
                out.append(100 * sum(w[numerator] or 0 for w in window) / d if d else np.nan)
            return out
        dates = [date.fromisoformat(r['dim1']) for r in weekly]
        ax.plot(dates, pooled('alert_events', 'alerts'), color=MODEL_COLOR, linewidth=2, label='S0_risk_only model')
        ax.plot(dates, pooled('base_alert_events', 'base_alerts'), color=BASELINE_COLOR, linewidth=2,
                label='history_frequency baseline')
        ax.plot(dates, pooled('events', 'forecast_rows'), color=MUTED, linewidth=1.5, linestyle=(0, (4, 3)),
                label='Event rate, all names')
        ax.axvline(date(2017, 1, 1), color=AXIS, linewidth=1)
        ax.annotate('2017 = held-out test year', (date(2017, 1, 1), 1.0), xycoords=('data', 'axes fraction'),
                    xytext=(5, -2), textcoords='offset points', fontsize=8, color=INK_2, va='top')
        ax.xaxis.set_major_formatter(mdates.DateFormatter('%b %Y'))
        ax.legend(loc='upper left', bbox_to_anchor=(0, 1.15), ncol=3, fontsize=8)
    _tidy(ax)
    ax.set_ylabel('% with a downside event')
    ax.set_title('Q1  Watchlist precision over time, against the baseline and the base rate', fontsize=12, pad=26)
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    save(fig, 'task4-q1-weekly', 'Pooled over the trailing 4 weekly cutoffs within each year. Event: a close at least 5% '
         'below the entry open within 20 sessions.')

    # Q2: event rate by relative-volume fifth, overall and within each volatility tercile.
    fig, axes = plt.subplots(1, 4, figsize=(12, 3.6), sharey=True)
    panels = [('All names', 'q2_volume', 'all')] + [(g.title() + ' volatility', 'q2_volume_volatility', g)
                                                     for g in ORDER['q1_volatility']]
    x = np.arange(5)
    for ax, (title, question, dim2) in zip(axes, panels):
        for year in YEARS:
            cells = {r['dim1']: r for r in pick(summary, question, year, dim2=dim2)}
            values = [100 * cells[g]['event_rate'] if g in cells else np.nan for g in ORDER['q2_volume']]
            ax.plot(x, values, color=YEAR_COLOR[year], linewidth=2, marker='o', markersize=5,
                    markeredgecolor=SURFACE, markeredgewidth=1.5, label=str(year))
            if not np.isnan(values[-1]):
                ax.annotate('%d: %.0f%%' % (year, values[-1]), (x[-1], values[-1]), xytext=(4, 0),
                            textcoords='offset points', fontsize=7, color=INK_2, va='center')
        ax.set_xticks(x, ['low', '', 'mid', '', 'high'])
        ax.set_title(title)
        ax.set_xlabel('Relative volume fifth')
        ax.set_xlim(-0.3, 5.2)
        _tidy(ax)
    axes[0].set_ylabel('Downside event rate (%)')
    axes[0].set_ylim(bottom=0)
    _legend(fig, ax=axes[0])
    fig.suptitle('Q2  Does unusual volume carry downside risk beyond volatility?', x=0.01, ha='left',
                 fontweight='bold', fontsize=12)
    fig.tight_layout(rect=(0, 0.05, 1, 0.95))
    save(fig, 'task4-q2-volume', 'Relative volume = log(volume / preceding 20-session average). '
         'Fifths and volatility terciles use 2016 cut points for both years.')

    # Q3: event rate by news tone and intensity.
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), sharey=True)
    has_news = False
    for ax, question, title in [(axes[0], 'q3_tone', 'By 7-day GDELT tone'), (axes[1], 'q3_intensity', 'By GDELT event intensity')]:
        has_news |= _year_bars(ax, summary, question, 'event_rate', scale=100)
        _tidy(ax)
        ax.set_title(title)
    axes[0].set_ylabel('Downside event rate (%)')
    if has_news:
        _legend(fig, ax=axes[0])
    else:
        for ax in axes:
            ax.text(0.5, 0.5, 'No GDELT coverage for 2016-2017 in this profile', transform=ax.transAxes,
                    ha='center', color=MUTED)
    fig.suptitle('Q3  Is downside risk different in negative or busy news weeks?', x=0.01, ha='left',
                 fontweight='bold', fontsize=12)
    fig.tight_layout(rect=(0, 0.05, 1, 0.95))
    save(fig, 'task4-q3-news', 'News context is market-wide, so weeks (2016/2017, under each group) are the independent '
         'unit. GDELT coverage ends mid-2017. Terciles use 2016 weekly values.')
    return {'charts': made}


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--summary', required=True)
    p.add_argument('--cuts', required=True)
    p.add_argument('--downside-train', required=True)
    p.add_argument('--out-dir', required=True)
    a = p.parse_args()
    out = Path(a.out_dir)
    out.mkdir(parents=True, exist_ok=True)
    summary = parse(Path(a.summary).read_text(), SUMMARY_COLUMNS)
    cuts = parse(Path(a.cuts).read_text(), CUT_COLUMNS)
    result = {'source': 'sql/05_task4_downside.sql (Hive on Tez) over the run\'s downside frames, scores, '
                        'history_frequency baseline and event_features',
              'model': MODEL_ID, 'baseline': BASELINE_ID, 'watchlist_fraction': PRIMARY_FRACTION,
              'summary_rows': len(summary), 'cut_points_from_2016': cuts,
              'reconciliation_with_downside_train': reconcile(summary, json.loads(Path(a.downside_train).read_text())),
              'findings': findings(summary), 'tables': tables(summary)}
    result['figures'] = charts(summary, out)
    (out / 'task4-analytics.json').write_text(json.dumps(result, indent=2, allow_nan=False))
    print(json.dumps({'reconciled': result['reconciliation_with_downside_train']['all_match'],
                      'figures': result['figures'], 'findings': result['findings']}, indent=2))
    if not result['reconciliation_with_downside_train']['all_match']:
        raise SystemExit('Task 4 overall counts do not reconcile with the recorded downside evaluation')


if __name__ == '__main__':
    main()
