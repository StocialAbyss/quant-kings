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
                   ('recall_at_budget', float), ('lift', float), ('mean_risk_score', float)]
CUT_COLUMNS = [('measure', str), ('observations', int), ('c1', float), ('c2', float), ('c3', float), ('c4', float)]
ORDER = {'q1_quarter': ['Q1', 'Q2', 'Q3', 'Q4'], 'q1_volatility': ['low', 'medium', 'high'],
         'q2_volume': ['V1', 'V2', 'V3', 'V4', 'V5'], 'q3_tone': ['negative', 'middle', 'positive'],
         'q3_intensity': ['quiet', 'normal', 'busy']}
YEARS = (2016, 2017)
PRIMARY_FRACTION = 0.1
MODEL_ID = 'S0_risk_only'

# Chart tokens: the dataviz reference palette (light mode). Slots 1-2 validated as a pair:
# CVD dE 24.7, normal-vision dE 33.6, both >= 3:1 on the surface.
SURFACE, INK, INK_2, MUTED, GRID, AXIS = '#fcfcfb', '#0b0b0b', '#52514e', '#898781', '#e1e0d9', '#c3c2b7'
YEAR_COLOR = {2016: '#2a78d6', 2017: '#eb6834'}
PRECISION_COLOR = '#6250d6'  # slot 7 violet: a single series spanning both years, so not a year colour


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


def reconcile(summary, downside_train):
    """Hive's overall counts must equal the recorded Spark evaluation of the same alerts."""
    recorded = {r['year']: r['metrics'] for r in downside_train['results']
                if r['id'] == MODEL_ID and abs(r['fraction'] - PRIMARY_FRACTION) < 1e-12}
    out = {}
    for year in YEARS:
        hive = next((r for r in summary if r['question'] == 'overall' and r['score_year'] == year), None)
        spark = recorded.get(year)
        if hive is None or spark is None:
            out[str(year)] = {'matches': False, 'reason': 'missing ' + ('Hive' if hive is None else 'recorded') + ' row'}
            continue
        pairs = {'rows': (hive['forecast_rows'], spark['rows']), 'events': (hive['events'], spark['events']),
                 'alerts': (hive['alerts'], spark['alerts']), 'alert_events': (hive['alert_events'], spark['tp']),
                 'weeks': (hive['weeks'], spark['weeks'])}
        out[str(year)] = {'pairs': {k: {'hive': a, 'spark': b} for k, (a, b) in pairs.items()},
                          'matches': all(abs(float(a) - float(b)) < 1e-9 for a, b in pairs.values())}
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
            f['overall_%d' % year] = ('%d: %s of watchlist names had a downside event vs %s of all names '
                                      '(lift %s, recall %s).' % (year, _fmt(o['precision_at_budget'], True),
                                                                 _fmt(o['event_rate'], True), _fmt(o['lift']),
                                                                 _fmt(o['recall_at_budget'], True)))
        quarters = [r for r in pick(summary, 'q1_quarter', year) if r['lift'] is not None]
        if quarters:
            best, worst = max(quarters, key=lambda r: r['lift']), min(quarters, key=lambda r: r['lift'])
            f['q1_quarters_%d' % year] = ('%d: lift was highest in %s (%s) and lowest in %s (%s).'
                                          % (year, best['dim1'], _fmt(best['lift']), worst['dim1'], _fmt(worst['lift'])))
        vol = [r for r in pick(summary, 'q1_volatility', year) if r['dim1'] in ORDER['q1_volatility']]
        if vol:
            f['q1_volatility_%d' % year] = '%d: ' % year + '; '.join(
                '%s volatility: %s of alerts here, precision %s vs base %s' % (
                    r['dim1'], _fmt(r['alerts'] / sum(v['alerts'] for v in vol) if sum(v['alerts'] for v in vol) else None, True),
                    _fmt(r['precision_at_budget'], True), _fmt(r['event_rate'], True)) for r in vol) + '.'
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
        total = sum(r['forecast_rows'] for r in cover.values())
        if total:
            f['q3_coverage_%d' % year] = '%d: %d of %d realised forecasts (%s) have GDELT context.' % (
                year, covered, total, _fmt(covered / total, True))
    return f


def tables(summary):
    keep = ['score_year', 'dim1', 'dim2', 'weeks', 'forecast_rows', 'events', 'alerts', 'alert_events', 'event_rate',
            'precision_at_budget', 'recall_at_budget', 'lift']
    return {q: [{k: r[k] for k in keep} for r in pick(summary, q, dim2=None)]
            for q in ['overall', 'q1_quarter', 'q1_volatility', 'q1_quarter_volatility', 'q2_volume',
                      'q2_volume_volatility', 'q3_tone', 'q3_intensity', 'q3_tone_volatility']}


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


def _bars(ax, summary, question, metric, scale=1.0, dim2='all', label_counts=True):
    import numpy as np
    order = ORDER[question if question in ORDER else 'q1_volatility']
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
        n = [r['weeks'] for r in summary if r['question'] == question and r['dim1'] == g and r['dim2'] == dim2]
        labels.append(g + ('\n' + '/'.join(str(v) for v in n) + ' wks' if label_counts and question.startswith('q3') and n else ''))
    ax.set_xticks(x, labels)
    return drawn


def _legend(fig, ax):
    """One legend for the figure, top right beside the title, clear of every plotted mark."""
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc='upper right', bbox_to_anchor=(0.99, 0.995), ncol=len(labels), fontsize=8)


def charts(summary, out_dir):
    try:
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
        import matplotlib.dates as mdates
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

    # Q1a: lift by quarter and by volatility tercile.
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), gridspec_kw={'width_ratios': [4, 3]})
    _bars(axes[0], summary, 'q1_quarter', 'lift')
    _bars(axes[1], summary, 'q1_volatility', 'lift')
    for ax, title in zip(axes, ['By quarter', 'By volatility tercile (2016 cut points)']):
        _tidy(ax, reference=1.0)
        ax.set_title(title)
    axes[0].set_ylabel('Lift (watchlist precision / group event rate)')
    _legend(fig, axes[0])
    fig.suptitle('Q1  Where is the top-10% watchlist most reliable?', x=0.01, ha='left', fontweight='bold', fontsize=12)
    fig.tight_layout(rect=(0, 0.04, 1, 0.97))
    save(fig, 'task4-q1-reliability', 'Dashed line: lift 1.0, no better than random picks within the group. '
         '2017 is the single held-out test; Q4 2017 forecasts whose 20 sessions end after 31 Dec are excluded.')

    # Q1b: weekly precision vs event rate, 2016-2017.
    fig, ax = plt.subplots(figsize=(10, 3.4))
    weekly = pick(summary, 'q1_week', None)
    if weekly:
        dates = [date.fromisoformat(r['dim1']) for r in weekly]
        ax.plot(dates, [np.nan if r['precision_at_budget'] is None else 100 * r['precision_at_budget'] for r in weekly],
                color=PRECISION_COLOR,
                linewidth=2, label='Watchlist precision')
        ax.plot(dates, [100 * r['event_rate'] for r in weekly], color=MUTED, linewidth=1.5,
                linestyle=(0, (4, 3)), label='Event rate, all names')
        ax.axvline(date(2017, 1, 1), color=AXIS, linewidth=1)
        ax.annotate('2017 = held-out test year', (date(2017, 1, 1), 1.0), xycoords=('data', 'axes fraction'),
                    xytext=(5, -2), textcoords='offset points', fontsize=8, color=INK_2, va='top')
        ax.xaxis.set_major_formatter(mdates.DateFormatter('%b %Y'))
        ax.legend(loc='upper left', bbox_to_anchor=(0, 1.13), ncol=2, fontsize=8)
    _tidy(ax)
    ax.set_ylabel('% of names with a downside event')
    ax.set_title('Q1  Weekly reliability: watchlist precision against the base rate', fontsize=12, pad=24)
    fig.tight_layout(rect=(0, 0.05, 1, 1))
    save(fig, 'task4-q1-weekly', 'Event: a close at least 5% below the entry open within 20 sessions. '
         'Each point is one weekly cutoff; watchlist = top 10% by S0_risk_only score.')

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
                ax.annotate('%.0f%%' % values[-1], (x[-1], values[-1]), xytext=(4, 0), textcoords='offset points',
                            fontsize=7, color=INK_2, va='center')
        ax.set_xticks(x, ['low', '', 'mid', '', 'high'])
        ax.set_title(title)
        ax.set_xlabel('Relative volume fifth')
        _tidy(ax)
    axes[0].set_ylabel('Downside event rate (%)')
    _legend(fig, axes[0])
    fig.suptitle('Q2  Does unusual volume carry downside risk beyond volatility?', x=0.01, ha='left',
                 fontweight='bold', fontsize=12)
    fig.tight_layout(rect=(0, 0.05, 1, 0.95))
    save(fig, 'task4-q2-volume', 'Relative volume = log(volume / preceding 20-session average). '
         'Fifths and volatility terciles use 2016 cut points for both years.')

    # Q3: event rate and watchlist precision by news tone and intensity.
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8), sharey=True)
    has_news = False
    for ax, question, title in [(axes[0], 'q3_tone', 'By 7-day GDELT tone'), (axes[1], 'q3_intensity', 'By GDELT event intensity')]:
        has_news |= _bars(ax, summary, question, 'event_rate', scale=100)
        _tidy(ax)
        ax.set_title(title)
    axes[0].set_ylabel('Downside event rate (%)')
    if has_news:
        _legend(fig, axes[0])
    else:
        for ax in axes:
            ax.text(0.5, 0.5, 'No GDELT coverage for 2016-2017 in this profile', transform=ax.transAxes,
                    ha='center', color=MUTED)
    fig.suptitle('Q3  Is downside risk different in negative or busy news weeks?', x=0.01, ha='left',
                 fontweight='bold', fontsize=12)
    fig.tight_layout(rect=(0, 0.05, 1, 0.95))
    save(fig, 'task4-q3-news', 'News context is market-wide, so weeks (shown under each group, 2016/2017) are the '
         'independent unit. GDELT coverage ends mid-2017. Terciles use 2016 weekly values.')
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
    result = {'source': 'sql/05_task4_downside.sql (Hive on Tez) over the run\'s downside frames, scores and event_features',
              'model': MODEL_ID, 'watchlist_fraction': PRIMARY_FRACTION, 'summary_rows': len(summary),
              'cut_points_from_2016': cuts,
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
