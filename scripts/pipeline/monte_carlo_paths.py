"""Illustration (no project data): why volatility alone ranks downside risk.

Simulates random-walk price paths from an entry price of 100 for 20 sessions, using the project's
downside target: an event is any of the next 20 closes at least 5% below the entry price. Daily log
returns are normal with zero drift; only the daily volatility differs between the two panels. The
share of paths with an event is a property of the simulation, not a result about the S&P 500 data.

    python3 monte_carlo_paths.py --out evidence/significance
"""
import argparse
import json
from pathlib import Path

import numpy as np

SEED, PATHS, SESSIONS, DROP = 20261115, 1000, 20, 0.05
VOLS = (('Calm stock', 0.010), ('Volatile stock', 0.025))   # daily volatility of log returns
SURFACE, INK, INK_2, MUTED, GRID, AXIS = '#fcfcfb', '#0b0b0b', '#52514e', '#898781', '#e1e0d9', '#c3c2b7'
EVENT_COLOR, CALM_PATH = '#2a78d6', '#cfcec6'


def simulate(vol, rng):
    steps = rng.normal(-0.5 * vol ** 2, vol, size=(PATHS, SESSIONS))
    closes = 100 * np.exp(np.cumsum(steps, axis=1))
    paths = np.hstack([np.full((PATHS, 1), 100.0), closes])
    event = (closes <= 100 * (1 - DROP)).any(axis=1)
    return paths, event


def main():
    a = argparse.ArgumentParser()
    a.add_argument('--out', required=True)
    out = Path(a.parse_args().out)
    out.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(SEED)
    sims = [(name, vol) + simulate(vol, rng) for name, vol in VOLS]

    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    plt.rcParams.update({'figure.facecolor': SURFACE, 'axes.facecolor': SURFACE, 'savefig.facecolor': SURFACE,
                         'axes.edgecolor': AXIS, 'axes.labelcolor': INK_2, 'xtick.color': INK_2, 'ytick.color': INK_2,
                         'text.color': INK, 'font.size': 9, 'axes.titlesize': 10, 'axes.titleweight': 'bold',
                         'axes.titlelocation': 'left', 'legend.frameon': False, 'font.family': 'DejaVu Sans'})
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.6), sharey=True)
    x = np.arange(SESSIONS + 1)
    lo = min(p.min() for _, _, p, _ in sims)
    hi = max(p.max() for _, _, p, _ in sims)
    for ax, (name, vol, paths, event) in zip(axes, sims):
        for p in paths[~event]:
            ax.plot(x, p, color=CALM_PATH, linewidth=0.5, alpha=0.6)
        for p in paths[event]:
            ax.plot(x, p, color=EVENT_COLOR, linewidth=0.5, alpha=0.25)
        ax.axhline(100 * (1 - DROP), color=INK, linewidth=1.2, linestyle=(0, (4, 3)))
        ax.annotate('5% below entry', (0.3, 100 * (1 - DROP)), xytext=(0, -3), textcoords='offset points',
                    ha='left', va='top', fontsize=8, color=INK, zorder=5,
                    bbox=dict(boxstyle='square,pad=0.2', facecolor=SURFACE, edgecolor='none'))
        ax.set_title('%s: %.1f%% daily volatility, %d%% of paths drop 5%%' % (name, 100 * vol, round(100 * event.mean())))
        ax.set_xlabel('Sessions after entry')
        ax.set_xlim(0, SESSIONS)
        ax.set_xticks([0, 5, 10, 15, 20])
        ax.set_ylim(lo - 2, hi + 2)
        ax.spines[['top', 'right', 'left']].set_visible(False)
        ax.grid(axis='y', color=GRID, linewidth=0.6)
        ax.tick_params(length=0)
    axes[0].set_ylabel('Close (entry price = 100)')
    handles = [Line2D([], [], color=EVENT_COLOR, linewidth=2, label='Path with a close at least 5% below entry (event)'),
               Line2D([], [], color=CALM_PATH, linewidth=2, label='Path without an event')]
    fig.legend(handles=handles, loc='upper left', bbox_to_anchor=(0.005, 0.935), ncol=2, fontsize=8)
    fig.suptitle('Same zero-drift random walk, different volatility: the volatile stock drops far more often',
                 x=0.01, ha='left', fontweight='bold', fontsize=12)
    fig.tight_layout(rect=(0, 0, 1, 0.89))
    fig.savefig(out / 'monte-carlo-paths.png', dpi=200)
    summary = {'scope': 'Illustration only; simulated paths, no project data', 'seed': SEED, 'paths': PATHS,
               'sessions': SESSIONS, 'drop': DROP,
               'panels': [{'name': n, 'daily_volatility': v, 'event_share': float(e.mean())} for n, v, _, e in sims]}
    (out / 'monte-carlo-paths.json').write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary['panels']))


if __name__ == '__main__':
    main()
