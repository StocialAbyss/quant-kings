"""Plot only small aggregate metric records; never collect financial tables."""
import argparse
import json
from pathlib import Path


def main():
    p = argparse.ArgumentParser()
    p.add_argument('evaluation_json')
    p.add_argument('output_svg')
    p.add_argument('--preview-png')
    args = p.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    matplotlib.rcParams['svg.fonttype'] = 'none'
    import matplotlib.pyplot as plt
    records = json.loads(Path(args.evaluation_json).read_text())['metrics']
    lookup = {(r['arm'], r['model_id']): r.get('mean_weekly_spearman') for r in records}
    groups = [
        ('Study A: 51 test weeks', [('a_price', 'momentum', 'Momentum baseline', '#9aa4ad'),
           ('a_price', 'reversal', 'Reversal baseline', '#9aa4ad'),
           ('a_price', 'a_price__ridge_001', 'Linear price', '#40738b'),
           ('a_price', 'a_price__forest_d5', 'Forest price *', '#40738b')]),
        ('Study B: 26 matched test weeks', [('b_price', 'momentum', 'Momentum baseline', '#9aa4ad'),
           ('b_price', 'reversal', 'Reversal baseline', '#9aa4ad'),
           ('b_price', 'b_price__ridge_010', 'Linear price', '#40738b'),
           ('b_context', 'b_context__ridge_010', 'Linear + context', '#ba6551'),
           ('b_price', 'b_price__forest_d3', 'Forest price *', '#40738b'),
           ('b_context', 'b_context__forest_d5', 'Forest + context *', '#ba6551')])]
    fig, axes = plt.subplots(1, 2, figsize=(11.6, 5.0), gridspec_kw={'width_ratios': [1, 1.25]})
    for ax, (title, rows) in zip(axes, groups):
        values = [lookup[a, m] for a, m, _, _ in rows]
        ax.barh(range(len(rows)), values, color=[r[3] for r in rows], height=.62)
        ax.set_yticks(range(len(rows)), [r[2] for r in rows], fontsize=10)
        ax.invert_yaxis()
        ax.set_xlim(-.032, .069)
        ax.axvline(0, color='#48515a', linewidth=.8)
        ax.grid(axis='x', color='#e3e7ea', linewidth=.6)
        ax.set_axisbelow(True)
        ax.set_title(title, loc='left', fontsize=12, pad=16)
        ax.set_xlabel('Mean weekly Spearman', labelpad=10)
        for i, value in enumerate(values):
            ax.text(value + (.0012 if value >= 0 else -.0012), i, f'{value:.4f}',
                    va='center', ha='left' if value >= 0 else 'right', fontsize=9)
        for side in ['top', 'right', 'left']:
            ax.spines[side].set_visible(False)
        ax.tick_params(axis='y', length=0)
    fig.suptitle('Held-out 2017 ranking quality', x=.02, ha='left', fontsize=17, fontweight='bold')
    fig.text(.02, .02, '* Overall model selected on validation before test evaluation. Context includes explicit interactions.', fontsize=9, color='#4f5963')
    fig.tight_layout(rect=[0, .05, 1, .91], w_pad=3)
    destination = Path(args.output_svg)
    destination.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(destination, format='svg', metadata={'Date': None}, bbox_inches='tight')
    if args.preview_png:
        fig.savefig(args.preview_png, dpi=150, bbox_inches='tight')
    plt.close(fig)


if __name__ == '__main__':
    main()
