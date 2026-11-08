"""Plot only small Spark-produced development and source-price aggregates."""
import argparse
import json
from pathlib import Path


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--development',required=True);p.add_argument('--prices',required=True);p.add_argument('--output',required=True)
    args=p.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'font.size':9,'svg.fonttype':'none'})
    d=json.loads(Path(args.development).read_text());prices=json.loads(Path(args.prices).read_text())
    ids=['C1_logistic_cont','C2_boost_cont','N1_logistic_direct','N2_boost_direct','N3_logistic_enhanced','N4_boost_enhanced','reversal20','reversal5','momentum55']
    full={r['id']:r['metrics'] for r in d['results'] if r['year']==2016 and r['policy']=='full'}
    fig,(a,b)=plt.subplots(2,1,figsize=(11,10))
    a.barh(ids,[full[n]['mean_ic'] for n in ids],color=['#888888' if n.startswith('C') else '#3366AA' if n.startswith('N') else '#C87800' for n in ids])
    a.invert_yaxis();a.axvline(0,color='#444444',linewidth=.8);a.grid(axis='x',alpha=.2);a.set_axisbelow(True)
    a.set_title('2016 validation: full-universe ranking quality (52 weeks)');a.set_xlabel('Mean weekly Spearman; higher is better')
    colors=['#4477AA','#66CCEE','#228833','#CCBB44','#EE6677','#AA3377']
    for identity,color in zip(['N1_logistic_direct','N2_boost_direct','N3_logistic_enhanced','N4_boost_enhanced','reversal20','momentum55'],colors):
        rows=sorted([r for r in prices['summaries'] if r['id']==identity],key=lambda r:r['one_way_assumed_cost_bps'])
        b.plot([r['one_way_assumed_cost_bps'] for r in rows],[r['mean_first_order_cost_adjusted_excess']*10000 for r in rows],marker='o',label=identity,color=color)
    b.axhline(0,color='#444444',linewidth=.8);b.grid(alpha=.2);b.set_axisbelow(True)
    b.set_title('Top-decile source-price diagnostic: 49 common fully priced weeks')
    b.set_xlabel('Assumed one-way cost per unit of traded stock notional (basis points)')
    b.set_ylabel('Mean first-order fee-adjusted excess\nover the comparison basket (bp/week)')
    b.legend(ncol=2,fontsize=8,loc='lower left')
    for ax in [a,b]:ax.spines[['top','right']].set_visible(False)
    fig.suptitle('Direct targets and richer historical features: fixed development comparison',fontsize=13)
    fig.text(.01,.01,'No 2017 evaluation. Fee scenarios are assumptions. Source prices, dividends and investability are not fully verified.\nConditional diagnostics on priced weeks are not verified investment profits.',fontsize=9)
    fig.tight_layout(rect=(0,.06,1,.96))
    path=Path(args.output);path.parent.mkdir(parents=True,exist_ok=True);fig.savefig(path,bbox_inches='tight');plt.close(fig)


if __name__=='__main__':main()
