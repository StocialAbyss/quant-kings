"""Plot only small reliability-bin and portfolio-summary aggregates."""
import json
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt


def main():
    root=Path(__file__).resolve().parents[2]
    r=json.loads((root/'evidence'/'downside-actions'/'development.json').read_text(encoding='utf-8'))
    folder=root/'docs'/'figures';folder.mkdir(exist_ok=True)
    plt.rcParams.update({'svg.fonttype':'none','font.family':'DejaVu Sans','font.size':10,'axes.spines.top':False,'axes.spines.right':False})
    selected=r['early_selection']['selected']
    names={'A0_original8':'Original ML','A1_basket_stress':'Basket-context ML','M1_monthly_expanding':'Monthly ML',
        'B1_log_sigma_only':'Risk-only probability model','historical_sigma':'Historical-risk rule','NO_FILTER':'Unfiltered basket','CASH_MATCHED':'Cash-matched basket'}
    fig,ax=plt.subplots(figsize=(7.4,5.4))
    ax.plot([0,1],[0,1],linestyle='--',color='#8a8a8a',label='Perfect reliability')
    for identity in dict.fromkeys(['A0_original8',selected,'B1_log_sigma_only']):
        bins=r['calibration']['2016/'+identity]
        ax.plot([b['mean_probability'] for b in bins],[b['event_rate'] for b in bins],marker='o',label=names[identity])
    ax.set(xlim=(0,1),ylim=(0,1),xlabel='Mean predicted loss-event probability',ylabel='Observed loss-event frequency',title='2016 probability reliability')
    ax.grid(alpha=.18);ax.legend(loc='upper left',fontsize=9)
    fig.text(.12,.015,'Fixed bins; sparse bins and overlapping outcomes limit precision. Exposed development period.',fontsize=8,color='#555555')
    fig.tight_layout(rect=(0,.04,1,1));fig.savefig(folder/'downside-actions-reliability.svg');plt.close(fig)
    rows=[x for x in r.get('business_results',[]) if x['year']==2016 and x['cost_bps']==10]
    if rows:
        fig,ax=plt.subplots(figsize=(8,5.5))
        colors=plt.get_cmap('tab10')
        for i,x in enumerate(rows):
            px=-100*x['weekly_observed_max_drawdown'];py=100*x['net_price_return']
            ax.scatter([px],[py],s=65,color=colors(i),zorder=3)
            ax.annotate(names.get(x['strategy'],x['strategy']),(px,py),xytext=(7,7 if i%2==0 else -16),textcoords='offset points',fontsize=9)
        ax.set(xlabel='Weekly observed maximum drawdown magnitude (%)',ylabel='Net price-based return (%)',title='2016 fixed-policy outcomes: 10 bps per one-way trade')
        ax.margins(x=.28,y=.25);ax.grid(alpha=.18)
        fig.text(.10,.02,'First-to-last study cutoff opens; no dividends or intraperiod drawdown. Not executable-profit evidence.',fontsize=8,color='#555555')
        fig.tight_layout(rect=(0,.04,1,1));fig.savefig(folder/'downside-actions-business.svg');plt.close(fig)
    print(json.dumps({'reliability_figure':True,'business_figure':bool(rows)}))


if __name__=='__main__':main()
