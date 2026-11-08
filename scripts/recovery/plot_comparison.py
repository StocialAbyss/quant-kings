"""Plot small Spark-produced aggregate metrics; never load per-stock data locally."""
import argparse
import json
from pathlib import Path


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--metrics',required=True)
    p.add_argument('--output',required=True)
    args=p.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    plt.rcParams.update({'svg.fonttype':'none','font.size':9})
    report=json.loads(Path(args.metrics).read_text())
    dev=report['develop'];test=report['retest']
    validation={r['id']:r['metrics'] for r in dev['experiments']+dev['baselines'] if r['validation_year']==2016}
    retest={r['id']:r['metrics'] for r in test['experiments']+test['baselines']}
    order=sorted(validation,key=lambda x:-(validation[x]['mean_ic'] if validation[x]['mean_ic'] is not None else float('-inf')))
    fig,axes=plt.subplots(1,2,figsize=(12,7.5),sharey=True)
    for ax,key,title in [(axes[0],'mean_ic','Stock ranking: mean weekly Spearman'),(axes[1],'balanced_accuracy','Continuation/reversal: balanced accuracy')]:
        for data,offset,color,label in [(validation,-.18,'#3366AA','2016 validation'),(retest,.18,'#C87800','2017 exploratory re-test')]:
            ys=[i+offset for i,name in enumerate(order) if data[name].get(key) is not None]
            xs=[data[name][key] for name in order if data[name].get(key) is not None]
            ax.barh(ys,xs,height=.32,color=color,label=label)
        ax.set_title(title,pad=12)
        ax.axvline(0 if key=='mean_ic' else .5,color='#555555',linewidth=.8,linestyle='--')
        ax.grid(axis='x',alpha=.2);ax.set_axisbelow(True)
        ax.spines[['top','right']].set_visible(False)
    axes[0].set_yticks(range(len(order)),order);axes[0].invert_yaxis()
    axes[0].set_xlabel('Correlation; higher is better')
    axes[1].set_xlim(0,1);axes[1].set_xlabel('0.50 = always choosing one class')
    axes[1].legend(loc='lower right',frameon=False)
    fig.suptitle('Fixed model comparison on the existing corpus',fontsize=14,y=.98)
    fig.text(.01,.015,'Order follows 2016 ranking scores. Blank classification bars = N/A for rank regressors.\n2017 was previously examined; these results do not establish portfolio profitability.',fontsize=9)
    fig.tight_layout(rect=(0,.07,1,.95))
    destination=Path(args.output);destination.parent.mkdir(parents=True,exist_ok=True)
    fig.savefig(destination,bbox_inches='tight');plt.close(fig)


if __name__=='__main__':
    main()
