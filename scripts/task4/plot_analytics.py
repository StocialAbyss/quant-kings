"""Render only the small, distributed Task 4 result tables."""
import argparse
from datetime import datetime
import json
from pathlib import Path


def main():
    p=argparse.ArgumentParser()
    p.add_argument('analysis_json')
    p.add_argument('output_directory')
    p.add_argument('--selection-json',required=True)
    p.add_argument('--preview-directory')
    args=p.parse_args()
    import matplotlib
    matplotlib.use('Agg')
    matplotlib.rcParams['svg.fonttype']='none'
    import matplotlib.pyplot as plt
    import matplotlib.dates as mdates
    import numpy as np
    record=json.loads(Path(args.analysis_json).read_text())
    tables=record['tables']
    directory=Path(args.output_directory);directory.mkdir(parents=True,exist_ok=True)
    preview=Path(args.preview_directory) if args.preview_directory else None
    if preview:preview.mkdir(parents=True,exist_ok=True)
    colors=['#39758a','#b8654e','#8997a1']
    categories=['low','medium','high']
    def tidy(ax):
        ax.spines[['top','right']].set_visible(False)
        ax.grid(axis='y',color='#e2e7ea',linewidth=.6)
        ax.set_axisbelow(True)
        ax.axhline(0,color='#58626b',linewidth=.7)
    def save(fig,name):
        fig.savefig(directory/(name+'.svg'),format='svg',metadata={'Date':None},bbox_inches='tight')
        if preview:fig.savefig(preview/(name+'.png'),dpi=130,bbox_inches='tight')
        plt.close(fig)

    fig,axes=plt.subplots(1,2,figsize=(12,4.9))
    x=np.arange(3);width=.34
    direction=tables['q1_volume_direction']
    for offset,(group,label) in enumerate([('recent_negative','Recent relative losers'),('recent_nonnegative','Recent relative winners / flat')]):
        lookup={r['volume_group']:r for r in direction if r['recent_direction']==group}
        values=[lookup[g]['mean_weekly_group_target']*100 if g in lookup else np.nan for g in categories]
        axes[0].bar(x+(offset-.5)*width,values,width,color=colors[offset],label=label)
    for offset,(model,label) in enumerate([('momentum','Momentum baseline'),('reversal','Reversal baseline')]):
        lookup={r['volume_group']:r for r in tables['q1_volume_rank'] if r['model_id']==model}
        values=[lookup[g]['mean_weekly_spearman'] if g in lookup else np.nan for g in categories]
        axes[1].bar(x+(offset-.5)*width,values,width,color=colors[offset],label=label)
    counts={r['volume_group']:r['rows'] for r in tables['q1_volume_distribution']}
    for ax in axes:
        ax.set_xticks(x,[g.title()+'\nn='+format(counts.get(g,0),',') for g in categories])
        ax.set_xlabel('Relative-volume group (training tertiles)')
        ax.legend(fontsize=8,frameon=False)
        tidy(ax)
    axes[0].set_title('Following-week group outcome',loc='left')
    axes[0].set_ylabel('Mean target (log-price units x 100)')
    axes[1].set_title('Ranking usefulness within volume groups',loc='left')
    axes[1].set_ylabel('Mean weekly Spearman')
    fig.suptitle('Study A: momentum, reversal and relative volume',x=.02,ha='left',fontsize=15,fontweight='bold')
    fig.text(.02,.015,'Descriptive 2017 audit; n is total stock/week rows per volume group. Outcomes and correlations average weeks equally.',fontsize=8,color='#4f5963')
    fig.tight_layout(rect=[0,.05,1,.92],w_pad=3)
    save(fig,'task4-volume-signals')

    fig,axes=plt.subplots(1,2,figsize=(12,4.7))
    for ax,key,group_field,title in [(axes[0],'q2_tone','tone_group','Lagged tone'),(axes[1],'q2_intensity','intensity_group','Event intensity')]:
        for offset,family in enumerate(['linear','forest']):
            lookup={r[group_field]:r for r in tables[key] if r['family']==family}
            values=[lookup[g]['mean_paired_difference'] if g in lookup else np.nan for g in categories]
            bars=ax.bar(x+(offset-.5)*width,values,width,color=colors[offset],label=family.title())
            for bar,g in zip(bars,categories):
                if g in lookup:
                    value=lookup[g]['mean_paired_difference']
                    ax.annotate(str(lookup[g]['weeks'])+'w',(bar.get_x()+bar.get_width()/2,value),
                                xytext=(0,3 if value>=0 else -10),textcoords='offset points',ha='center',fontsize=8)
        ax.set_title(title,loc='left')
        ax.set_xticks(x,[g.title() for g in categories]);ax.set_xlabel('Training-week tertile')
        ax.set_ylabel('Context minus price-only weekly Spearman')
        ax.legend(frameon=False,fontsize=9);tidy(ax);ax.margins(y=.18)
    fig.suptitle('Study B: did context help in particular news conditions?',x=.02,ha='left',fontsize=15,fontweight='bold')
    fig.text(.02,.015,'Below zero means worse ranking with context. Labels show weeks, not independent stock observations. Descriptive subgroups.',fontsize=8,color='#4f5963')
    fig.tight_layout(rect=[0,.05,1,.92],w_pad=3)
    save(fig,'task4-news-conditions')

    winners=json.loads(Path(args.selection_json).read_text())['selected']
    fig,axes=plt.subplots(1,2,figsize=(12,4.9))
    for ax,key,field,groups,title in [(axes[0],'q3_quarter_error','quarter',['2017-Q1','2017-Q2','2017-Q3','2017-Q4'],'By prediction quarter'),
         (axes[1],'q3_range_error','range_group',categories,'By lagged price range')]:
        positions=np.arange(len(groups));barwidth=.24
        for offset,arm in enumerate(['a_price','b_price','b_context']):
            rows=[r for r in tables[key] if r['arm']==arm]
            lookup={(r['model_id'],r[field]):r for r in rows}
            changes=[]
            for group in groups:
                model,zero=lookup.get((winners[arm],group)),lookup.get(('zero',group))
                changes.append((model['mae']/zero['mae']-1)*100 if model and zero else np.nan)
            label={'a_price':'Study A price','b_price':'Study B price','b_context':'Study B + context'}[arm]
            ax.bar(positions+(offset-1)*barwidth,changes,barwidth,color=colors[offset],label=label)
        ax.set_xticks(positions,[g.replace('2017-','') if field=='quarter' else g.title() for g in groups])
        ax.set_title(title,loc='left');ax.set_ylabel('MAE change versus zero baseline (%)')
        ax.legend(frameon=False,fontsize=8);tidy(ax)
    fig.suptitle('Where did the preselected forests improve absolute error?',x=.02,ha='left',fontsize=15,fontweight='bold')
    fig.text(.02,.015,'Above zero means larger error. Study A covers 51 test weeks; Study B covers 26 (Q1-Q2). No subgroup-based reselection.',fontsize=8,color='#4f5963')
    fig.tight_layout(rect=[0,.05,1,.92],w_pad=3)
    save(fig,'task4-error-groups')

    fig,axes=plt.subplots(1,2,figsize=(12,4.7))
    for index,family in enumerate(['linear','forest']):
        rows=sorted([r for r in tables['q2_paired_weekly'] if r['family']==family],key=lambda r:r['anchor_date'])
        dates=[datetime.fromisoformat(r['anchor_date']) for r in rows]
        axes[0].plot(dates,[r['context_ic']-r['price_ic'] for r in rows],color=colors[index],label=family.title(),linewidth=1.3)
    rows=sorted(tables['q2_linear_components'],key=lambda r:r['anchor_date'])
    dates=[datetime.fromisoformat(r['anchor_date']) for r in rows]
    axes[1].plot(dates,[r['interaction_to_price_sd_ratio'] for r in rows],color=colors[0],marker='o',markersize=3,linewidth=1.2)
    axes[1].axhline(1,color=colors[1],linewidth=.9,linestyle='--',label='Equal component SD')
    axes[0].set_title('Paired ranking difference by week',loc='left');axes[0].set_ylabel('Context minus price-only Spearman')
    axes[1].set_title('Linear interactions actually change stock scores',loc='left');axes[1].set_ylabel('Interaction SD / price-main-effect SD')
    for ax in axes:
        tidy(ax);ax.xaxis.set_major_formatter(mdates.DateFormatter('%b'))
        ax.xaxis.set_major_locator(mdates.MonthLocator(bymonthday=15));ax.legend(frameon=False,fontsize=8)
        ax.set_xlim(dates[0],dates[-1])
        ax.set_xlabel('2017 prediction week')
    fig.suptitle('Event context: consistency and the interaction mechanism',x=.02,ha='left',fontsize=15,fontweight='bold')
    fig.text(.02,.015,'SD ratios are component amplitudes, not explained-variance shares or causal effects. Shared additive context has zero within-week SD.',fontsize=8,color='#4f5963')
    fig.tight_layout(rect=[0,.05,1,.92],w_pad=3)
    save(fig,'task4-weekly-interactions')


if __name__=='__main__':
    main()

