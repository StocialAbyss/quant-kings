"""Intervals from small aggregate weekly metrics; the bootstrap matches the EMR implementation."""
import argparse
import json
import math
import random
from pathlib import Path

def block_interval(values, block=4, replicates=2000, seed=1234):
    rng=random.Random(seed);n=len(values);means=[]
    if n<2:return {'weeks':n,'mean':None,'lower':None,'upper':None}
    for _ in range(replicates):
        sample=[]
        while len(sample)<n:
            start=rng.randrange(n)
            sample.extend(values[(start+j)%n] for j in range(min(block,n)))
        means.append(sum(sample[:n])/n)
    means.sort()
    def quantile(q):
        p=(len(means)-1)*q;lo=math.floor(p);hi=math.ceil(p)
        return means[lo]+(means[hi]-means[lo])*(p-lo)
    return {'weeks':n,'mean':sum(values)/n,'lower':quantile(.025),'upper':quantile(.975),
            'block_weeks':block,'replicates':replicates,'seed':seed,'scope':'Conditional comparison interval; not independent confirmation after model search or prior test exposure'}

def main():
    p=argparse.ArgumentParser()
    p.add_argument('--metrics',required=True)
    p.add_argument('--output',required=True)
    args=p.parse_args()
    report=json.loads(Path(args.metrics).read_text())
    selected=report['develop']['selected_by_2016']
    result={}
    for phase,rows in report['comparison_weeks'].items():
        model={r['anchor_date']:r for r in rows if r['id']==selected['ranking_model']}
        baseline={r['anchor_date']:r for r in rows if r['id']==selected['strongest_ranking_baseline']}
        if set(model)!=set(baseline):raise ValueError('Different comparison weeks')
        for metric in ['ic','balanced_accuracy']:
            values=[model[d][metric]-baseline[d][metric] for d in sorted(model) if model[d].get(metric) is not None and baseline[d].get(metric) is not None]
            result[phase+'_'+metric]=block_interval(values)
    expected=report['develop']['validation_paired_ic_difference']
    for key in ['mean','lower','upper']:
        if abs(result['validation_2016_ic'][key]-expected[key])>1e-12:raise ValueError('Does not reproduce EMR interval')
    result['development_interval_reproduced']=True
    result['comparison']={'model':selected['ranking_model'],'baseline':selected['strongest_ranking_baseline']}
    result['scope']='Conditional aggregate diagnostics. 2017 is a reused period. Selection/search uncertainty is not included.'
    Path(args.output).write_text(json.dumps(result,indent=2))
    print(json.dumps(result,indent=2))

if __name__=='__main__':
    main()
