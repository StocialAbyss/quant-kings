"""Ranking, classification and price-only shortlist diagnostics."""
import math
import random
from functools import reduce
from pyspark.sql import Window, functions as F

def weekly(frame, fraction=.1, action_dates=()):
    p=frame
    week=Window.partitionBy('anchor_date')
    for column,rank in [('score','_rank_score'),('target','_rank_target'),('class_score','_rank_class')]:
        p=p.withColumn(rank,F.rank().over(week.orderBy(column))+(F.count('*').over(Window.partitionBy('anchor_date',column))-1)/2.)
    p=p.withColumn('_pick',F.row_number().over(week.orderBy(F.desc('score'),F.asc('Name')))<=F.ceil(F.count('*').over(week)*fraction))
    classified=F.col('decision').isNotNull();positive=F.col('label')==1;pred=F.col('decision')==1
    action=reduce(lambda a,b:a|b,[(F.col('anchor_date')<F.lit(d).cast('date'))&(F.col('end_date')>=F.lit(d).cast('date')) for d in action_dates],F.lit(False))
    p=p.withColumn('_action',action)
    result=p.groupBy('anchor_date').agg(F.count('*').alias('rows'),F.corr('_rank_score','_rank_target').alias('ic'),
        F.sum(F.when(classified&positive&pred,1).otherwise(0)).alias('tp'),
        F.sum(F.when(classified&(~positive)&(~pred),1).otherwise(0)).alias('tn'),
        F.sum(F.when(classified&(~positive)&pred,1).otherwise(0)).alias('fp'),
        F.sum(F.when(classified&positive&(~pred),1).otherwise(0)).alias('fn'),
        F.sum(F.when(F.col('class_score').isNotNull()&positive,1).otherwise(0)).alias('n_pos'),
        F.sum(F.when(F.col('class_score').isNotNull()&(~positive),1).otherwise(0)).alias('n_neg'),
        F.sum(F.when(F.col('class_score').isNotNull()&positive,F.col('_rank_class')).otherwise(0.)).alias('positive_rank_sum'),
        F.avg((F.col('prob_cont')-F.col('label'))**2).alias('brier'),
        F.avg(F.when(F.col('_pick'),(F.col('target')>0).cast('double'))).alias('top_precision'),
        F.avg(F.when(F.col('_pick'),F.col('target'))).alias('top_target'),
        (F.avg(F.when(F.col('_pick'),F.exp('source_log_ratio')-1))-F.avg(F.exp('source_log_ratio')-1)).alias('gross_price_excess'),
        F.max(F.col('_action').cast('int')).alias('source_action_week'))
    return (result.withColumn('ic',F.when(~F.isnan('ic'),F.col('ic')))
        .withColumn('accuracy',F.when(F.col('tp')+F.col('tn')+F.col('fp')+F.col('fn')>0,(F.col('tp')+F.col('tn'))/(F.col('tp')+F.col('tn')+F.col('fp')+F.col('fn'))))
        .withColumn('balanced_accuracy',F.when((F.col('tp')+F.col('fn')>0)&(F.col('tn')+F.col('fp')>0),.5*(F.col('tp')/(F.col('tp')+F.col('fn'))+F.col('tn')/(F.col('tn')+F.col('fp')))))
        .withColumn('auc',F.when((F.col('n_pos')>0)&(F.col('n_neg')>0),(F.col('positive_rank_sum')-F.col('n_pos')*(F.col('n_pos')+1)/2)/(F.col('n_pos')*F.col('n_neg')))))

def summary(rows):
    r=[x.asDict() if hasattr(x,'asDict') else dict(x) for x in rows]
    def average(key,values=r):
        x=[v[key] for v in values if v.get(key) is not None and math.isfinite(v[key])]
        return sum(x)/len(x) if x else None
    tp,tn,fp,fn=[sum(x[k] for x in r) for k in ['tp','tn','fp','fn']]
    fpos=2*tp/(2*tp+fp+fn) if 2*tp+fp+fn else None
    fneg=2*tn/(2*tn+fp+fn) if 2*tn+fp+fn else None
    return {'rows':sum(x['rows'] for x in r),'weeks':len(r),'valid_ic_weeks':sum(x.get('ic') is not None and math.isfinite(x['ic']) for x in r),'mean_ic':average('ic'),
        'accuracy':(tp+tn)/(tp+tn+fp+fn) if tp+tn+fp+fn else None,'balanced_accuracy':average('balanced_accuracy'),
        'mean_weekly_auc':average('auc'),'macro_f1':(fpos+fneg)/2 if fpos is not None and fneg is not None else None,
        'brier':average('brier'),'top_decile_precision':average('top_precision'),'top_decile_relative_target':average('top_target'),
        'gross_price_excess':average('gross_price_excess'),
        'gross_price_excess_excluding_flagged_weeks':average('gross_price_excess',[v for v in r if not v['source_action_week']]),
        'tp':tp,'tn':tn,'fp':fp,'fn':fn}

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
