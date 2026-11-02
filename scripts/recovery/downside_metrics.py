"""Tie-aware non-interpolated AP and risk alerts selected before outcome filtering."""
import math
from pyspark.sql import Window,functions as F


def alerts(frame,fraction=.1,enabled=True):
    if not enabled:
        return frame.withColumn('alert',F.lit(False))
    w=Window.partitionBy('anchor_date')
    return frame.withColumn('alert',F.row_number().over(w.orderBy(F.desc('risk_score'),F.asc('Name')))<=F.ceil(F.count('*').over(w)*fraction))


def rank_metrics(frame,groups=()):
    keys=list(groups)
    grouped=frame.groupBy(*(keys+['risk_score'])).agg(F.sum('downside_label').alias('_p'),F.count('*').alias('_n'))
    grouped=grouped.withColumn('_neg',F.col('_n')-F.col('_p'))
    whole=Window.partitionBy(*keys)
    descending=whole.orderBy(F.desc('risk_score')).rowsBetween(Window.unboundedPreceding,Window.currentRow)
    ascending=whole.orderBy('risk_score').rowsBetween(Window.unboundedPreceding,-1)
    grouped=(grouped.withColumn('_cum_p',F.sum('_p').over(descending)).withColumn('_cum_n',F.sum('_n').over(descending))
        .withColumn('_total_p',F.sum('_p').over(whole)).withColumn('_total_n',F.sum('_n').over(whole))
        .withColumn('_lower_neg',F.coalesce(F.sum('_neg').over(ascending),F.lit(0.))))
    return grouped.groupBy(*keys).agg(
        F.sum(F.when(F.col('_total_p')>0,(F.col('_p')/F.col('_total_p'))*(F.col('_cum_p')/F.col('_cum_n')))).alias('average_precision'),
        F.sum(F.when((F.col('_total_p')>0)&(F.col('_total_n')>F.col('_total_p')),
            F.col('_p')*(F.col('_lower_neg')+.5*F.col('_neg'))/(F.col('_total_p')*(F.col('_total_n')-F.col('_total_p'))))).alias('roc_auc'))


def weekly(frame):
    p=frame
    out=p.groupBy('anchor_date').agg(F.count('*').alias('rows'),F.sum('downside_label').alias('events'),
        F.sum(F.col('alert').cast('long')).alias('alerts'),
        F.sum(F.when(F.col('alert'),F.col('downside_label')).otherwise(0.)).alias('tp'),
        F.avg((F.col('probability_event')-F.col('downside_label'))**2).alias('brier'),
        F.sum(F.col('source_jump_window').cast('long')).alias('source_jump_rows'))
    out=(out.withColumn('fp',F.col('alerts')-F.col('tp')).withColumn('fn',F.col('events')-F.col('tp'))
        .withColumn('tn',F.col('rows')-F.col('events')-F.col('fp'))
        .withColumn('prevalence',F.col('events')/F.col('rows'))
        .withColumn('precision',F.when(F.col('alerts')>0,F.col('tp')/F.col('alerts')))
        .withColumn('recall',F.when(F.col('events')>0,F.col('tp')/F.col('events')))
        .withColumn('accuracy',(F.col('tp')+F.col('tn'))/F.col('rows'))
        .withColumn('balanced_accuracy',F.when((F.col('events')>0)&(F.col('rows')>F.col('events')),
            .5*(F.col('tp')/F.col('events')+F.col('tn')/(F.col('rows')-F.col('events')))))
        .withColumn('precision_lift',F.when(F.col('prevalence')>0,F.col('precision')/F.col('prevalence'))))
    return out.join(rank_metrics(p,['anchor_date']),['anchor_date'])


def summary(rows):
    values=[r.asDict() if hasattr(r,'asDict') else dict(r) for r in rows]
    def mean(key):
        x=[r[key] for r in values if r.get(key) is not None and math.isfinite(r[key])]
        return sum(x)/len(x) if x else None
    totals={k:sum(r[k] for r in values) for k in ['rows','events','alerts','tp','fp','tn','fn','source_jump_rows']}
    totals.update({'weeks':len(values),'valid_ap_weeks':sum(r.get('average_precision') is not None for r in values),
        'prevalence':totals['events']/totals['rows'] if totals['rows'] else None,
        'accuracy':(totals['tp']+totals['tn'])/totals['rows'] if totals['rows'] else None,
        'precision_at_alert_budget':totals['tp']/totals['alerts'] if totals['alerts'] else None,
        'recall_at_alert_budget':totals['tp']/totals['events'] if totals['events'] else None,
        'mean_weekly_ap':mean('average_precision'),'mean_weekly_auc':mean('roc_auc'),
        'mean_weekly_balanced_accuracy':mean('balanced_accuracy'),'mean_weekly_precision_lift':mean('precision_lift'),'brier':mean('brier')})
    return totals
