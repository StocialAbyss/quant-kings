"""Calendar-window training with maturity purging and early-only selection."""
from datetime import date
from pyspark.sql import functions as F
from downside_features import training
from downside_refinement import decide

BASELINE='W0_expanding8'
CONTROL='B1_log_sigma_only'
WINDOWS=[('W1_recent6m',6),('W2_recent12m',12),('W3_recent24m',24)]


def lower_boundary(year,months):
    if months is None:return None
    if months not in [6,12,24]:raise ValueError('Only registered 6/12/24 month windows allowed')
    index=year*12-months
    return date(index//12,index%12+1,1)


def window_training(frame,year,months):
    result=training(frame,year)
    lower=lower_boundary(year,months)
    return result if lower is None else result.where(F.col('anchor_date')>=F.lit(lower))


def select_window(records):
    checks=[decide(records,BASELINE,identity) for identity,_ in WINDOWS]
    eligible=[BASELINE]+[c['candidate'] for c in checks if c['accepted']]
    early={(r['year'],r['id']):r['metrics'] for r in records if r['year'] in [2014,2015]}
    selected=min(eligible,key=lambda i:(-sum(early[y,i]['mean_weekly_ap'] for y in [2014,2015])/2,
        -sum(early[y,i]['recall_at_alert_budget'] for y in [2014,2015])/2,i))
    return selected,checks
