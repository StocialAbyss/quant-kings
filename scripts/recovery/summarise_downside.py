"""Render aggregate downside results and preserve the earlier project history."""
import json
from pathlib import Path


def main():
    root=Path(__file__).resolve().parents[2];folder=root/'evidence'/'downside'
    r=json.loads((folder/'development.json').read_text(encoding='utf-8'))
    values={(x['year'],x['id']):x for x in r['results']}
    selected=r['selected_using_early_folds']['model'];baseline=r['selected_using_early_folds']['heuristic']
    strongest=r['best_2016_heuristic_for_context'];assessment=r['pilot_assessment']
    lines=['# Downside-event model evaluations\n',
        '**Current direction:** a 5% closing-price loss from the hypothetical entry-session opening reference within twenty observed sessions. Forecasts support a top-10% analyst risk-review list. This is a new target; its accuracy is not comparable with the earlier return-direction task.\n',
        'The complete [earlier continuation/reversal evaluations](evaluations-continuation-archive-20261102.md) are preserved. See [the registered downside specification](docs/downside-pivot.md) and [current guideline](projectguideline.md).\n',
        '- Source commit: `'+r['source_commit']+'`; run `'+r['run_id']+'`.',
        '- Registered '+r['registered_utc']+'; started '+r['started_utc']+'; completed '+r['completed_utc']+'.',
        '- Fits: '+str(len(r['fits']))+' of at most ten. Selected candidate using 2014/2015 only: **'+selected+'**. Preselected heuristic: **'+baseline+'**.',
        '- No new 2017 evaluation. These are exploratory new-target development results, not a restored independent holdout.\n',
        '## Outcome prevalence and availability\n',
        '| Evaluation year | Cutoff forecasts | Complete within-year outcomes | Loss events | Event prevalence | Unavailable horizons / boundary |',
        '|---|---:|---:|---:|---:|---:|']
    for c in r['cohorts']:
        lines.append(f'| {c["year"]} | {c["cutoff_forecasts"]} | {c["rows"]} | {int(c["events"])} | {c["events"]/c["rows"]:.2%} | {c["unavailable_horizon_or_split_boundary"]} |')
    lines += ['\nComplete negative outcomes require the full twenty-session path. Unavailable paths are not filled as safe. Entry gaps from the previous holding mark are outside this target. Past flat movements remain eligible. Stock-specific history uses only matured events available before the cutoff.\n',
        '## 2016 comparison\n',
        '| Model / rule | Mean weekly AP | Pooled AP | Weekly ROC-AUC | Alert precision | Event recall | Alert-decision accuracy | Balanced accuracy | Brier |',
        '|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    def f(m,k):
        return 'n/a' if m.get(k) is None else f'{m[k]:.6f}'
    for identity in ['global_frequency','never_event','history_frequency','historical_sigma','recent_loss']+list(r['models']):
        m=values[2016,identity]['metrics']
        lines.append('| '+identity+' | '+' | '.join(f(m,k) for k in ['mean_weekly_ap','pooled_ap','mean_weekly_auc','precision_at_alert_budget','recall_at_alert_budget','accuracy','mean_weekly_balanced_accuracy','brier'])+' |')
    lines += ['\nMean weekly AP is exact non-interpolated average precision, with ties handled as score groups. Pooled AP is a separate all-row aggregate. ROC-AUC, Brier and balanced accuracy average weekly values; precision/recall and ordinary accuracy pool confusion counts. AP is undefined in weeks with no events; valid-week counts are retained in the evidence.\n',
        'The global-frequency and never-event baselines issue no alerts and have zero event recall. Their high ordinary accuracy can simply reflect the non-event majority. Other rules and models use the same top-10% cutoff review budget. Probabilistic forecasts have Brier scores; heuristic ranking scores do not.\n',
        '### Cutoff alert availability\n',
        '| Rule / model | Cutoff alerts | Evaluated alerts | Unavailable alert outcomes | Valid AP weeks / evaluated weeks |','|---|---:|---:|---:|---|']
    for identity in ['history_frequency','historical_sigma','recent_loss']+list(r['models']):
        x=values[2016,identity];m=x['metrics']
        lines.append(f'| {identity} | {x["cutoff_alerts"]} | {int(m["alerts"])} | {x["unavailable_alert_outcomes"]} | {m["valid_ap_weeks"]} / {m["weeks"]} |')
    lines += ['\n## Early-fold candidate selection\n',
        '| Candidate / heuristic | 2014 weekly AP | 2015 weekly AP | Mean early AP | 2014 event recall | 2015 event recall |',
        '|---|---:|---:|---:|---:|---:|']
    identities=['history_frequency','historical_sigma','recent_loss','D1_logistic8','D2_boost8','D3_forest8','D4_boost14']
    for identity in identities:
        a,b=values[2014,identity]['metrics'],values[2015,identity]['metrics']
        lines.append(f'| {identity} | {a["mean_weekly_ap"]:.6f} | {b["mean_weekly_ap"]:.6f} | {(a["mean_weekly_ap"]+b["mean_weekly_ap"])/2:.6f} | {a["recall_at_alert_budget"]:.6f} | {b["recall_at_alert_budget"]:.6f} |')
    lines += ['\n## Pilot decision and uncertainty\n',
        'Strongest observed 2016 heuristic by AP, reported for context rather than candidate selection: **'+strongest+'**.\n',
        '| Check | Result |','|---|---|']
    for key in ['beats_best_2016_heuristic_ap','matches_or_beats_heuristic_recall','brier_no_worse_than_global','positive_ap_interval','credible_advantage']:
        lines.append('| '+key+' | '+('passed' if assessment[key] else 'not established')+' |')
    lines += ['\n| Comparison | AP difference | Conditional 95% interval | Paired weeks |','|---|---:|---|---:|']
    for item in r['paired_2016_differences']:
        ci=item['intervals']['average_precision']
        lines.append(f'| {selected} minus {item["baseline"]} | {ci["mean"]:+.6f} | [{ci["lower"]:+.6f}, {ci["upper"]:+.6f}] | {ci["weeks"]} |')
    lines += ['\nIntervals use eight-week circular blocks and 2,000 resamples. Overlapping horizons and prior searches limit independent inference. The pilot '+('met the registered credible-advantage checks.' if assessment['credible_advantage'] else 'did not meet every registered credible-advantage check; report the component results rather than claiming a validated advantage.')+' No fine-tuning, loss threshold search or new 2017 evaluation was performed.\n',
        '## Selected-model probability calibration\n',
        '| Probability bin | Observations | Mean predicted event probability | Observed event rate |','|---|---:|---:|---:|']
    for b in r['calibration'][selected]:
        lines.append(f'| {int(b["_bin"])/10:.1f}-{(int(b["_bin"])+1)/10:.1f} | {b["rows"]} | {b["mean_probability"]:.6f} | {b["event_rate"]:.6f} |')
    lines += ['\n## Source-price quality sensitivity\n',
        'The primary cohort is unchanged. The following conditional diagnostic removes complete outcome windows containing a daily close change beyond +/-40%. It uses future label-quality information and is not a permissible forecast-time screening rule.\n',
        '| Rule / model | Remaining rows | Remaining events | Weekly AP | Event recall |','|---|---:|---:|---:|---:|']
    for x in r.get('source_jump_sensitivity',[]):
        m=x['metrics_excluding_future_jump_windows']
        lines.append('| '+x['id']+' | '+str(m['rows'])+' | '+str(int(m['events']))+' | '+f(m,'mean_weekly_ap')+' | '+f(m,'recall_at_alert_budget')+' |')
    lines += ['\n## Fit chronology and artifacts\n',
        '| Year | Model | Training rows | Training events | Latest training label | Fit started UTC | Evaluation completed UTC |',
        '|---|---|---:|---:|---|---|---|']
    for x in r['fits']:
        lines.append(f'| {x["year"]} | {x["id"]} | {x["train_rows"]} | {int(x["train_events"])} | {x["latest_training_label"]} | {x["started_utc"]} | {x["completed_utc"]} |')
    lines += ['\nThe historical watchlist contains probabilities, cutoff-selected alerts and normalized research-attention weights, including forecasts with unavailable future outcomes. Weights allocate review attention, not investment capital. Calibration, risk ranking and recall do not demonstrate prevented portfolio losses or executable profits.\n',
        '[Development aggregates](evidence/downside/development.json), [reload](evidence/downside/reload.json), [runtime](evidence/downside/runtime.json), [verification](evidence/downside/verification.json), [cleanup](evidence/downside/cleanup.json), [registry](evidence/downside/registry.json), [manifest](evidence/downside/artifact-manifest.json), and [executed notebook](notebooks/Downside_Pilot_Executed.ipynb). Full weekly results, prepared labels/features, model checkpoints and risk-watchlist files remain under the recorded S3 prefix.\n']
    (root/'evaluations.md').write_text('\n'.join(lines),encoding='utf-8')
    doc=root/'docs'/'downside-pivot.md';s=doc.read_text(encoding='utf-8').split('\n## Executed pilot result')[0]
    s=s.replace('Status: implemented; execution pending.', 'Status: executed on daryl; see current evaluations and evidence.')
    model=values[2016,selected]['metrics'];base=values[2016,strongest]['metrics']
    s+='\n## Executed pilot result\n\nSelected '+selected+' using 2014/2015. The 2016 weekly AP is '+f'{model["mean_weekly_ap"]:.6f}'+', versus '+f'{base["mean_weekly_ap"]:.6f}'+' for '+strongest+'. Alert precision '+f'{model["precision_at_alert_budget"]:.2%}'+', event recall '+f'{model["recall_at_alert_budget"]:.2%}'+'. Registered credible-advantage assessment: '+('passed' if assessment['credible_advantage'] else 'not established')+'. See [all evaluations](../evaluations.md). Earlier work is preserved in [the prior guideline](../projectguideline-continuation-archive-20261102.md) and [prior evaluations](../evaluations-continuation-archive-20261102.md).\n'
    doc.write_text(s,encoding='utf-8')
    doc=root/'projectguideline.md';s=doc.read_text(encoding='utf-8')
    s=s.replace('**Pilot status:** execution pending.', '**Pilot status:** executed with '+str(len(r['fits']))+' fits. Selected '+selected+' using 2014/2015. The registered 2016 credible-advantage checks '+('passed' if assessment['credible_advantage'] else 'were not all met')+'. See [evaluations](evaluations.md) before interpreting the prototype as useful probability forecasts.')
    doc.write_text(s,encoding='utf-8')
    registry={'registered_utc':r['registered_utc'],'source_commit':r['source_commit'],'run_id':r['run_id'],
        'target':r['target'],'selection_policy':r['selection_policy'],'alert_policy':r['alert_policy'],
        'selected_using_early_folds':r['selected_using_early_folds'],'pilot_assessment':assessment,
        'fits':r['fits'],'models':r['models'],'old_direction_archive':'projectguideline-continuation-archive-20261102.md'}
    (folder/'registry.json').write_text(json.dumps(registry,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'fits':len(r['fits']),'selected':selected,'assessment':assessment}))


if __name__=='__main__':
    main()
