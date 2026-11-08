"""Render small annual-origin window aggregates, not stock-level tables."""
import json
from pathlib import Path


def main():
    root=Path(__file__).resolve().parents[2];folder=root/'evidence'/'downside-windows'
    r=json.loads((folder/'development.json').read_text(encoding='utf-8'))
    values={(x['year'],x['id']):x['metrics'] for x in r['results']}
    f=lambda x:'n/a' if x is None else f'{x:.6f}'
    selected=r['early_selection']['selected'];a=r['assessment']
    lines=['\n## Executed history-window experiment\n',
        '- Run `'+r['run_id']+'`; source `'+r['source_commit']+'`.',
        '- Started '+r['started_utc']+'; completed '+r['completed_utc']+'.',
        '- '+str(len(r['fit_cases']))+' evaluated model cases, '+str(len(r['fits']))+' actual fits; '+str(sum(x['reused_from'] is not None for x in r['fit_cases']))+' duplicate-history cases reused fitted pipelines.',
        '- Selected **'+selected+'** using early-period gates. Choice frozen at '+r['early_selection']['frozen_utc']+' before every 2016 fit. Default model unchanged.',
        '\n## Training cases and actual available history\n',
        '| Year | Policy | Requested months | Lower anchor bound | Actual first anchor | Actual last anchor | Latest matured label | Rows | Events | Prior | Reused from |',
        '|---|---|---:|---|---|---|---|---:|---:|---:|---|']
    for x in r['fit_cases']:
        lines.append('| '+' | '.join([str(x['year']),x['id'],str(x['window_months']) if x['window_months'] else 'expanding',
            x['window_start'] or 'source start',x['first_training_anchor'],x['last_training_anchor'],x['latest_training_label'],
            str(x['train_rows']),str(x['train_events']),f(x['training_prior']),x['reused_from'] or 'new fit'])+' |')
    lines += ['\nThe requested window can exceed available corpus history. Reused cases do not add independent evidence. All model cases in this experiment fit once at the annual origin; rolling monthly/weekly retraining was not tested. Features may use earlier known price history than the selected training-row lower bound.\n',
        '## Early-period window gates versus expanding\n',
        '| Window policy | Mean AP difference | Mean recall difference | Mean Brier difference | Passed all early gates? |',
        '|---|---:|---:|---:|---|']
    for c in r['window_checks']:
        lines.append('| '+c['candidate']+' | '+' | '.join(f'{c["differences"][k]:+.6f}' for k in ['mean_weekly_ap','recall_at_alert_budget','brier'])+' | '+str(c['accepted'])+' |')
    lines += ['\nAll gates were fixed before fitting. They are practical development rules rather than significance tests. The risk-only probability control was a comparator, not eligible for history-policy selection. The 24-month early histories are identical to expanding because the corpus provides less history: zero observed difference here does not show that 24 months would be inferior with a longer dataset.\n',
        '## All evaluated metrics\n',
        '| Year | Strategy / rule | Weekly AP | Pooled AP | Alert precision | Event recall | Weekly ROC-AUC | Brier | Alert-decision accuracy |',
        '|---|---|---:|---:|---:|---:|---:|---:|---:|']
    for x in sorted(r['results'],key=lambda x:(x['year'],x['id'])):
        m=x['metrics'];lines.append('| '+str(x['year'])+' | '+x['id']+' | '+' | '.join(f(m[k]) for k in
            ['mean_weekly_ap','pooled_ap','precision_at_alert_budget','recall_at_alert_budget','mean_weekly_auc','brier','accuracy'])+' |')
    lines += ['\nAll 2016 comparisons use the identical 24,212 realised rows, 7,283 loss events and 49 evaluable weeks. Alerts are selected before future-outcome availability filtering from 26,220 forecasts over 53 cutoff weeks. Constant-frequency/no-event controls issue no differentiating alerts; window-frequency controls use training labels only.\n',
        '## Conditional paired later-year differences\n',
        '| Selected minus | Weekly AP difference | Conditional 95% AP interval | Mean weekly Brier difference | Conditional 95% Brier interval |',
        '|---|---:|---|---:|---|']
    for c in r['paired_differences']:
        ap=c['intervals']['average_precision'];b=c['intervals']['brier']
        interval=lambda x:'n/a' if x['lower'] is None else f'[{x["lower"]:+.6f}, {x["upper"]:+.6f}]'
        lines.append('| '+c['baseline']+' | '+('n/a' if ap['mean'] is None else f'{ap["mean"]:+.6f}')+' | '+interval(ap)+' | '+('n/a' if b['mean'] is None else f'{b["mean"]:+.6f}')+' | '+interval(b)+' |')
    lines += ['\nIntervals use circular eight-week blocks / 2,000 resamples. Positive AP is better; negative Brier is better. Conditional intervals on already-exposed years do not correct for the full search history or establish independent generalisation.\n',
        '## Assessment\n','| Check | Result |','|---|---|']
    lines += ['| '+k+' | '+str(v)+' |' for k,v in a.items() if k!='scope']
    lines += ['\nSelected 2016 weekly AP '+f(values[2016,selected]['mean_weekly_ap'])+' versus expanding '+f(values[2016,'W0_expanding8']['mean_weekly_ap'])+' and the strongest risk comparator '+f(values[2016,a['strongest_comparator']]['mean_weekly_ap'])+'. Brier '+f(values[2016,selected]['brier'])+' versus its matched-frequency control '+f(values[2016,a['matched_frequency_control']]['brier'])+'. Ordinary accuracy alone is not a success criterion; a no-event control achieves about 69.92% accuracy while missing all events.\n',
        '## Reproduction and evidence\n',
        '- Original expanding eight-feature refit probability error: '+str(r['original_refit']['max_probability_error'])+'; alert changes '+str(r['original_refit']['different_alerts'])+'.',
        '- Complete final pipelines, all evaluated model references, full weekly metrics and snapshots remain in the recorded S3 run prefix.',
        '\n[Development aggregates](../evidence/downside-windows/development.json), [window gates](../evidence/downside-windows/window-checks.json), [frozen selection](../evidence/downside-windows/early-selection.json), [fresh reload](../evidence/downside-windows/reload.json), [runtime](../evidence/downside-windows/runtime.json), [verification](../evidence/downside-windows/verification.json), [cleanup](../evidence/downside-windows/cleanup.json), [artifact manifest](../evidence/downside-windows/artifact-manifest.json), and [executed notebook](../notebooks/Downside_Windows_Executed.ipynb).\n',
        'This completes the authorised annual-origin history-length experiment. No default-model promotion, new 2017 evaluation, profit test or monthly retraining. The full raw-data Hadoop Streaming/Hive/Spark benchmark and repeated workload/resource comparison remain pending.\n']
    if (folder/'verification.json').exists():
        v=json.loads((folder/'verification.json').read_text(encoding='utf-8'));c=json.loads((folder/'cleanup.json').read_text(encoding='utf-8'))
        lines += ['\n## Verified closure\n',
            '- Source CI passed '+str(v['tests_passed'])+' checks. Window boundaries, maturity purges, identical-history reuse, early gates/selection and aggregate cohort/confusion counts verified.',
            '- Two YARN applications succeeded; '+str(v['saved_models_reproduced'])+' final saved pipelines reproduced probabilities and alerts exactly. Executed notebook has three code cells and no errors.',
            '- HDFS healthy at replication 2; '+str(v['artifact_files'])+' exported files / '+str(v['artifact_bytes'])+' logical bytes reconciled to S3.',
            '- Cluster `'+c['cluster_id']+'` terminated at '+c['cluster_status']['Timeline']['EndDateTime']+'. All captured instances/volumes removed; checked '+c['checked_utc']+'.\n']
    doc=root/'docs'/'downside-windows.md'
    text=doc.read_text(encoding='utf-8').split('\n## Executed history-window experiment')[0].replace('Status: implemented; execution pending.','Status: executed; see results below.')
    doc.write_text(text+'\n'.join(lines),encoding='utf-8')
    section='\n\n## Downside training-history windows - 3 November 2026\n\nCompared recent 6/12/24 calendar months against expanding history, keeping annual refit frequency, features, labels, model settings and review budget fixed. '+str(len(r['fit_cases']))+' evaluated model cases used '+str(len(r['fits']))+' actual fits; identical nested histories reused pipelines.\n\n'
    section+='| Early window comparison | Mean AP difference | Mean Brier difference | Passed gates? |\n|---|---:|---:|---|\n'
    for c in r['window_checks']:section+='| '+c['candidate']+' | '+f(c['differences']['mean_weekly_ap'])+' | '+f(c['differences']['brier'])+' | '+str(c['accepted'])+' |\n'
    section+='\nSelected **'+selected+'**, frozen on 2014/2015 before 2016 fitting.\n\n| 2016 strategy | Weekly AP | Alert precision | Event recall | Brier |\n|---|---:|---:|---:|---:|\n'
    for identity in dict.fromkeys([selected,'W0_expanding8','B1_log_sigma_only','historical_sigma','global_frequency',a['matched_frequency_control']]):
        m=values[2016,identity];section+='| '+identity+' | '+' | '.join(f(m[k]) for k in ['mean_weekly_ap','precision_at_alert_budget','recall_at_alert_budget','brier'])+' |\n'
    section+='\nConditional assessment passes all checks: **'+str(a['passes_all_checks'])+'**. Default model unchanged. See [full experiment](docs/downside-windows.md) for actual training histories, duplicate-fit reuse, gates, uncertainty and reproduction. Already-exposed years are development evidence; no new 2017 evaluation, monthly retraining or profit test.\n'
    doc=root/'evaluations.md';doc.write_text(doc.read_text(encoding='utf-8').split('\n\n## Downside training-history windows - 3 November 2026')[0]+section,encoding='utf-8')
    doc=root/'projectguideline.md';text=doc.read_text(encoding='utf-8').split('\n\n## Downside training-history windows - 3 November 2026')[0]
    text+='\n\n## Downside training-history windows - 3 November 2026\n\nCompleted the authorised [annual-origin 6/12/24-month training-window comparison](docs/downside-windows.md), with fixed eight-feature logistic inputs and annual refit frequency. Early-selected '+selected+'; default prototype and main unchanged. See [evaluations](evaluations.md). Exposed years remain development evidence. Monthly retraining was not tested; the full raw-data/runtime/resource benchmark remains pending.\n'
    doc.write_text(text,encoding='utf-8')
    registry={k:r[k] for k in ['run_id','source_commit','plan','fit_cases','fits','models','window_checks','early_selection','assessment']};registry['default_model_changed']=False
    (folder/'registry.json').write_text(json.dumps(registry,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'selected':selected,'actual_fits':len(r['fits']),'model_cases':len(r['fit_cases']),'assessment':a}))


if __name__=='__main__':main()
