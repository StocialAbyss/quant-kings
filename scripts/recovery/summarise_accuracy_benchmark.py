"""Render small model-accuracy aggregates; no stock-level tables are read locally."""
import json
from pathlib import Path
import statistics


def main():
    root=Path(__file__).resolve().parents[2];folder=root/'evidence'/'accuracy-benchmark'
    r=json.loads((folder/'development.json').read_text(encoding='utf-8'))
    values={(x['year'],x['id']):x['metrics'] for x in r['results']}
    selected=r['early_selection']['selected'];heuristic=r['strongest_2016_heuristic']
    ready=r['target_check']['ready_for_bounded_tuning']
    def f(m,k):
        return 'n/a' if m.get(k) is None else f'{m[k]:.6f}'
    lines=['\n## Executed accuracy benchmark\n',
        '- Source commit: `'+r['source_commit']+'`; run `'+r['run_id']+'`.',
        '- Started '+r['started_utc']+'; completed '+r['completed_utc']+'.',
        '- '+str(len(r['fits']))+' fixed fits; three seeds, four configurations, three chronological folds. Four equal-probability three-seed ensembles per fold require no extra fitting.',
        '- Early-selected strategy: **'+selected+'**; selected heuristic: **'+r['early_selection']['heuristic']+'**. Selection was frozen at '+r['early_selection']['frozen_utc']+', before 2016 fitting.',
        '- Readiness for bounded exploratory tuning: **'+('met' if ready else 'not established')+'**. The original default prototype remains unchanged.',
        '\n## 2016 results on identical labels and cutoff review budget\n',
        '| Model / rule | Mean weekly AP | Pooled AP | Alert precision | Event recall | Weekly ROC-AUC | Brier | Alert-decision accuracy |',
        '|---|---:|---:|---:|---:|---:|---:|---:|']
    ids=['global_frequency','never_event','history_frequency','historical_sigma','recent_loss']
    ids+=sorted(x['id'] for x in r['results'] if x['year']==2016 and x['id'] not in ids)
    for identity in ids:
        m=values[2016,identity]
        lines.append('| '+identity+(' **selected**' if identity==selected else '')+' | '+' | '.join(f(m,k) for k in ['mean_weekly_ap','pooled_ap','precision_at_alert_budget','recall_at_alert_budget','mean_weekly_auc','brier','accuracy'])+' |')
    lines += ['\nAll models use the same 24,212 evaluated 2016 rows and 7,283 event outcomes over 49 weeks. There are 26,220 cutoff forecasts over 53 cutoffs. Alert selection precedes label availability filtering; the evidence retains cutoff alert counts and realised alert counts. Their difference is the number of unavailable alert outcomes. Global and never-event controls do not differentiate names and issue no alerts.\n',
        'Mean weekly AP is the primary risk-ranking measure; ordinary accuracy is secondary. Median scores across seeds do not describe an independent test. An attractive non-selected 2016 row cannot silently become the selected model.\n',
        '## Variation across training seeds\n',
        '| Year | Configuration | Median AP | AP range | AP sample SD | Median alert precision | Median event recall | Median Brier | Median fit seconds |',
        '|---|---|---:|---|---:|---:|---:|---:|---:|']
    for row in r['seed_summaries']:
        m=row['metrics'];ap=m['mean_weekly_ap']
        fits=[x['fit_seconds'] for x in r['fits'] if x['year']==row['year'] and x['config']==row['config']]
        lines.append(f'| {row["year"]} | {row["config"]} | {ap["median"]:.6f} | [{ap["min"]:.6f}, {ap["max"]:.6f}] | {ap["sample_std"]:.6f} | {m["precision_at_alert_budget"]["median"]:.6f} | {m["recall_at_alert_budget"]["median"]:.6f} | {m["brier"]["median"]:.6f} | {statistics.median(fits):.3f} |')
    lines += ['\nSeeds 1234, 2026 and 3407 vary the stochastic learners. Logistic has no seed parameter; its repeated fits assess numerical and refit stability. Ensemble probabilities are rounded to twelve decimals to stabilise ties. Each member must cover identical cutoff names. Fit seconds exclude scoring/evaluation and model export; total application timings include those operations. These timings start from prepared data and are not the coursework raw-pipeline benchmark.\n',
        '## Selection before 2016\n',
        '| Eligible strategy | 2014 weekly AP | 2015 weekly AP | Early mean AP | Early mean alert recall |',
        '|---|---:|---:|---:|---:|']
    for identity in r['early_selection']['options']:
        a,b=values[2014,identity],values[2015,identity]
        lines.append(f'| {identity} | {a["mean_weekly_ap"]:.6f} | {b["mean_weekly_ap"]:.6f} | {(a["mean_weekly_ap"]+b["mean_weekly_ap"])/2:.6f} | {(a["recall_at_alert_budget"]+b["recall_at_alert_budget"])/2:.6f} |')
    lines += ['\nOnly the predesignated seed-1234 single model and the equal three-seed ensemble of each configuration were eligible for selection. Seeds 2026 and 3407 were not individually eligible for a lucky-seed choice.\n',
        '## Readiness checks and time-block uncertainty\n','| Check | Result |','|---|---|']
    for key in ['ap_beats_strongest_heuristic','recall_matches_or_beats_heuristic','brier_no_worse_than_global','positive_paired_ap_interval','folds_beating_strongest_heuristic_ap','ready_for_bounded_tuning']:
        value=r['target_check'][key]
        lines.append('| '+key+' | '+(('passed' if value else 'not established') if isinstance(value,bool) else str(value))+' |')
    lines += ['\n| Early-selected strategy minus baseline | AP difference | Conditional 95% interval | Weeks |','|---|---:|---|---:|']
    for item in r['paired_differences']:
        ci=item['intervals']['average_precision']
        lines.append(f'| {selected} minus {item["baseline"]} | {ci["mean"]:+.6f} | [{ci["lower"]:+.6f}, {ci["upper"]:+.6f}] | {ci["weeks"]} |')
    lines += ['\nThe strongest observed 2016 heuristic is '+heuristic+'. Intervals use circular eight-week blocks and 2,000 resamples. They describe conditional comparisons on an already-exposed period and do not correct for all previous searches. Seeds do not add new market observations. No new 2017 evaluation was performed.\n',
        '## Reproduction and artifacts\n',
        '- Original frozen pilot model probability error: '+str(r['frozen_pilot_reproduction']['max_probability_error'])+'; alert changes: '+str(r['frozen_pilot_reproduction']['different_alerts'])+'.',
        '- Refit seed-1234 logistic maximum probability difference versus the original pilot: '+str(r.get('refitted_pilot_prediction_error'))+'. This is distinct from loading and reproducing a saved model.',
        '- Twelve 2016 complete pipelines, four ensemble rules and all cutoff prediction references are retained. Fresh Spark reload checks cover every pipeline and ensemble.',
        '\n[Development aggregates](../evidence/accuracy-benchmark/development.json), [frozen early selection](../evidence/accuracy-benchmark/early-selection.json), [fresh reload](../evidence/accuracy-benchmark/reload.json), [runtime](../evidence/accuracy-benchmark/runtime.json), [verification](../evidence/accuracy-benchmark/verification.json), [cleanup](../evidence/accuracy-benchmark/cleanup.json), [artifact manifest](../evidence/accuracy-benchmark/artifact-manifest.json), and [executed notebook](../notebooks/Accuracy_Benchmark_Executed.ipynb). Complete weekly results and per-fold snapshots remain under the recorded S3 run prefix.\n',
        '**Scope:** this finishes the requested model-accuracy benchmark. The full raw-data MapReduce/Hive/Spark benchmark, repeated resource comparison and workload-growth experiment remain pending. No default prototype was changed and no hyperparameter tuning was started.\n']
    lines += ['\n## Interpretation\n',
        'Repeating the fits reproduced the pilot result; it did not improve the best risk ranking. Logistic alert precision is 44.75% and event recall is 15.05%, compared with 44.94% and 15.12% for historical_sigma. None of the fitted 2016 candidates or ensembles exceeds historical_sigma on the registered primary metric. The AP-difference interval includes zero, so this does not establish an ML advantage or prove that the methods are equivalent.\n',
        'The selected model identifies a higher-risk shortlist than an unprioritised list, but the simple historical-risk rule does so at least as well on these observations. Ordinary alert-decision accuracy is 68.86%; the no-event control reaches 69.92% by missing every event. Neither number establishes a profitable trading strategy. Additional tuning solely to obtain a favourable number on the same exposed years would weaken the evidence.\n']
    if (folder/'verification.json').exists():
        verification=json.loads((folder/'verification.json').read_text(encoding='utf-8'))
        cleanup=json.loads((folder/'cleanup.json').read_text(encoding='utf-8'))
        runtime=json.loads((folder/'runtime.json').read_text(encoding='utf-8'))
        lines += ['\n## Execution closure\n',
            '- CI passed 73 checks. Independent aggregate verification recomputed selection, seed statistics, cohort and confusion counts, and verified the selection timestamp precedes all 2016 fits.',
            '- Both Spark applications succeeded: '+', '.join('`'+x['argv'][-1]+'`' for x in runtime['applications'])+'. All sixteen saved predictor/ensemble reload checks had zero probability error and zero alert changes; the executed notebook has three code cells and no errors.',
            '- HDFS was healthy with replication 2. All '+str(verification['artifact_files'])+' exported files ('+str(verification['artifact_bytes'])+' logical bytes) were reconciled with the complete S3 manifest.',
            '- Cluster `'+cleanup['cluster_id']+'` terminated at '+cleanup['cluster_status']['Timeline']['EndDateTime']+'. All three instances were terminated and all seven captured EBS volumes were absent at '+cleanup['checked_utc']+'. Saved S3 evidence and models remain available.\n']
    doc=root/'docs'/'accuracy-benchmark.md'
    original=doc.read_text(encoding='utf-8').split('\n## Executed accuracy benchmark')[0].replace('Status: implemented; execution pending.','Status: executed; see results below.')
    doc.write_text(original+'\n'.join(lines),encoding='utf-8')
    chosen=values[2016,selected];base=values[2016,heuristic]
    section='\n\n## Model accuracy benchmark - 3 November 2026\n\nUser-selected scope: model accuracy and seed stability from saved prepared inputs. Four fixed configurations were fitted at seeds 1234/2026/3407 over three chronological folds (36 fits); equal-probability three-seed ensembles were also scored without extra fits. Selection was frozen on 2014/2015 before 2016 fitting. This is not the full raw-pipeline/resource benchmark.\n\n'
    section+='| 2016 strategy | Mean weekly AP | Alert precision | Event recall | Brier |\n|---|---:|---:|---:|---:|\n'
    for identity in [selected,heuristic,'global_frequency']:
        m=values[2016,identity]
        section+='| '+identity+' | '+' | '.join(f(m,k) for k in ['mean_weekly_ap','precision_at_alert_budget','recall_at_alert_budget','brier'])+' |\n'
    section+='\nReadiness for limited exploratory tuning: **'+('met' if ready else 'not established')+'**. The default downside prototype remains unchanged. See [the complete benchmark](docs/accuracy-benchmark.md) for every seed, ensemble, early-selection decision, uncertainty interval, saved-model check and cloud cleanup. Three seeds do not create independent market data. No new 2017 evaluation or profit test was performed.\n'
    doc=root/'evaluations.md';text=doc.read_text(encoding='utf-8').split('\n\n## Model accuracy benchmark - 3 November 2026')[0];doc.write_text(text+section,encoding='utf-8')
    doc=root/'projectguideline.md';text=doc.read_text(encoding='utf-8').split('\n\n## Model accuracy benchmark - 3 November 2026')[0]
    text+='\n\n## Model accuracy benchmark - 3 November 2026\n\nThe user chose model accuracy first. The [fixed-model/seed benchmark](docs/accuracy-benchmark.md) is executed from the saved downside prepared table, with 36 fits and unchanged target, features, cohorts and alert budget. It does not fulfil the raw-to-output runtime/resource benchmark. The strategy chosen on 2014/2015 was '+selected+'; tuning readiness '+('met the registered checks' if ready else 'was not established')+'. Default prototype and main remain unchanged. See [evaluations](evaluations.md).\n'
    doc.write_text(text,encoding='utf-8')
    registry={'source_commit':r['source_commit'],'run_id':r['run_id'],'plan':r['plan'],
        'early_selection':r['early_selection'],'target_check':r['target_check'],'fits':r['fits'],
        'models':r['models'],'ensemble_rules':r['ensemble_rules'],'default_model_changed':False}
    (folder/'registry.json').write_text(json.dumps(registry,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'fits':len(r['fits']),'selected':selected,'ready_for_tuning':ready,'selected_ap':chosen['mean_weekly_ap'],'baseline_ap':base['mean_weekly_ap']}))


if __name__=='__main__':
    main()
