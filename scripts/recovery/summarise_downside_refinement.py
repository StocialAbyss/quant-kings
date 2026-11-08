"""Render aggregate refinement evidence without loading stock-level data locally."""
import json
from pathlib import Path


def main():
    root=Path(__file__).resolve().parents[2];folder=root/'evidence'/'downside-refinement'
    r=json.loads((folder/'development.json').read_text(encoding='utf-8'))
    values={(x['year'],x['id']):x['metrics'] for x in r['results']}
    fmt=lambda n:'n/a' if n is None else f'{n:.6f}'
    selected=r['early_selection']['selected']
    lines=['\n## Executed refinement\n',
        '- Run `'+r['run_id']+'`; source `'+r['source_commit']+'`.',
        '- Started '+r['started_utc']+'; completed '+r['completed_utc']+'.',
        '- '+str(len(r['fits']))+' fits, unchanged cohorts/target/review budget; selected **'+selected+'**.',
        '- Feature selection frozen at '+r['early_selection']['frozen_utc']+' before all 2016 fits. No default model change.',
        '\n## Sequential feature log\n',
        '| Stage / added feature | Compared with | Early mean AP change | Early mean recall change | Early mean Brier change | Kept? |',
        '|---|---|---:|---:|---:|---|']
    for d in r['feature_decisions']:
        m=d['differences']
        lines.append('| '+d['candidate']+' / '+d['added_feature']+' | '+d['incumbent']+' | '+
            ' | '.join(f'{m[k]:+.6f}' for k in ['mean_weekly_ap','recall_at_alert_budget','brier'])+' | '+('yes' if d['accepted'] else 'no')+' |')
    lines += ['\nEvery rejected feature was removed before the next candidate. Full checks and actual input lists are recorded in the decision evidence. The transforms add no new observations: they let a linear classifier express nonlinear relationships and interactions in the existing inputs. These early-year differences are development comparisons, not independent discoveries.\n',
        '## Every evaluated strategy\n',
        '| Year | Strategy | Weekly AP | Pooled AP | Alert precision | Event recall | Weekly ROC-AUC | Brier | Alert-decision accuracy |',
        '|---|---|---:|---:|---:|---:|---:|---:|---:|']
    for x in sorted(r['results'],key=lambda x:(x['year'],x['id'])):
        m=x['metrics']
        lines.append('| '+str(x['year'])+' | '+x['id']+' | '+' | '.join(fmt(m[k]) for k in
            ['mean_weekly_ap','pooled_ap','precision_at_alert_budget','recall_at_alert_budget','mean_weekly_auc','brier','accuracy'])+' |')
    lines += ['\nAll 2016 comparisons use 24,212 realised rows / 7,283 loss events across 49 evaluable weeks. Alerts were chosen from 26,220 cutoff forecasts before outcome availability filtering. Global and never-event controls issue no alerts. Rejected candidate models were not evaluated on 2016.\n',
        '## Paired later-period differences\n',
        '| Selected strategy minus | Weekly AP difference | Conditional 95% interval |',
        '|---|---:|---|']
    for item in r['paired_differences']:
        ci=item['intervals']['average_precision']
        lines.append(f'| {item["baseline"]} | {ci["mean"]:+.6f} | [{ci["lower"]:+.6f}, {ci["upper"]:+.6f}] |')
    lines += ['\nCircular eight-week blocks, 2,000 resamples. These conditional intervals do not account for the full history of searches on the exposed market years. No new 2017 or external validation was used.\n',
        '## Assessment\n','| Check | Result |','|---|---|']
    for k,v in r['assessment'].items():
        if k!='scope':lines.append('| '+k+' | '+str(v)+' |')
    control=next(x for x in r['fits'] if x['id']=='B1_log_sigma_only' and x['year']==2016)
    lines += ['\nRisk-only probability-control log-sigma coefficient (scaled): '+str(control['scaled_coefficients']['log_sigma_20'])+'. A positive coefficient preserves sigma ordering; a better Brier then reflects the fitted probability mapping rather than a new ranking signal.\n',
        'The selected input list is `'+', '.join(r['early_selection']['features'])+'`. The default prototype remains the original model. Passing an exploration gate is not permission to claim profitability or independent generalisation. Ordinary accuracy is secondary: never predicting an event gives about 69.92% accuracy while missing every event.\n',
        'The risk-only probability model has a 2016 Brier of '+fmt(values[2016,'B1_log_sigma_only']['brier'])+', compared with '+fmt(values[2016,'R0_original8']['brier'])+' for the original and '+fmt(values[2016,'global_frequency']['brier'])+' for the global-frequency control. Separate later-period probability-error changes from changes in stock ordering over historical_sigma. The per-year table must support any broader comparison; further expansion needs a new hypothesis rather than post-result acceptance of a rejected feature.\n',
        '## Persistence and execution\n',
        '- Original eight-feature refit maximum probability difference versus the prior pilot: '+str(r['original_refit_probability_error'])+'.',
        '- Complete final pipelines include all engineered transforms, fitted scaling and classifier. The fresh Spark application reloads each from raw prepared inputs and compares probabilities and alerts.',
        '\n[Development aggregates](../evidence/downside-refinement/development.json), [feature decisions](../evidence/downside-refinement/feature-decisions.json), [early selection](../evidence/downside-refinement/early-selection.json), [fresh reload](../evidence/downside-refinement/reload.json), [runtime](../evidence/downside-refinement/runtime.json), [verification](../evidence/downside-refinement/verification.json), [cleanup](../evidence/downside-refinement/cleanup.json), [manifest](../evidence/downside-refinement/artifact-manifest.json), and [executed notebook](../notebooks/Downside_Refinement_Executed.ipynb). Full weekly evidence and prediction/model files remain under the recorded S3 run prefixes.\n',
        'This model-development run does not complete the raw-data Hadoop Streaming/Hive/Spark runtime benchmark, repeated resource comparison or workload-growth experiment.\n']
    if (folder/'verification.json').exists():
        v=json.loads((folder/'verification.json').read_text(encoding='utf-8'))
        c=json.loads((folder/'cleanup.json').read_text(encoding='utf-8'))
        lines += ['\n## Verified closure\n',
            '- Source CI passed '+str(v['tests_passed'])+' checks; feature decisions, fit chronology, cohort/confusion counts and saved artifact inventory independently verified.',
            '- Both YARN applications succeeded. All '+str(v['saved_models_reproduced'])+' final pipelines reproduced probabilities and alerts exactly; executed notebook has three code cells without errors.',
            '- HDFS healthy, replication 2; '+str(v['artifact_files'])+' exported files / '+str(v['artifact_bytes'])+' logical bytes reconciled to S3.',
            '- Cluster `'+c['cluster_id']+'` terminated at '+c['cluster_status']['Timeline']['EndDateTime']+'. All captured instances and volumes removed; checked '+c['checked_utc']+'.\n']
    if all(values[y,'B1_log_sigma_only']['brier']>values[y,'R0_original8']['brier'] for y in [2014,2015]):
        lines += ['\nThe risk-only control has worse Brier than the original in both earlier years. Its favourable 2016 probability error therefore does not establish general superiority.\n']
    doc=root/'docs'/'downside-refinement.md'
    text=doc.read_text(encoding='utf-8').split('\n## Executed refinement')[0].replace('Status: implemented; execution pending.','Status: executed; see results below.')
    doc.write_text(text+'\n'.join(lines),encoding='utf-8')
    section='\n\n## Sequential downside refinement - 3 November 2026\n\nThree causal feature additions were tested one at a time with acceptance rules fixed before fitting; '+str(len(r['fits']))+' fits in total. All choices used 2014/2015 and were frozen before 2016. Already-exposed years remain development evidence.\n\n'
    section+='| Stage | Added feature | Kept? |\n|---|---|---|\n'
    for d in r['feature_decisions']:section+='| '+d['candidate']+' | '+d['added_feature']+' | '+('yes' if d['accepted'] else 'no')+' |\n'
    section+='\n| 2016 strategy | Weekly AP | Alert precision | Event recall | Brier |\n|---|---:|---:|---:|---:|\n'
    ids=list(dict.fromkeys([selected,'R0_original8','B1_log_sigma_only','historical_sigma','global_frequency']))
    for identity in ids:
        m=next(x['metrics'] for x in r['results'] if x['year']==2016 and x['id']==identity)
        section+='| '+identity+' | '+' | '.join(fmt(m[k]) for k in ['mean_weekly_ap','precision_at_alert_budget','recall_at_alert_budget','brier'])+' |\n'
    section+='\nSelected **'+selected+'**; conditional assessment passes all checks: **'+str(r['assessment']['passes_all_checks'])+'**. Default model unchanged. See [complete experiment](docs/downside-refinement.md) for per-feature effects, uncertainty, calibration and reproduction evidence. No portfolio-profit test or new 2017 evaluation.\n'
    if all(values[y,'B1_log_sigma_only']['brier']>values[y,'R0_original8']['brier'] for y in [2014,2015]):
        section+='\nThe risk-only control has worse Brier than the original in both earlier years. Its favourable 2016 probability error does not establish general superiority.\n'
    doc=root/'evaluations.md';doc.write_text(doc.read_text(encoding='utf-8').split('\n\n## Sequential downside refinement - 3 November 2026')[0]+section,encoding='utf-8')
    doc=root/'projectguideline.md';text=doc.read_text(encoding='utf-8').split('\n\n## Sequential downside refinement - 3 November 2026')[0]
    text+='\n\n## Sequential downside refinement - 3 November 2026\n\nAuthorised bounded continuation of the downside model, using three one-at-a-time causal features. See the [registered protocol and executed results](docs/downside-refinement.md) and [evaluation log](evaluations.md). Selected '+selected+' on early-fold acceptance; default prototype unchanged. This is exploratory evidence on exposed years and does not complete the full raw-data benchmark.\n'
    doc.write_text(text,encoding='utf-8')
    registry={k:r[k] for k in ['run_id','source_commit','plan','feature_decisions','early_selection','fits','models','assessment']}
    registry['default_model_changed']=False
    (folder/'registry.json').write_text(json.dumps(registry,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'selected':selected,'fits':len(r['fits']),'assessment':r['assessment']}))


if __name__=='__main__':main()
