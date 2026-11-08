"""Render saved aggregate evidence for the five sequential approaches."""
import json
from pathlib import Path


def read(path):
    try:
        return path.read_text(encoding='utf-8')
    except UnicodeDecodeError:
        return path.read_text(encoding='cp1252')


def main():
    root=Path(__file__).resolve().parents[2]
    folder=root/'evidence'/'approaches'
    report=json.loads(read(folder/'development.json'))
    records={(x['year'],x['id']):x['metrics'] for x in report['results']}
    stages=report['approaches']
    baseline=records[2016,'reversal20']
    lines=['\n## Executed sequential results\n',
        '- Source commit: `'+report['source_commit']+'`; run `'+report['run_id']+'`.',
        '- Development started '+report['started_utc']+'; completed '+report['completed_utc']+'.',
        '- Fits: '+str(len(report['fits']))+' of at most 37. Stages not run: '+(', '.join(report['approaches_not_run']) or 'none')+'.',
        '- Candidate and setting selection uses 2014/2015 only; 2016 is never used to select the displayed winner. Earlier exploratory searches already exposed 2016/2017, so these remain development results.',
        '\n| Stage / control | Selected model | 2016 accuracy | Balanced accuracy | Spearman | AUC | Brier | Gate |',
        '|---|---|---:|---:|---:|---:|---:|---|']
    def f(r,k):
        return 'n/a' if r.get(k) is None else f'{r[k]:.6f}'
    for identity in ['reversal20','A1_reference20_logistic','A1_reference20_boost']:
        r=records[2016,identity]
        lines.append('| control | '+identity+' | '+' | '.join(f(r,k) for k in ['accuracy','balanced_accuracy','mean_ic','mean_weekly_auc','brier'])+' | reference |')
    for stage in stages:
        if 'selected' not in stage:
            lines.append('| '+stage['id']+' | diagnostic only | n/a | n/a | n/a | n/a | n/a | not a predictive candidate |')
            continue
        identity=stage['selected'];r=records[2016,identity]
        lines.append('| '+stage['id']+' | '+identity+' | '+' | '.join(f(r,k) for k in ['accuracy','balanced_accuracy','mean_ic','mean_weekly_auc','brier'])+' | '+('passed' if stage['gate']['passed'] else 'failed')+' |')
    for stage in stages:
        lines += ['\n### '+stage['id']+': '+stage['name']+'\n',
            '- Started '+stage['started_utc']+'; completed '+stage['completed_utc']+'.']
        if stage['id']=='A2':
            lines += ['\n| Historical prefix | Training rows | Train accuracy | Validation accuracy | Train balanced accuracy | Validation balanced accuracy | Train AUC | Validation AUC |',
                '|---|---:|---:|---:|---:|---:|---:|---:|']
            for curve in stage['curves']:
                a,b=curve['train_metrics'],curve['validation_metrics']
                lines.append(f'| {curve["fraction"]:.0%} | {curve["train_rows"]} | {a["accuracy"]:.6f} | {b["accuracy"]:.6f} | {a["balanced_accuracy"]:.6f} | {b["balanced_accuracy"]:.6f} | {a["mean_weekly_auc"]:.6f} | {b["mean_weekly_auc"]:.6f} |')
            curve=stage['curves'][-1]
            gap=curve['train_metrics']['mean_weekly_auc']-curve['validation_metrics']['mean_weekly_auc']
            lines.append(f'\nFull-history training minus validation AUC gap: {gap:+.6f}. Training results describe in-sample fit; they are not prediction evidence. Learning curves diagnose this selected learner and do not identify whether other model classes could learn a useful signal. No settings were changed after this diagnostic.\n')
            continue
        identity=stage['selected'];g=stage['gate'];ci=g['paired_2016_vs_reversal20']['balanced_accuracy']
        lines += ['- Selected using early folds: `'+identity+'`.',
            f'- 2016 balanced-accuracy difference versus reversal20: {ci["mean"]:+.6f}, conditional 95% interval [{ci["lower"]:+.6f}, {ci["upper"]:+.6f}]. Positive folds versus reversal20: {g["positive_folds_vs_reversal20"]}/3.',
            '- Early-stop gate: **'+('passed' if g['passed'] else 'failed')+'**.',
            '\n| Candidate | 2014 balanced accuracy | 2015 balanced accuracy | Early-fold mean | 2014 IC | 2015 IC |',
            '|---|---:|---:|---:|---:|---:|']
        identities=sorted({x['id'] for x in report['results'] if x['id'].startswith(stage['id']+'_') and x['year'] in [2014,2015]})
        for candidate in identities:
            a,b=records[2014,candidate],records[2015,candidate]
            lines.append(f'| {candidate} | {a["balanced_accuracy"]:.6f} | {b["balanced_accuracy"]:.6f} | {(a["balanced_accuracy"]+b["balanced_accuracy"])/2:.6f} | {a["mean_ic"]:.6f} | {b["mean_ic"]:.6f} |')
        if stage['id']=='A3':
            lines.append('\nIdentical rolling and expanding training cohorts reused the saved model. Actual window training row counts and reused sources are retained in the evidence. Prediction cohorts are unchanged.\n')
        if stage['id']=='A5':
            lines.append('\nUnderlying model: `'+stage['underlying_model']+'`; model rank weight '+str(stage['alpha'])+'. Blends use known-at-cutoff cross-sectional scores, not calibrated probabilities. Brier is unavailable.\n')
            lines += ['| 2016 rank control | Accuracy | Balanced accuracy | Spearman |','|---|---:|---:|---:|']
            for candidate in ['A5_weight0','A5_weight100']:
                r=records[2016,candidate]
                lines.append(f'| {candidate} | {r["accuracy"]:.6f} | {r["balanced_accuracy"]:.6f} | {r["mean_ic"]:.6f} |')
    passed=[s['selected'] for s in stages if s.get('selected') and s['gate']['passed']]
    lines += ['\n### Decision and evidence\n',
        ('Eligible for limited exploratory fine-tuning: '+', '.join(passed)+('. Later approaches were skipped under the registered stopping rule.' if report['approaches_not_run'] else '. The five-stage protocol is complete.') if passed else '**All five approaches completed; no selected candidate passed the stopping gate.** No fine-tuning was started and no default model was promoted.'),
        '\nOrdinary accuracy pools classification counts. Balanced accuracy, AUC and IC average weekly values. The class outcome is continuation/reversal of the recent five-session relative move; learners predict next-period relative outperformance and map probabilities using past direction. All model evaluation cohorts stay fixed. These results do not establish investment profits or independent out-of-sample confirmation.\n',
        '[Development aggregates](../evidence/approaches/development.json), [fresh reload](../evidence/approaches/reload.json), [runtime](../evidence/approaches/runtime.json), [verification](../evidence/approaches/verification.json), [cleanup](../evidence/approaches/cleanup.json), [executed notebook](../notebooks/Sequential_Approaches_Executed.ipynb), [launch](../evidence/approaches/launch.json), and [artifact manifest](../evidence/approaches/artifact-manifest.json). Full weekly results, stage snapshots, every fitted pipeline and cutoff prediction references remain at the recorded S3 prefix.\n']
    doc=root/'docs'/'sequential-approaches.md'
    original=read(doc).split('\n## Executed sequential results')[0].replace('Status: prepared; execution pending.','Status: completed; see executed results below.')
    doc.write_text(original+'\n'.join(lines),encoding='utf-8')
    section=['\n\n## Five sequential improvement approaches - 2 November 2026\n',
        'Executed the predeclared sequence of smaller feature sets, fit diagnostics, rolling windows, independent interactions and a reversal-baseline rank blend. Candidate selection used only 2014/2015 scores. '+str(len(report['fits']))+' pipelines were fitted within the 37-fit cap; '+('early stop triggered.' if report['approaches_not_run'] else 'all five approaches completed.'),
        '\n| Stage | Selected version | 2016 accuracy | Balanced accuracy | Spearman | Gate |','|---|---|---:|---:|---:|---|']
    for stage in stages:
        if not stage.get('selected'):
            continue
        r=records[2016,stage['selected']]
        section.append(f'| {stage["id"]} | {stage["selected"]} | {r["accuracy"]*100:.4f}% | {r["balanced_accuracy"]*100:.4f}% | {r["mean_ic"]:.6f} | '+('passed' if stage['gate']['passed'] else 'failed')+' |')
    section.append(f'\nRaw reversal20 on the same 25,720 rows/52 weeks: {baseline["accuracy"]*100:.4f}% accuracy, {baseline["balanced_accuracy"]*100:.4f}% weekly balanced accuracy, {baseline["mean_ic"]:.6f} IC. See [the complete sequence](docs/sequential-approaches.md) for candidate tables, training curves, intervals, rank-only blend controls, timestamps, prediction reproduction and cleanup. No 2017 evaluation or new cost-adjusted portfolio test was performed. No fine-tuning was started by this protocol.\n')
    section.append('Selected candidate qualified for limited exploratory tuning.\n' if passed else '**No candidate qualified for fine-tuning under the registered rule.** Preserve the default model and report this result.\n')
    doc=root/'evaluations.md';doc.write_text(read(doc).split('\n\n## Five sequential improvement approaches')[0]+'\n'.join(section),encoding='utf-8')
    doc=root/'projectguideline.md';doc.write_text(read(doc).split('\n\n## Five sequential model approaches')[0]+'\n\n## Five sequential model approaches\n\nThe registered [five-approach protocol](docs/sequential-approaches.md) is executed, including explicit stopping decisions and training diagnostics. Selection uses 2014/2015; the already-exposed 2016 period supplies conditional comparisons and 2017 is not re-evaluated. Financial processing remains distributed Spark. A5 uses a frozen PipelineModel plus cross-sectional rank-blend rule; it is not a calibrated probability forecast. Earlier experiments and default model choices remain preserved. See [evaluations](evaluations.md) for the result. The final combined notebook, full-project benchmark and submission report remain separate outstanding tasks.\n',encoding='utf-8')
    registry={'registered_utc':report['registered_utc'],'source_commit':report['source_commit'],'run_id':report['run_id'],
        'approaches':stages,'fits':report['fits'],'selection_policy':report['selection_policy'],'gate_policy':report['gate_policy'],
        'stopped_early':report['stopped_early'],'not_run':report['approaches_not_run'],'eligible_for_tuning':passed}
    (folder/'registry.json').write_text(json.dumps(registry,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'fit_count':len(report['fits']),'approaches_completed':len(stages),'eligible_for_tuning':passed}))


if __name__=='__main__':
    main()
