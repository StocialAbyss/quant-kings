"""Summarise saved aggregate comparisons, retaining every candidate and decision."""
import json
from pathlib import Path


def main():
    root=Path(__file__).resolve().parents[2]
    folder=root/'evidence'/'feature-ablation'
    report=json.loads((folder/'F002-F006-development.json').read_text())
    values={(x['year'],x['id']):x['metrics'] for x in report['results']}
    checks={(x['year'],x['family'],x['feature_id']):x['intervals'] for x in report['paired_differences']}
    gates={x['id']:x for x in report['tuning_gate']}
    lines=['\n## F002-F006 executed results\n',
        '- Source commit: `'+report['source_commit']+'`; run `'+report['run_id']+'`.',
        '- Development started '+report['started_utc']+'; completed '+report['completed_utc']+'.',
        '- '+str(len(report['fits']))+' fits completed. Each addition is evaluated independently; the default inputs remain unchanged. No 2017 evaluation.',
        '\n### Matched reference models and simple baseline\n',
        '| Year | Model | Accuracy | Balanced accuracy | Spearman | AUC | Brier | Top-decile precision |',
        '|---|---|---:|---:|---:|---:|---:|---:|']
    def formatted(r,key):
        return 'n/a' if r.get(key) is None else f'{r[key]:.6f}'
    for year in [2014,2015,2016]:
        for identity in ['logistic_base20','boost_base20','reversal20']:
            r=values[year,identity]
            lines.append('| '+str(year)+' | '+identity+' | '+' | '.join(formatted(r,k) for k in ['accuracy','balanced_accuracy','mean_ic','mean_weekly_auc','brier','top_decile_precision'])+' |')
    registry=[]
    for item in report['feature_registry']:
        fid=item['id']
        fits=[x for x in report['fits'] if x['id'].endswith('_'+fid)]
        passed=[gates[family+'_plus_'+fid]['passed'] for family in ['logistic','boost']]
        decision='eligible for bounded exploratory tuning' if any(passed) else 'tested; not retained in default set; tuning gate failed'
        lines += ['\n### '+fid+' - `'+item['feature']+'`\n',
            '- Registered '+report['features_registered_utc']+'; first fit '+min(x['started_utc'] for x in fits)+'; last evaluation '+max(x['completed_utc'] for x in fits)+'.',
            '- Definition: '+item['definition'],
            '- Decision: **'+decision+'**.',
            '\n| Year | Model | Accuracy | Change (percentage points) | Balanced accuracy | Spearman | IC change [conditional 95% interval] | AUC | Brier | Top-decile precision |',
            '|---|---|---:|---:|---:|---:|---|---:|---:|---:|']
        for year in [2014,2015,2016]:
            for family in ['logistic','boost']:
                r=values[year,family+'_plus_'+fid]
                b=values[year,family+'_base20']
                ci=checks[year,family,fid]['ic']
                interval=f'{ci["mean"]:+.6f} [{ci["lower"]:+.6f}, {ci["upper"]:+.6f}]'
                lines.append(f'| {year} | {family} | {r["accuracy"]:.6f} | {(r["accuracy"]-b["accuracy"])*100:+.4f} | {r["balanced_accuracy"]:.6f} | {r["mean_ic"]:.6f} | {interval} | {r["mean_weekly_auc"]:.6f} | {r["brier"]:.6f} | {r["top_decile_precision"]:.6f} |')
        registry.append({**item,'registered_utc':report['features_registered_utc'],'source_commit':report['source_commit'],
            'run_id':report['run_id'],'first_fit_utc':min(x['started_utc'] for x in fits),'last_evaluation_utc':max(x['completed_utc'] for x in fits),
            'reference_feature_count':20,'candidate_feature_count':21,'fits':fits,'decision':decision,
            'gates':[gates[family+'_plus_'+fid] for family in ['logistic','boost']]})
    lines += ['\n### Interpretation and evidence\n',
        'Ordinary accuracy pools classification counts; balanced accuracy, AUC, IC and shortlist precision average weekly values. Every model uses the same realised rows and weeks. Block intervals condition on this experiment and do not correct for prior feature searches or test exposure. Small positive changes against a weak model are not sufficient to justify tuning: consult the predeclared baseline gate. Repeated development scores are not new independent confirmation. Price-only diagnostics are not verified investment returns.\n',
        'The 20-feature reference models were refitted with identical ordering, seeds and hyperparameters. Earlier stochastic model values from a different run should not be used as the control. Feature inputs are whitelisted; unused new columns are not predictors. None of these candidates includes F001 or another addition.\n',
        '[Development aggregates](../evidence/feature-ablation/F002-F006-development.json), [reload](../evidence/feature-ablation/F002-F006-reload.json), [runtime](../evidence/feature-ablation/F002-F006-runtime.json), [verification](../evidence/feature-ablation/F002-F006-verification.json), [cleanup](../evidence/feature-ablation/F002-F006-cleanup.json), and [executed notebook](../notebooks/F002_F006_Executed.ipynb). Complete weekly results and pipeline artifacts remain at the recorded S3 run prefix.\n']
    text='\n'.join(lines)
    doc=root/'docs'/'feature-experiments.md'
    old=doc.read_text().split('\n## F002-F006 executed results')[0]
    old=old.replace('Status: implementation prepared; execution pending.', 'Status: completed; see executed results below.')
    doc.write_text(old+text)
    previous=json.loads((folder/'feature-registry.json').read_text())
    old_records=previous.get('experiments',[previous])
    old_records=[x for x in old_records if x.get('id',x.get('experiment')) not in {a['id'] for a in registry}]
    (folder/'feature-registry.json').write_text(json.dumps({'format_version':2,'experiments':old_records+registry},indent=2)+'\n')
    summary=['\n\n## F002-F006: independent feature tests - 2 November 2026\n',
        'Tested five more corpus-only scalar predictors separately against the same 20-feature reference. Both fixed model families were evaluated over 2014/2015/2016: 36 fits including six reference refits. Registration and per-fit timestamps, every fold, calibration, ranking, shortlist precision, paired intervals and gate decisions are retained in [the feature log](docs/feature-experiments.md).\n',
        '| Added feature | Logistic 2016 accuracy | Boosted-tree 2016 accuracy | Logistic 2016 IC | Boosted-tree 2016 IC | Tuning gate |',
        '|---|---:|---:|---:|---:|---|']
    for item in report['feature_registry']:
        fid=item['id'];a=values[2016,'logistic_plus_'+fid];b=values[2016,'boost_plus_'+fid]
        gate='passed' if gates['logistic_plus_'+fid]['passed'] or gates['boost_plus_'+fid]['passed'] else 'failed'
        summary.append(f'| {fid}: {item["feature"]} | {a["accuracy"]*100:.4f}% | {b["accuracy"]*100:.4f}% | {a["mean_ic"]:.6f} | {b["mean_ic"]:.6f} | {gate} |')
    baseline=values[2016,'reversal20']
    summary.append(f'\nThe reversal20 reference achieved {baseline["accuracy"]*100:.4f}% ordinary accuracy, {baseline["balanced_accuracy"]*100:.4f}% mean weekly balanced accuracy and {baseline["mean_ic"]:.6f} mean weekly Spearman on the same 25,720 rows and 52 weeks. No 2017 evaluation or new cost-adjusted portfolio test was performed. The gate was declared before results; it requires stronger 2016 classification and ranking than reversal20 plus matched balanced-accuracy improvement in at least two folds.\n')
    passed=[x['id'] for x in report['tuning_gate'] if x['passed']]
    summary.append('Eligible for bounded exploratory tuning: '+', '.join(passed)+'.\n' if passed else '**No candidate passed the tuning gate.** Default features remain unchanged and this bounded batch stopped without hyperparameter tuning. Small improvements against matched models do not yet establish a baseline-beating forecast.\n')
    doc=root/'evaluations.md';old=doc.read_text().split('\n\n## F002-F006: independent feature tests')[0];doc.write_text(old+'\n'.join(summary))
    doc=root/'projectguideline.md';old=doc.read_text().split('\n\n## Independent feature batch - F002-F006')[0]
    doc.write_text(old+'\n\n## Independent feature batch - F002-F006\n\nFive additional features were tested one at a time (20 reference inputs versus 21 candidate inputs), using two fixed model families and three chronological folds. The dated [feature log](docs/feature-experiments.md) and [evaluation results](evaluations.md) retain all successes and failures. Tuning requires stronger 2016 balanced accuracy and ranking than reversal20 plus balanced-accuracy improvement against the matched control in at least two folds. Repeated validation is exploratory; 2017 is not evaluated again. Default features are not silently changed. No candidate passed the declared gate in this batch; no hyperparameter tuning was run and the default feature set stays unchanged. Full-project benchmarking and the final combined notebook remain separate outstanding deliverables.\n')
    print(json.dumps({'fits':len(report['fits']),'candidates_passing_gate':passed}))


if __name__=='__main__':
    main()
