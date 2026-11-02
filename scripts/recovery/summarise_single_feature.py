"""Render small collected experiment aggregates; never reads stock-level tables."""
import json
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[2]
    folder = root/'evidence'/'feature-ablation'
    report = json.loads((folder/'F001-development.json').read_text())
    records = {(r['year'],r['id']):r['metrics'] for r in report['results']}
    lines = ['\n## F001 executed results\n',
        '- Source commit: `'+report['source_commit']+'`.',
        '- Run: `'+report['run_id']+'`.',
        '- Started: '+report['started_utc']+'; completed: '+report['completed_utc']+'.',
        '- Fits completed: '+str(len(report['fits']))+'. Exactly one new predictor; reference refits use the same ordering and seed.',
        '- The 2014, 2015 and 2016 evaluation rows match the frozen cohorts. No 2017 predictions were evaluated.',
        '- Decision: **tested, not retained in the default feature set**. Small accuracy gains in 2014/2015 did not carry into 2016: both model families lost accuracy. The 2016 boosted-tree IC change was positive but its conditional interval crosses zero and the resulting IC is still negative. This does not establish a repeatable gain.',
        '\n| Year | Model | Inputs | Accuracy | Balanced accuracy | Mean weekly AUC | Brier | Mean weekly Spearman | Top-decile precision |',
        '|---|---|---:|---:|---:|---:|---:|---:|---:|']
    for year in [2014,2015,2016]:
        for identity in ['logistic_base20','logistic_plus_F001','boost_base20','boost_plus_F001','reversal20']:
            r=records[year,identity]
            def f(name):
                return 'n/a' if r.get(name) is None else f'{r[name]:.6f}'
            count = '21' if 'plus' in identity else ('20' if 'base' in identity else 'rule')
            lines.append(f'| {year} | {identity} | {count} | {f("accuracy")} | {f("balanced_accuracy")} | {f("mean_weekly_auc")} | {f("brier")} | {f("mean_ic")} | {f("top_decile_precision")} |')
    lines += ['\n### Matched changes: augmented minus reference\n',
        '| Year | Model | Accuracy change (percentage points) | Mean weekly Spearman change | Conditional 95% interval for Spearman change |',
        '|---|---|---:|---:|---|']
    for pair in report['paired_differences']:
        year,family=pair['year'],pair['family']
        delta=records[year,family+'_plus_F001']['accuracy']-records[year,family+'_base20']['accuracy']
        ci=pair['intervals']['ic']
        lines.append(f'| {year} | {family} | {delta*100:+.4f} | {ci["mean"]:+.6f} | [{ci["lower"]:+.6f}, {ci["upper"]:+.6f}] |')
    lines += ['\nThese intervals are conditional development comparisons. They do not adjust for the wider history of feature and model searches. Accuracy uses pooled classification counts; balanced accuracy and AUC average weekly values. These are continuation/reversal classification metrics after mapping the direct relative-outperformance probability using past direction.\n',
        'Both reference models were refitted with deterministic hash partitioning by ticker and within-partition ticker/date sorting. Their values can differ from earlier saved runs, particularly for stochastic trees; use the matched controls above to assess F001. No transaction-cost or investment-profit claim is established by this feature ablation.\n',
        '### Fit chronology\n',
        '| Year | Variant | Fit started (UTC) | Evaluation completed (UTC) |',
        '|---|---|---|---|']
    for fit in report['fits']:
        lines.append(f'| {fit["year"]} | {fit["id"]} | {fit["started_utc"]} | {fit["completed_utc"]} |')
    lines.append('\nMachine-readable evidence: [development](../evidence/feature-ablation/F001-development.json), [reload](../evidence/feature-ablation/F001-reload.json), [runtime](../evidence/feature-ablation/F001-runtime.json), and [executed notebook](../notebooks/F001_Executed.ipynb). Complete weekly aggregates and model artifacts remain under the recorded S3 run prefix.\n')
    text='\n'.join(lines)
    path=root/'docs'/'feature-experiments.md'
    old=path.read_text().split('\n## F001 executed results')[0]
    old=old.replace('Status: implementation prepared; execution pending. Results will be appended after the actual run.', 'Status: completed; see executed results below. No automatic feature promotion.')
    path.write_text(old+text)
    registry={'experiment':'F001','feature':report['feature'],'registered_utc':'2026-11-02T07:41:21Z',
        'source_commit':report['source_commit'],'run_id':report['run_id'],'started_utc':report['started_utc'],
        'completed_utc':report['completed_utc'],'base_feature_count':20,'augmented_feature_count':21,
        'fits':report['fits'],'status':report['status'],'promotion':'tested, not retained in default feature set',
        'evaluation':'development only; 2017 already consumed and not evaluated again'}
    (folder/'feature-registry.json').write_text(json.dumps(registry,indent=2)+'\n')
    summary='\n\n## F001: one-feature-at-a-time experiment â€” 2 November 2026\n\nTested `positive_day_fraction_20` as the sole addition to the existing 20 enhanced price features, with matched logistic and boosted-tree controls over 2014/2015/2016. Twelve fits completed. Registered 2 November 2026 at 15:41:21 Singapore; source commit `'+report['source_commit']+'`. **Tested, not retained:** slight earlier-fold accuracy gains did not carry into 2016.\n\n| 2016 model | Accuracy before | Accuracy after | Spearman before | Spearman after |\n|---|---:|---:|---:|---:|\n'
    for family in ['logistic','boost']:
        base,added=records[2016,family+'_base20'],records[2016,family+'_plus_F001']
        summary+=f'| {family} | {base["accuracy"]*100:.4f}% | {added["accuracy"]*100:.4f}% | {base["mean_ic"]:.6f} | {added["mean_ic"]:.6f} |\n'
    summary+='\nThese figures use the same 25,720 labelled rows and 52 weeks. Reference trees were refitted with stable hash partitioning and sorting; compare these matched controls, not the preceding experiment\'s stochastic tree numbers. Definitions, registration and per-fit timestamps, every fold, calibration, shortlist precision, paired intervals and the decision are recorded in [the feature experiment log](docs/feature-experiments.md). Both 2016 IC-difference intervals include zero. No 2017 evaluation or cost-adjusted portfolio test was performed for F001.\n'
    target=root/'evaluations.md'
    existing=target.read_text().split('\n\n## F001: one-feature-at-a-time experiment')[0]
    target.write_text(existing+summary)
    target=root/'projectguideline.md'
    existing=target.read_text().split('\n\n## Sequential feature engineering â€” F001')[0]
    target.write_text(existing+'\n\n## Sequential feature engineering â€” F001\n\nAdd one scalar predictor per experiment to a declared frozen reference set. Refit the reference and augmented model with identical cohorts, temporal folds, seed, ordering and hyperparameters; retain failed tests in the dated [feature experiment log](docs/feature-experiments.md). F001 (`positive_day_fraction_20`) is executed with 20 versus 21 inputs across logistic regression and boosted trees. Later features remain queued and are not stacked into F001. Use matched controls rather than historical model numbers. Save complete pipelines, reproduce their predictions and record compute cleanup. Repeated validation is exploratory development; 2017 is already consumed and is not re-evaluated. The final full-project benchmark and combined submission notebook remain outstanding.\n')
    print(json.dumps({'status':'rendered','results':len(report['results']),'fits':len(report['fits'])}))


if __name__ == '__main__':
    main()
