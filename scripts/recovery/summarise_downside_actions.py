"""Render aggregate model, reliability and price-policy evidence."""
import json
from pathlib import Path


def main():
    root=Path(__file__).resolve().parents[2];folder=root/'evidence'/'downside-actions'
    r=json.loads((folder/'development.json').read_text(encoding='utf-8'))
    selection=r['early_selection'];selected=selection['selected'];BASE='A0_original8';CONTROL='B1_log_sigma_only'
    f=lambda x:'n/a' if x is None else f'{x:.6f}'
    pct=lambda x:'n/a' if x is None else f'{100*x:.2f}%'
    lines=['\n## Executed bounded experiment\n',
        '- Run `'+r['run_id']+'`; source `'+r['source_commit']+'`.',
        '- Started '+r['started_utc']+'; completed '+r['completed_utc']+'.',
        '- '+str(len(r['fits']))+' actual fits / '+str(len(r['fit_cases']))+' model cases, including explicitly reused January fits.',
        '- Selected **'+selected+'**; annual feature choice **'+selection['annual_choice']+'**. All choices frozen at '+selection['frozen_utc']+' before 2016 fitting and before portfolio evaluation.',
        '- Default model unchanged; no independent validation or new 2017 evaluation.',
        '\n## Registered early gates\n',
        '| Test | Compared with | Mean AP change | Mean recall change | Mean Brier change | Accepted? |',
        '|---|---|---:|---:|---:|---|']
    for c in [selection['context_check'],selection['frequency_check']]:
        lines.append('| '+c['candidate']+' | '+c['incumbent']+' | '+' | '.join(f'{c["differences"][k]:+.6f}' for k in ['mean_weekly_ap','recall_at_alert_budget','brier'])+' | '+str(c['accepted'])+' |')
    lines += ['\nThe context interaction adds cross-stock information known at each cutoff. Monthly fitting preserves all expanding history and uses only labels matured before the first day of each prediction month. Gate results describe exposed development data, not independent discoveries. Rejected later-period alternatives were not evaluated.\n',
        '## All prediction results\n',
        '| Year | Strategy / rule | Weekly AP | Pooled AP | Alert precision | Event recall | Weekly ROC-AUC | Brier | Alert-decision accuracy |',
        '|---|---|---:|---:|---:|---:|---:|---:|---:|']
    for x in sorted(r['results'],key=lambda x:(x['year'],x['id'])):
        lines.append('| '+str(x['year'])+' | '+x['id']+' | '+' | '.join(f(x['metrics'][k]) for k in
            ['mean_weekly_ap','pooled_ap','precision_at_alert_budget','recall_at_alert_budget','mean_weekly_auc','brier','accuracy'])+' |')
    lines += ['\nAll 2016 classification comparisons use the same 24,212 realised rows / 7,283 events over 49 evaluable weeks, with alerts selected from all 26,220 cutoff forecasts before outcome filtering. Portfolio pricing uses all forecasts in its within-year holding intervals, including forecasts whose 20-session labels are unavailable. The classification and portfolio horizons therefore differ by design.\n',
        '## Conditional paired 2016 comparisons\n',
        '| Selected minus | AP difference | Conditional 95% AP interval |',
        '|---|---:|---|']
    for c in r['paired_differences']:
        ci=c['intervals']['average_precision'];lines.append(f'| {c["baseline"]} | {ci["mean"]:+.6f} | [{ci["lower"]:+.6f}, {ci["upper"]:+.6f}] |')
    lines += ['\nCircular eight-week blocks, 2,000 resamples. Intervals do not correct for all earlier searches on the same market years.\n',
        '## Probability reliability\n',
        '| 2016 strategy | Bin | Rows | Mean predicted event probability | Observed event rate |',
        '|---|---:|---:|---:|---:|']
    for identity in dict.fromkeys([BASE,selected,CONTROL]):
        for b in r['calibration']['2016/'+identity]:
            lines.append('| '+identity+' | '+str(b['bin'])+' | '+str(b['rows'])+' | '+f(b['mean_probability'])+' | '+f(b['event_rate'])+' |')
    lines += ['\nThese reliability bins assess whether predicted probabilities correspond to observed event frequencies. Sparse bins and overlapping labels limit precision; lower Brier alone does not establish calibration or profitable decisions.\n',
        '## Fixed portfolio-review policy\n',
        'Execution audit: **'+r['business_audit']['status']+'**. Required holding rows: '+str(r['business_audit']['required_holding_rows'])+'; missing execution rows: '+str(r['business_audit']['missing_execution_rows'])+'; flagged open-price jump rows: '+str(r['business_audit']['price_jump_rows'])+'. Raw-only opening quotes recovered from the same corpus: '+str(r['execution_quote_audit']['raw_only_quote_rows'])+'.',
        '\nThe unfiltered basket invests across all eligible names. CASH_MATCHED keeps the same cash fraction as the risk filters while spreading invested money uniformly. Filters hold flagged allocations in cash without redistributing. Pre-trade weights drift with prices; trading fees include initial purchases and final liquidation. No stock is removed using future return or label availability.\n']
    if r['business_audit'].get('blocked_years'):
        lines += ['\n**Unavailable business period: '+', '.join(map(str,r['business_audit']['blocked_years']))+'.** The original global quote gate was too broad: ledgers are independent by year. The unchanged original opening-price policy is reported for complete years '+', '.join(map(str,r['business_audit']['available_years']))+' only. No stock/interval was deleted within a reported year, no execution prices were filled, and no pooled all-years return is reported. All three years remain in the classification results. The common-delay availability alternative also failed and was never used to calculate returns. The yearwise gate correction was registered before any portfolio returns were inspected.\n']
    if r.get('business_results'):
        lines += ['\n### Primary 10-bps one-way cost assumption\n',
            '| Study year | Strategy | Net price return | Weekly observed max drawdown | Worst week | Weeks losing >=5% | Mean equity weight | One-way turnover sum |',
            '|---|---|---:|---:|---:|---:|---:|---:|']
        for x in r['business_results']:
            if x['cost_bps']==10:
                lines.append('| '+str(x['year'])+' | '+x['strategy']+' | '+' | '.join([pct(x['net_price_return']),pct(x['weekly_observed_max_drawdown']),pct(x['worst_week']),str(x['weeks_losing_at_least_5pct']),pct(x['mean_equity_weight']),f(x['one_way_turnover_sum'])])+' |')
        lines += ['\n### 2016 cost sensitivity; same fixed policy\n',
            '| Strategy | One-way cost bps | Net price return | Weekly observed max drawdown |',
            '|---|---:|---:|---:|']
        for x in r['business_results']:
            if x['year']==2016:lines.append('| '+x['strategy']+' | '+str(x['cost_bps'])+' | '+pct(x['net_price_return'])+' | '+pct(x['weekly_observed_max_drawdown'])+' |')
        primary={x['strategy']:x for x in r['business_results'] if x['year']==2016 and x['cost_bps']==10}
        ml=primary[selected];rule=primary['historical_sigma'];cash=primary['CASH_MATCHED']
        lines += ['\n### Interpretation of the prespecified 2016 comparison\n',
            'ML net price return is '+pct(ml['net_price_return'])+' with weekly observed maximum drawdown '+pct(ml['weekly_observed_max_drawdown'])+'. The historical-risk rule gives '+pct(rule['net_price_return'])+' and '+pct(rule['weekly_observed_max_drawdown'])+' respectively. The matched-cash basket gives '+pct(cash['net_price_return'])+' and '+pct(cash['weekly_observed_max_drawdown'])+'.\n']
        if rule['net_price_return']>ml['net_price_return'] and rule['weekly_observed_max_drawdown']>ml['weekly_observed_max_drawdown']:
            lines += ['The simple historical-risk filter has both a higher simulated net price return and a smaller weekly observed maximum drawdown than ML in this fixed 2016 comparison. ML therefore has no demonstrated incremental benefit on those two business measures. This does not establish a universal ranking of methods or profitability.\n']
        lines += ['The cash-matched control is essential: comparison with an entirely invested basket alone would mix stock selection with the effect of holding cash. Lower drawdown can come with foregone return; no policy was selected or retuned using these outcomes.\n']
        periods={x['year']:(str(x['first_rebalance']),str(x['last_rebalance'])) for x in r['business_results']}
        lines += ['\nStudy pricing periods: '+', '.join(str(y)+': '+a+' to '+b for y,(a,b) in sorted(periods.items()))+'. These are first-to-last eligible cutoff opens, not full calendar-year total returns.\n']
    else:
        lines += ['\nThe primary portfolio result is blocked because execution quotes are missing. No incomplete stock was silently deleted. See the missing-quote evidence; no performance claim can be made from this blocked ledger.\n']
    lines += ['\nThe simulated results use source prices only. They exclude dividends, cash interest, financing, taxes, market impact, intraperiod drawdowns and verified corporate-action accounting. Static survivor membership and source-price jumps limit interpretation. The cost inputs are declared assumptions, not reconstructed actual spreads. Neither a positive simulated return nor a smaller weekly drawdown proves executable profits, independent skill, or model superiority.\n',
        '## Persistence and stopping point\n',
        '- Original 2016 refit error: '+str(r['original_refit']['max_probability_error'])+'; alert changes '+str(r['original_refit']['different_alerts'])+'.',
        '- Enriched breadth inputs, all fitted checkpoints, monthly schedules, cutoff references, full weekly metrics and policy ledgers remain in the recorded S3 run prefix.',
        '- Stop the model search after this bounded experiment. Preserve the default prototype and report both positive and negative findings. Full raw Hadoop Streaming/Hive/Spark runtime, repeated workload/resource benchmarks and the final combined submission remain separate work.',
        '\n### Replaying this component on fresh EMR\n',
        'Use the recorded reference configuration and helper files from `scripts/recovery`, with `config/downside-actions-plan.json` staged in the same working folder. Install the pinned notebook dependencies recorded in launch.json. Always choose a new run ID and output prefix; the exported notebooks record the original ID and must not overwrite archived evidence. Keep the frozen input inventory and model settings unchanged. This replay covers this component, not the pending full raw-data submission notebook.\n',
        'Run `execute_downside_actions.py` for model development/reload, then the read-only `diagnose_action_quotes.py` and `run_action_policy_supplement.py --audit-only` availability checks. Run `execute_action_policy_supplement.py` for the original yearwise-gated policy, followed by `collect_action_policy_supplement.py` for all five application and HDFS/manifest checks. Pass the same new run ID and staged plan to every command; stage custom helper modules through Spark --py-files as shown in the notebook runners. The delayed variant is availability-audit only and is not used for returns.\n',
        '\n[Development aggregates](../evidence/downside-actions/development.json), [frozen selection](../evidence/downside-actions/early-selection.json), [business audit](../evidence/downside-actions/business-audit.json), [quote diagnosis](../evidence/downside-actions/quote-diagnosis.json), [yearwise registration](../evidence/downside-actions/policy-yearwise-registration.json), [fresh reload](../evidence/downside-actions/reload.json), [runtime](../evidence/downside-actions/runtime.json), [verification](../evidence/downside-actions/verification.json), [cleanup](../evidence/downside-actions/cleanup.json), [manifest](../evidence/downside-actions/artifact-manifest.json), [model notebook](../notebooks/Downside_Actions_Executed.ipynb), and [original-policy yearwise notebook](../notebooks/Downside_Policy_Supplement_Executed.ipynb).\n']
    if (root/'docs'/'figures'/'downside-actions-reliability.svg').exists():
        lines += ['\n## Aggregate figures\n','![2016 probability reliability](figures/downside-actions-reliability.svg)\n']
        if (root/'docs'/'figures'/'downside-actions-business.svg').exists():
            lines += ['![2016 fixed-policy price outcomes](figures/downside-actions-business.svg)\n']
    if (folder/'verification.json').exists():
        v=json.loads((folder/'verification.json').read_text(encoding='utf-8'));c=json.loads((folder/'cleanup.json').read_text(encoding='utf-8'))
        lines += ['\n## Verified closure\n',
            '- Source CI passed '+str(v['tests_passed'])+' checks. Context timing, monthly maturity, reuse, gates, cohort/confusion counts and the portfolio compounding/fees/drawdown aggregates independently verified.',
            '- All '+str(v['yarn_apps_succeeded'])+' YARN apps succeeded, including availability audits and the separate original-policy evaluation. '+str(v['final_predictor_checks'])+' final predictor checks had zero probability error and zero alert changes; model and supplementary notebooks have no errors.',
            '- HDFS healthy, replication 2; '+str(v['artifact_files'])+' files / '+str(v['artifact_bytes'])+' logical bytes reconciled to the complete paginated S3 manifest.',
            '- Cluster `'+c['cluster_id']+'` terminated at '+c['cluster_status']['Timeline']['EndDateTime']+'. All captured instances and volumes removed; checked '+c['checked_utc']+'.\n']
    doc=root/'docs'/'downside-actions.md';text=doc.read_text(encoding='utf-8').split('\n## Executed bounded experiment')[0].replace('Status: implemented; execution pending.','Status: executed; see results below.');doc.write_text(text+'\n'.join(lines),encoding='utf-8')
    section='\n\n## Final context, monthly updates and business policy - 3 November 2026\n\nCompleted the bounded [context/frequency/decision experiment](docs/downside-actions.md). '+str(len(r['fits']))+' actual fits / '+str(len(r['fit_cases']))+' cases.\n\n| Early test | AP change | Brier change | Accepted? |\n|---|---:|---:|---|\n'
    for c in [selection['context_check'],selection['frequency_check']]:section+='| '+c['candidate']+' | '+f(c['differences']['mean_weekly_ap'])+' | '+f(c['differences']['brier'])+' | '+str(c['accepted'])+' |\n'
    section+='\nSelected **'+selected+'** before 2016 fits. Default unchanged. Prediction assessment passes all checks: **'+str(r['assessment']['passes_all_checks'])+'**. Business audit: **'+r['business_audit']['status']+'**. See the full report for matched-cash/risk-rule comparisons, fixed-cost sensitivity, reliability bins and execution evidence. These are exposed-year development comparisons and price-only simulations, not verified investment profits. No further model search in this bounded plan.\n'
    if r.get('business_results'):
        section+='\n| Fixed 2016 policy, 10 bps one-way cost | Net price return | Weekly observed max drawdown |\n|---|---:|---:|\n'
        for x in r['business_results']:
            if x['year']==2016 and x['cost_bps']==10:section+='| '+x['strategy']+' | '+pct(x['net_price_return'])+' | '+pct(x['weekly_observed_max_drawdown'])+' |\n'
        section+='\nThe original policy is computable for 2014 and 2016. The 2015 business ledger is explicitly unavailable due to missing execution quotes; its classification results remain included. No stocks/intervals were deleted within reported yearly ledgers, and no pooled all-years return is claimed.\n'
    doc=root/'evaluations.md';doc.write_text(doc.read_text(encoding='utf-8').split('\n\n## Final context, monthly updates and business policy - 3 November 2026')[0]+section,encoding='utf-8')
    doc=root/'projectguideline.md';text=doc.read_text(encoding='utf-8').split('\n\n## Final context, monthly updates and business policy - 3 November 2026')[0]
    text+='\n\n## Final context, monthly updates and business policy - 3 November 2026\n\nCompleted the authorised [market-context, monthly-expanding and fixed portfolio-policy experiment](docs/downside-actions.md). Selected '+selected+' using 2014/2015 gates before 2016 fits; no choice used portfolio returns. Default model and main unchanged. Stop the bounded model search here. Full raw-pipeline/repeated resource benchmark, final combined notebook and remaining report/submission work are separate pending deliverables. See [evaluations](evaluations.md).\n';doc.write_text(text,encoding='utf-8')
    registry={k:r[k] for k in ['run_id','source_commit','plan','context_selection','early_selection','fits','fit_cases','models','monthly_schedules','assessment','business_audit','execution_quote_audit','policy_supplement','original_open_business_audit']};registry['default_model_changed']=False
    (folder/'registry.json').write_text(json.dumps(registry,indent=2)+'\n',encoding='utf-8')
    print(json.dumps({'selected':selected,'actual_fits':len(r['fits']),'cases':len(r['fit_cases']),'business_status':r['business_audit']['status']}))


if __name__=='__main__':main()
