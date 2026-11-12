"""Strict fixed protocol for an isolated neural convergence follow-up."""
import argparse
import json
from pathlib import Path

SEEDS=[1234,2026,3407]
BUDGETS=[100,300,500]
FEATURES=['raw_move_5','raw_move_20','sigma_20','downside_deviation_20','drawdown_60',
          'log_relative_volume_20','daily_range','history_event_frequency_60']

def validate(plan):
    expected={'seeds':SEEDS,'iteration_budgets':BUDGETS,'width':8,'fit_cap':6,
              'features':FEATURES,'validation_year':2016,'assessment_year':2017,
              'primary_fraction':.1,'optional_fraction':.15,
              'mlp':{'tol':1e-6,'block_size':128,'solver':'l-bfgs'}}
    if any(plan.get(k)!=v for k,v in expected.items()):
        raise ValueError('Registered convergence settings differ')

def arguments(description):
    parser=argparse.ArgumentParser(description=description)
    for name in ['plan','runtime','run-id','source-commit']:
        parser.add_argument('--'+name,required=True)
    parser.add_argument('--phase',choices=['develop','retest'],default='develop')
    args=parser.parse_args()
    if not args.run_id.replace('-','').isalnum():parser.error('Invalid run ID')
    plan=json.loads(Path(args.plan).read_text(encoding='utf-8'));validate(plan)
    runtime=json.loads(Path(args.runtime).read_text(encoding='utf-8'))
    allowed={'region','bucket','prepared_prefix','test_frame_prefix','risk_model_uri',
             'risk_references','input_sets','baseline_models','baseline_references'}
    if set(runtime)!=allowed:raise ValueError('Unexpected private runtime fields')
    if set(runtime['baseline_models'])!={'LR8','N8_s1234','N8_s2026','N8_s3407'}:
        raise ValueError('All original 100-iteration seeds and logistic control required')
    if set(runtime['baseline_references'])!=set(runtime['baseline_models']):
        raise ValueError('Missing original validation reference')
    plan.update(runtime)
    return args,plan

def candidate_specs():
    return [{'id':'N8_i'+str(n)+'_s'+str(seed),'width':8,'seed':seed,
             'layers':[8,8,2],'max_iter':n,'features':FEATURES}
            for n in BUDGETS[1:] for seed in SEEDS]

def ensemble_id(budget):return 'E'+str(budget)

def choose(results):
    candidates=[r for r in results if r['year']==2016 and r['fraction']==.1
                and r['id'] in ['E100','E300','E500']]
    if len(candidates)!=3 or {r['id'] for r in candidates}!={'E100','E300','E500'}:
        raise ValueError('Exactly one validation result per iteration budget required')
    return min(candidates,key=lambda r:(-round(r['metrics']['mean_weekly_ap'],12),
        r['metrics']['brier'],-r['metrics']['recall_at_alert_budget'],int(r['id'][1:])))['id']
