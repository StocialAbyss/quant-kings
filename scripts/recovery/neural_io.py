"""Lightweight CLI configuration shared by Spark and plain notebook orchestration."""
import argparse
import json
from pathlib import Path
SEEDS=[1234,2026,3407]
WIDTHS=[8,16]

def arguments(description):
    p=argparse.ArgumentParser(description=description)
    p.add_argument('--plan',required=True);p.add_argument('--runtime',required=True)
    p.add_argument('--run-id',required=True);p.add_argument('--source-commit',required=True)
    p.add_argument('--phase',choices=['develop','retest'],default='develop')
    a=p.parse_args()
    if not a.run_id.replace('-','').isalnum():p.error('Invalid run ID')
    plan=json.loads(Path(a.plan).read_text(encoding='utf-8'))
    runtime=json.loads(Path(a.runtime).read_text(encoding='utf-8'))
    allowed={'region','bucket','prepared_prefix','test_frame_prefix','risk_model_uri','risk_references','input_sets'}
    if set(runtime)!=allowed:raise ValueError('Unexpected or missing private runtime fields')
    plan.update(runtime)
    if plan['seeds']!=SEEDS or plan['widths']!=WIDTHS or plan['fit_cap']!=7:raise ValueError('Registered experiment differs')
    return a,plan
