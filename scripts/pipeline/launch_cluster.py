#!/usr/bin/env python3
"""Launch one cost-test cluster from config/emr-cost-<name>.json (RunJobFlow shape).

Run in CloudShell (ap-southeast-2) after `pip3 install -q boto3`:
    python3 launch_cluster.py emr-cost-spot.json
Prints the cluster ID and writes <name>-launch.json (config + ID + time) as evidence.
"""
import datetime
import json
import sys

import boto3


def main():
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    path = sys.argv[1]
    spec = json.load(open(path))
    emr = boto3.client('emr', region_name=spec['region'])
    response = emr.run_job_flow(**spec['configuration'])
    cluster = response['JobFlowId']
    record = {'cluster_id': cluster, 'config_file': path, 'launched_utc': datetime.datetime.utcnow().isoformat() + 'Z',
              'pipeline_resources': spec['pipeline_resources'], 'configuration': spec['configuration']}
    name = spec['configuration']['Name'].replace('QuantKings-Cost-', '')
    json.dump(record, open(name + '-launch.json', 'w'), indent=2)
    print(cluster)
    print('Resources for cost_runs.sh:', json.dumps(spec['pipeline_resources']))


if __name__ == '__main__':
    main()
