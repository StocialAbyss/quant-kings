"""Render a portable EMR launch request; does not create cloud resources."""
import argparse
import json
from pathlib import Path
from portable_inputs import require_bucket


def render(template, bucket, subnet, service_role, instance_profile):
    require_bucket(bucket)
    if not subnet.startswith('subnet-') or not all((service_role, instance_profile)):
        raise ValueError('Supply a subnet ID, EMR service role and EC2 instance profile')
    result = json.loads(json.dumps(template['configuration']))
    result['Instances']['Ec2SubnetId'] = subnet
    result['ServiceRole'], result['JobFlowRole'] = service_role, instance_profile
    result['LogUri'] = 's3://' + bucket + '/logs/emr/'
    result['BootstrapActions'][0]['ScriptBootstrapAction']['Path'] = 's3://' + bucket + '/scripts/pipeline/bootstrap.sh'
    if '<' in json.dumps(result):
        raise ValueError('Unresolved template placeholder')
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--bucket', required=True)
    p.add_argument('--subnet', required=True)
    p.add_argument('--service-role', required=True)
    p.add_argument('--instance-profile', required=True)
    p.add_argument('--template', type=Path, default=Path(__file__).resolve().parents[2] / 'config/emr-task1-reference.json')
    p.add_argument('--out', type=Path, required=True)
    a = p.parse_args()
    config = render(json.loads(a.template.read_text()), a.bucket, a.subnet, a.service_role, a.instance_profile)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    with a.out.open('x') as out:
        out.write(json.dumps(config, indent=2) + '\n')
    print('Launch request written to', a.out)


if __name__ == '__main__':
    main()
