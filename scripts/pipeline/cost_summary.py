#!/usr/bin/env python3
"""Cost and speed of each cluster configuration for the full pipeline run.

Run in CloudShell (ap-southeast-2) after the cost-test series finish:
    pip3 install -q boto3
    python3 cost_summary.py --plan cost-plan.json --out cost
Writes cost/cost-summary.json and cost/cost-summary.md.

Prices come from the AWS Price List API (On-Demand EC2, EMR fee, gp3 storage,
Sydney) and from EC2 Spot price history for the hours each Spot node ran.
Instance types and markets for the new series are read from EMR itself
(list-instances), so a Spot request that fell back to On-Demand is costed as
On-Demand. Run timings come from each run's run.json in S3.

Cost definitions (USD):
  cluster_per_hour      sum over nodes of (EC2 price + EMR fee) + EBS (gp3, per GB-month / 730)
  per_run               cluster_per_hour x processing seconds (staging and start-up excluded,
                        as in the timing study): the marginal cost of one more run
  marking_run           cluster_per_hour x (cluster start-up + first-run staging + median processing):
                        what one rerun on a fresh cluster costs, as the marker would do it
Excluded: S3 requests and storage, data transfer, CloudShell (all negligible here) and tax.
"""
import argparse
import datetime as dt
import json
import statistics
import sys
from pathlib import Path

HOURS_PER_MONTH = 730.0


# ---------- pure helpers (unit-tested) ----------

def price_from_list(price_list, unit):
    """Single USD On-Demand price from Price List API product JSON strings."""
    prices = []
    for raw in price_list:
        product = json.loads(raw) if isinstance(raw, str) else raw
        for term in product.get('terms', {}).get('OnDemand', {}).values():
            for dim in term['priceDimensions'].values():
                if dim['unit'] == unit and float(dim['pricePerUnit']['USD']) > 0:
                    prices.append(float(dim['pricePerUnit']['USD']))
    if len(set(prices)) != 1:
        raise ValueError('Expected one %s price, found %s' % (unit, sorted(set(prices))))
    return prices[0]


def time_weighted(points, start, end):
    """Average of a step price series over [start, end]. points: [(timestamp, price)];
    each price holds from its timestamp until the next one."""
    pts = sorted(points)
    if not pts:
        raise ValueError('No Spot price points')
    before = [p for t, p in pts if t <= start]
    current = before[-1] if before else pts[0][1]
    total, cursor = 0.0, start
    for t, p in pts:
        if t <= start:
            continue
        if t >= end:
            break
        total += current * (t - cursor).total_seconds()
        cursor, current = t, p
    total += current * (end - cursor).total_seconds()
    return total / (end - start).total_seconds()


def cluster_per_hour(nodes, ebs_gb, gp3_per_gb_month):
    compute = sum(n['ec2_per_hour'] + n['emr_per_hour'] for n in nodes)
    return compute + ebs_gb * gp3_per_gb_month / HOURS_PER_MONTH


def ebs_gb(nodes, plan):
    cores = sum(1 for n in nodes if n['role'] == 'CORE')
    return cores * plan['ebs']['core_gb'] + len(nodes) * plan['ebs']['root_gb']


def summarise(name, hourly, runs, startup_s, staging_s):
    done = [r for r in runs if r['status'] == 'completed']
    processing = [r['processing_seconds'] for r in done]
    median = statistics.median(processing) if processing else None
    return {'series': name, 'cluster_per_hour': hourly, 'runs': len(runs), 'completed': len(done),
            'processing_seconds': processing, 'median_processing_seconds': median,
            'per_run_usd': [hourly * s / 3600 for s in processing],
            'median_per_run_usd': hourly * median / 3600 if median else None,
            'startup_seconds': startup_s, 'staging_seconds': staging_s,
            'marking_run_usd': hourly * (startup_s + staging_s + median) / 3600
            if median and startup_s is not None and staging_s is not None else None}


# ---------- AWS lookups ----------

class Prices:
    def __init__(self, session, location):
        self.pricing = session.client('pricing', region_name='us-east-1')
        self.location = location
        self.cache, self.log = {}, []

    def _get(self, service, filters, unit, keep=None):
        f = [{'Type': 'TERM_MATCH', 'Field': k, 'Value': v} for k, v in filters.items()]
        items, token = [], None
        while True:
            kw = {'ServiceCode': service, 'Filters': f, 'FormatVersion': 'aws_v1'}
            if token:
                kw['NextToken'] = token
            r = self.pricing.get_products(**kw)
            items += [json.loads(x) for x in r['PriceList']]
            token = r.get('NextToken')
            if not token:
                break
        if keep:
            items = [i for i in items if keep(i['product']['attributes'])]
        value = price_from_list(items, unit)
        self.log.append({'service': service, 'filters': filters, 'unit': unit, 'usd': value,
                         'sku': [i['product']['sku'] for i in items]})
        return value

    def ec2(self, itype):
        key = ('ec2', itype)
        if key not in self.cache:
            self.cache[key] = self._get('AmazonEC2', {
                'instanceType': itype, 'location': self.location, 'operatingSystem': 'Linux', 'tenancy': 'Shared',
                'preInstalledSw': 'NA', 'capacitystatus': 'Used', 'licenseModel': 'No License required'}, 'Hrs')
        return self.cache[key]

    def emr(self, itype):
        key = ('emr', itype)
        if key not in self.cache:
            self.cache[key] = self._get('ElasticMapReduce', {'instanceType': itype, 'location': self.location}, 'Hrs',
                                        keep=lambda a: a.get('softwareType', 'EMR') == 'EMR')
        return self.cache[key]

    def gp3(self):
        if 'gp3' not in self.cache:
            self.cache['gp3'] = self._get('AmazonEC2', {'productFamily': 'Storage', 'volumeApiName': 'gp3',
                                                        'location': self.location}, 'GB-Mo')
        return self.cache['gp3']


def spot_average(ec2, itype, az, start, end):
    pts, token = [], None
    while True:
        kw = {'InstanceTypes': [itype], 'ProductDescriptions': ['Linux/UNIX'], 'AvailabilityZone': az,
              'StartTime': start, 'EndTime': end, 'MaxResults': 1000}
        if token:
            kw['NextToken'] = token
        r = ec2.describe_spot_price_history(**kw)
        pts += [(p['Timestamp'], float(p['SpotPrice'])) for p in r['SpotPriceHistory']]
        token = r.get('NextToken')
        if not token:
            break
    return time_weighted(pts, start, end)


def cluster_nodes(emr, cluster_id):
    """Nodes that served the series (still running at cluster end) plus any replaced/interrupted ones."""
    desc = emr.describe_cluster(ClusterId=cluster_id)['Cluster']
    roles = {}
    if desc.get('InstanceCollectionType') == 'INSTANCE_FLEET':
        for f in emr.list_instance_fleets(ClusterId=cluster_id)['InstanceFleets']:
            roles[f['Id']] = f['InstanceFleetType']
    else:
        for g in emr.list_instance_groups(ClusterId=cluster_id)['InstanceGroups']:
            roles[g['Id']] = g['InstanceGroupType']
    timeline = desc['Status']['Timeline']
    end = timeline.get('EndDateTime') or dt.datetime.now(dt.timezone.utc)
    served, interrupted = [], []
    for i in emr.list_instances(ClusterId=cluster_id)['Instances']:
        role = roles.get(i.get('InstanceFleetId') or i.get('InstanceGroupId'), '?')
        t = i['Status'].get('Timeline', {})
        node = {'role': role, 'type': i['InstanceType'], 'market': i.get('Market', 'ON_DEMAND'),
                'ec2_instance_id': i.get('Ec2InstanceId'), 'start': t.get('CreationDateTime'),
                'end': t.get('EndDateTime') or end, 'state': i['Status']['State'],
                'reason': i['Status'].get('StateChangeReason', {}).get('Message')}
        early = t.get('EndDateTime') and (end - t['EndDateTime']).total_seconds() > 600
        (interrupted if early else served).append(node)
    return desc, served, interrupted


def read_run(s3, bucket, run_id):
    try:
        body = s3.get_object(Bucket=bucket, Key='evidence/project/%s/run.json' % run_id)['Body'].read()
    except s3.exceptions.NoSuchKey:
        return {'run_id': run_id, 'status': 'missing'}
    r = json.loads(body)
    timing = r.get('timing') or {}
    return {'run_id': run_id, 'status': r.get('status'), 'processing_seconds': timing.get('processing_seconds'),
            'staging_seconds': timing.get('excluded_seconds'), 'started_utc': r.get('started_utc'),
            'resources': r.get('resources')}


def startup_seconds(emr, cluster_id):
    t = emr.describe_cluster(ClusterId=cluster_id)['Cluster']['Status']['Timeline']
    return (t['ReadyDateTime'] - t['CreationDateTime']).total_seconds() if t.get('ReadyDateTime') else None


# ---------- main ----------

def main():
    import boto3
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--plan', required=True)
    ap.add_argument('--out', required=True)
    a = ap.parse_args()
    plan = json.load(open(a.plan))
    session = boto3.Session(region_name=plan['region'])
    emr, ec2, s3 = session.client('emr'), session.client('ec2'), session.client('s3')
    prices = Prices(session, plan['location'])
    gp3 = prices.gp3()
    report = {'retrieved_utc': dt.datetime.now(dt.timezone.utc).isoformat(), 'location': plan['location'],
              'definitions': __doc__.split('Cost definitions (USD):')[1].strip(), 'series': []}
    for s in plan['series']:
        runs = [read_run(s3, plan['bucket'], r) for r in s['runs']]
        interrupted = []
        if s.get('cluster_id'):
            desc, nodes, interrupted = cluster_nodes(emr, s['cluster_id'])
            az = desc['Ec2InstanceAttributes']['Ec2AvailabilityZone']
            startup = startup_seconds(emr, s['cluster_id'])
            first = next((r for r in runs if r['status'] == 'completed'), None)
            staging = first['staging_seconds'] if first else None
        else:
            nodes = [dict(n) for n in s['nodes']]
            az = s.get('az')
            startup = startup_seconds(emr, s['startup_cluster_id'])
            staging = read_run(s3, plan['bucket'], s['startup_staging_run'])['staging_seconds']
            if s.get('spot_window'):
                # Estimate only: Spot price over the hours the measured runs actually took.
                window = [dt.datetime.fromisoformat(x.replace('Z', '+00:00')) for x in s['spot_window']]
                for n in nodes:
                    n['start'], n['end'] = window
        for n in nodes:
            n['emr_per_hour'] = prices.emr(n['type'])
            if n['market'] == 'SPOT':
                n['ec2_per_hour'] = spot_average(ec2, n['type'], az, n['start'], n['end'])
                n['ec2_price_basis'] = ('Spot, time-weighted over the node lifetime in %s' % az if s.get('cluster_id')
                                        else 'ESTIMATE: Spot price in %s over the hours of the measured runs' % az)
            else:
                n['ec2_per_hour'] = prices.ec2(n['type'])
                n['ec2_price_basis'] = 'On-Demand list price'
        hourly = cluster_per_hour(nodes, ebs_gb(nodes, plan), gp3)
        row = summarise(s['name'], hourly, runs, startup, staging)
        row.update({'label': s['label'], 'within_brief_spec': s['within_brief_spec'], 'resources': s.get('resources', {}),
                    'estimate': bool(s.get('estimate')), 'note': s.get('note'),
                    'nodes': [{k: (v.isoformat() if isinstance(v, dt.datetime) else v) for k, v in n.items()} for n in nodes],
                    'ebs_gb': ebs_gb(nodes, plan), 'failed_or_missing_runs': [r['run_id'] for r in runs if r['status'] != 'completed'],
                    'interrupted_or_replaced_nodes': [{k: (v.isoformat() if isinstance(v, dt.datetime) else v)
                                                       for k, v in n.items()} for n in interrupted],
                    'run_details': runs})
        report['series'].append(row)
    ref = report['series'][0]
    for r in report['series']:
        if r['median_processing_seconds'] and ref['median_processing_seconds']:
            r['time_vs_reference'] = r['median_processing_seconds'] / ref['median_processing_seconds'] - 1
            r['per_run_cost_vs_reference'] = r['median_per_run_usd'] / ref['median_per_run_usd'] - 1
    report['prices'] = prices.log + [{'gp3_usd_per_gb_month': gp3}]
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / 'cost-summary.json').write_text(json.dumps(report, indent=2, default=str))
    (out / 'cost-summary.md').write_text(markdown(report))
    print(markdown(report))


def markdown(r):
    money = lambda x: '$%.3f' % x if x is not None else 'n/a'
    pct = lambda x: '%+.1f%%' % (100 * x) if x is not None else ''
    lines = ['# Cost and speed by cluster configuration (full profile)', '',
             'Prices retrieved %s for %s. Per-run cost covers processing only; a marking run adds start-up and staging.' %
             (r['retrieved_utc'][:19], r['location']), '',
             '| Series | Within brief spec | $/hour | Runs done | Median processing (s) | vs reference | $ per run | vs reference | $ marking run | Interrupted nodes |',
             '|---|---|---:|---:|---:|---:|---:|---:|---:|---:|']
    for s in r['series']:
        lines.append('| %s | %s | %s | %d/%d | %s | %s | %s | %s | %s | %d |' % (
            s['label'] + (' (estimate)' if s.get('estimate') else ''), 'yes' if s['within_brief_spec'] else 'no (what-if)', money(s['cluster_per_hour']),
            s['completed'], s['runs'], '%.0f' % s['median_processing_seconds'] if s['median_processing_seconds'] else 'n/a',
            pct(s.get('time_vs_reference')), money(s['median_per_run_usd']), pct(s.get('per_run_cost_vs_reference')),
            money(s['marking_run_usd']), len(s['interrupted_or_replaced_nodes'])))
    notes = ['- %s: %s' % (x['series'], x['note']) for x in r['series'] if x.get('note')]
    if notes:
        lines += [''] + notes
    lines += ['', '| Series | Node | Market | EC2 $/h | EMR $/h | Basis |', '|---|---|---|---:|---:|---|']
    for s in r['series']:
        for n in s['nodes']:
            lines.append('| %s | %s %s | %s | %.4f | %.4f | %s |' % (s['series'], n['role'], n['type'], n['market'],
                         n['ec2_per_hour'], n['emr_per_hour'], n['ec2_price_basis']))
    return '\n'.join(lines) + '\n'


if __name__ == '__main__':
    main()
