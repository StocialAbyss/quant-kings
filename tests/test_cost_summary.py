"""Tests for scripts/pipeline/cost_summary.py, with AWS replaced by fakes.
Run from the repo root: python3 -m unittest tests/test_cost_summary.py -v"""
import datetime as dt
import importlib.util
import io
import json
import os
import sys
import tempfile
import types
import unittest
from contextlib import redirect_stdout

HERE = os.path.dirname(os.path.abspath(__file__))
spec = importlib.util.spec_from_file_location('cs', os.path.join(HERE, '..', 'scripts', 'pipeline', 'cost_summary.py'))
cs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cs)
UTC = dt.timezone.utc
T0 = dt.datetime(2026, 11, 16, 0, 0, tzinfo=UTC)


def product(usd, unit='Hrs', attrs=None, sku='S'):
    return json.dumps({'product': {'sku': sku, 'attributes': attrs or {}},
                       'terms': {'OnDemand': {'x': {'priceDimensions': {'y': {
                           'unit': unit, 'pricePerUnit': {'USD': str(usd)}}}}}}})


class Pure(unittest.TestCase):
    def test_price_from_list(self):
        self.assertEqual(cs.price_from_list([product(.24)], 'Hrs'), .24)
        with self.assertRaises(ValueError):
            cs.price_from_list([product(.24), product(.3)], 'Hrs')

    def test_time_weighted(self):
        pts = [(T0 - dt.timedelta(hours=1), .06), (T0 + dt.timedelta(hours=1), .10)]
        self.assertAlmostEqual(cs.time_weighted(pts, T0, T0 + dt.timedelta(hours=2)), .08)
        self.assertAlmostEqual(cs.time_weighted(pts[:1], T0, T0 + dt.timedelta(hours=2)), .06)

    def test_hourly_and_ebs(self):
        nodes = [{'role': 'MASTER', 'ec2_per_hour': .24, 'emr_per_hour': .06},
                 {'role': 'CORE', 'ec2_per_hour': .24, 'emr_per_hour': .06},
                 {'role': 'CORE', 'ec2_per_hour': .07, 'emr_per_hour': .06}]
        gb = cs.ebs_gb(nodes, {'ebs': {'core_gb': 200, 'root_gb': 30}})
        self.assertEqual(gb, 490)
        self.assertAlmostEqual(cs.cluster_per_hour(nodes, gb, .0876), .73 + 490 * .0876 / 730)

    def test_summarise(self):
        runs = [{'status': 'completed', 'processing_seconds': s} for s in (3600, 1800, 7200)] + [{'status': 'missing'}]
        r = cs.summarise('x', 1.0, runs, 600, 300)
        self.assertEqual((r['runs'], r['completed'], r['median_processing_seconds']), (4, 3, 3600))
        self.assertAlmostEqual(r['median_per_run_usd'], 1.0)
        self.assertAlmostEqual(r['marking_run_usd'], 4500 / 3600)


class FakeAWS:
    """Just enough of boto3 for main(): one reference series and one Spot series."""
    def __init__(self, runs):
        self.runs = runs

    def Session(self, region_name=None):
        aws = self

        class S:
            def client(self, name, region_name=None):
                return getattr(aws, name)()
        return S()

    def pricing(self):
        def get_products(ServiceCode, Filters, FormatVersion, **kw):
            f = {x['Field']: x['Value'] for x in Filters}
            if f.get('volumeApiName') == 'gp3':
                return {'PriceList': [product(.096, 'GB-Mo')]}
            if ServiceCode == 'ElasticMapReduce':
                return {'PriceList': [product(.06, attrs={'softwareType': 'EMR'}),
                                      product(.5, attrs={'softwareType': 'EMR-other'})]}
            return {'PriceList': [product(.24)]}
        return types.SimpleNamespace(get_products=get_products)

    def ec2(self):
        def history(**kw):
            return {'SpotPriceHistory': [{'Timestamp': T0 - dt.timedelta(hours=1), 'SpotPrice': '0.0700'}]}
        return types.SimpleNamespace(describe_spot_price_history=history)

    def emr(self):
        timeline = {'CreationDateTime': T0, 'ReadyDateTime': T0 + dt.timedelta(minutes=12),
                    'EndDateTime': T0 + dt.timedelta(hours=3)}

        def describe_cluster(ClusterId):
            return {'Cluster': {'InstanceCollectionType': 'INSTANCE_FLEET', 'Status': {'Timeline': timeline},
                                'Ec2InstanceAttributes': {'Ec2AvailabilityZone': 'ap-southeast-2a'}}}

        def list_instances(ClusterId):
            mk = lambda fleet, market, end=None: {
                'InstanceFleetId': fleet, 'InstanceType': 'm5.xlarge', 'Market': market, 'Ec2InstanceId': 'i',
                'Status': {'State': 'TERMINATED', 'Timeline': {'CreationDateTime': T0,
                                                               'EndDateTime': end or timeline['EndDateTime']}}}
            return {'Instances': [mk('f-m', 'ON_DEMAND'), mk('f-c', 'ON_DEMAND'), mk('f-c', 'SPOT'),
                                  mk('f-c', 'SPOT', T0 + dt.timedelta(hours=1))]}   # one Spot node interrupted
        return types.SimpleNamespace(
            describe_cluster=describe_cluster, list_instances=list_instances,
            list_instance_fleets=lambda ClusterId: {'InstanceFleets': [{'Id': 'f-m', 'InstanceFleetType': 'MASTER'},
                                                                        {'Id': 'f-c', 'InstanceFleetType': 'CORE'}]})

    def s3(self):
        runs = self.runs

        class NoSuchKey(Exception):
            pass

        def get_object(Bucket, Key):
            rid = Key.split('/')[2]
            if rid not in runs:
                raise NoSuchKey()
            body = json.dumps({'status': 'completed', 'timing': {'processing_seconds': runs[rid],
                                                                'excluded_seconds': 300}})
            return {'Body': io.BytesIO(body.encode())}
        return types.SimpleNamespace(get_object=get_object, exceptions=types.SimpleNamespace(NoSuchKey=NoSuchKey))


class EndToEnd(unittest.TestCase):
    def test_main_with_fake_aws(self):
        runs = {'r1': 2000, 'r2': 2100, 'r3': 2200, 's1': 2000, 's2': 2050}
        plan = {'region': 'ap-southeast-2', 'location': 'Asia Pacific (Sydney)', 'bucket': 'b',
                'ebs': {'core_gb': 200, 'root_gb': 30},
                'series': [{'name': 'reference', 'label': 'Ref', 'within_brief_spec': True,
                            'runs': ['r1', 'r2', 'r3'], 'cluster_id': None,
                            'nodes': [{'role': 'MASTER', 'type': 'm5.xlarge', 'market': 'ON_DEMAND'},
                                      {'role': 'CORE', 'type': 'm5.xlarge', 'market': 'ON_DEMAND'},
                                      {'role': 'CORE', 'type': 'm5.xlarge', 'market': 'ON_DEMAND'}],
                            'startup_cluster_id': 'j-ref', 'startup_staging_run': 'r1'},
                           {'name': 'spot', 'label': 'Spot', 'within_brief_spec': True,
                            'runs': ['s1', 's2', 's3'], 'cluster_id': 'j-spot'},
                           {'name': 'estimate', 'label': 'Est', 'within_brief_spec': True, 'estimate': True,
                            'note': 'not measured', 'runs': ['r1', 'r2', 'r3'], 'cluster_id': None,
                            'nodes': [{'role': 'MASTER', 'type': 'm5.xlarge', 'market': 'ON_DEMAND'},
                                      {'role': 'CORE', 'type': 'm5.xlarge', 'market': 'ON_DEMAND'},
                                      {'role': 'CORE', 'type': 'm5.xlarge', 'market': 'SPOT'}],
                            'az': 'ap-southeast-2a', 'spot_window': ['2026-11-16T00:00:00Z', '2026-11-16T03:00:00Z'],
                            'startup_cluster_id': 'j-ref', 'startup_staging_run': 'r1'}]}
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, 'plan.json')
            json.dump(plan, open(path, 'w'))
            sys.modules['boto3'] = FakeAWS(runs)
            sys.argv = ['cost_summary.py', '--plan', path, '--out', os.path.join(d, 'out')]
            try:
                with redirect_stdout(io.StringIO()):
                    cs.main()
            finally:
                del sys.modules['boto3']
            report = json.load(open(os.path.join(d, 'out', 'cost-summary.json')))
        ref, spot, est = report['series']
        self.assertTrue(est['estimate'])
        self.assertAlmostEqual(est['cluster_per_hour'], spot['cluster_per_hour'])
        self.assertAlmostEqual(est['median_processing_seconds'], ref['median_processing_seconds'])
        ebs = 490 * .096 / 730
        self.assertAlmostEqual(ref['cluster_per_hour'], 3 * (.24 + .06) + ebs)
        self.assertAlmostEqual(spot['cluster_per_hour'], 2 * (.24 + .06) + (.07 + .06) + ebs)
        self.assertEqual(spot['completed'], 2)
        self.assertEqual(spot['failed_or_missing_runs'], ['s3'])
        self.assertEqual(len(spot['interrupted_or_replaced_nodes']), 1)
        self.assertAlmostEqual(ref['median_processing_seconds'], 2100)
        self.assertAlmostEqual(spot['marking_run_usd'], spot['cluster_per_hour'] * (720 + 300 + 2025) / 3600)
        self.assertLess(spot['per_run_cost_vs_reference'], 0)


if __name__ == '__main__':
    unittest.main()
