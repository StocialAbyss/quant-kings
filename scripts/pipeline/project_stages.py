"""Stages of the combined Quant Kings pipeline on one EMR cluster.

The combined notebook (`notebooks/QuantKings_Combined_Pipeline.ipynb`) calls one method per cell:

  stage_raw -> start_processing -> streaming -> hive_events -> spark_features -> downside_train
  -> downside_reload -> downside_significance -> task3b_prepare -> task3b_train -> task3b_evaluate -> hive_task3b
  -> task4_analytics -> task4_report -> reproduction -> export -> finish

Each command runs under `/usr/bin/time -v`; its log, exit code and wall time are recorded and the
state is saved locally and to S3 after every stage. Staging (restoring the selected originals into
HDFS) is timed separately and excluded from processing time, as the Q&A allows. Processing time is the
sum of the processing stages; wall time runs from `start_processing` to the end of `export`.
A background sampler records YARN node memory/vcores (ResourceManager REST API) and primary-host
memory every 10 seconds. Nothing here creates or deletes AWS resources.
"""
from datetime import datetime, timezone
import glob
import json
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

REPO = Path(__file__).resolve().parents[2]
BUCKET = os.environ.get('QK_BUCKET', '')
REGION = os.environ.get('QK_REGION', 'ap-southeast-2')
RAW_ROOT = '/user/hadoop/quant-kings/raw'
RAW_FILES = 1045
# dev and full are the assessed profiles; quarter and half exist only for the Streaming scaling series
# (scripts/pipeline/scaling_runs.sh). Each takes the first N of the 731 sorted archives.
PROFILES = {'dev': 42, 'quarter': 183, 'half': 365, 'full': 731}
DEFAULT_RESOURCES = {'num_executors': 2, 'executor_cores': 2, 'executor_memory': '6g',
                     'shuffle_partitions': 32, 'streaming_map_limit': 4}
PROCESSING_STAGES = ['streaming', 'hive_events', 'spark_features', 'downside_train', 'downside_reload',
                     'downside_significance', 'task3b_prepare', 'task3b_train', 'task3b_evaluate', 'hive_task3b', 'task4_analytics',
                     'task4_report', 'export']
RECORDED = {'downside_test': 'evidence/downside-test/downside-test-20261108/test.json',
            'task2_preparation': REPO / 'evidence' / 'task2' / 'preparation-summary-20261031.json'}
# Repository-relative directory holding the committed Task 3B reference records:
# combined-full-01, the first run after the GBT determinism fix.
DEFAULT_TASK3B_REFERENCE = 'evidence/project/combined-full-01/task3b'
RECOVERY = REPO / 'scripts' / 'recovery'
DOWNSIDE_PY_FILES = [RECOVERY / n for n in ['downside_features.py', 'downside_metrics.py', 'downside_refinement.py',
                                            'downside_sparse.py', 'metrics.py', 'review_io.py', 'run_downside_test.py',
                                            'downside_test_rules.py']]


def utc():
    return datetime.now(timezone.utc).isoformat()


def validate_run(run_id, profile, resources):
    if not re.fullmatch(r'[a-z0-9][a-z0-9-]{2,40}', run_id):
        raise ValueError('Run ID: 3-41 lowercase letters, digits and hyphens')
    if profile not in PROFILES:
        raise ValueError('Profile must be one of ' + str(sorted(PROFILES)))
    unknown = set(resources) - set(DEFAULT_RESOURCES)
    if unknown:
        raise ValueError('Unknown resource settings: ' + str(sorted(unknown)))
    merged = dict(DEFAULT_RESOURCES, **resources)
    if not re.fullmatch(r'\d+[gm]', str(merged['executor_memory'])):
        raise ValueError('executor_memory like 6g or 4096m')
    for k in ['num_executors', 'executor_cores', 'shuffle_partitions', 'streaming_map_limit']:
        if int(merged[k]) < 1:
            raise ValueError(k + ' must be positive')
    return merged


def spark_argv(script, args, resources, py_files=()):
    """Pure: the spark-submit command used for every Spark stage."""
    argv = ['spark-submit', '--master', 'yarn', '--deploy-mode', 'client',
            '--num-executors', str(resources['num_executors']), '--executor-cores', str(resources['executor_cores']),
            '--executor-memory', str(resources['executor_memory']), '--conf', 'spark.dynamicAllocation.enabled=false']
    if py_files:
        argv += ['--py-files', ','.join(str(p) for p in py_files)]
    return argv + [str(script)] + [str(a) for a in args]


def streaming_argv(jar, run_id, task2_root, map_limit):
    """Pure: identical Hadoop Streaming settings to scripts/task2/run_pipeline.py except the map limit."""
    return ['hadoop', 'jar', jar,
            '-D', 'mapreduce.job.name=QuantKings-Combined-' + run_id,
            '-D', 'mapreduce.input.lineinputformat.linespermap=10',
            '-D', 'mapreduce.job.running.map.limit=' + str(map_limit),
            '-D', 'mapreduce.map.memory.mb=2048', '-D', 'mapreduce.map.java.opts=-Xmx512m',
            '-D', 'mapreduce.reduce.memory.mb=2048', '-D', 'mapreduce.reduce.java.opts=-Xmx512m',
            '-D', 'mapreduce.job.reduces=1', '-D', 'mapreduce.output.textoutputformat.separator=',
            '-files', str(REPO / 'scripts' / 'task2' / 'gdelt_stream.py'),
            '-inputformat', 'org.apache.hadoop.mapred.lib.NLineInputFormat',
            '-input', task2_root + '/archives.txt', '-output', task2_root + '/streaming',
            '-mapper', 'python3 gdelt_stream.py mapper', '-reducer', 'python3 gdelt_stream.py reducer']


def summarize_stages(stages):
    """Pure: processing total and per-stage table from recorded stages."""
    timed = [s for s in stages if s['name'] in PROCESSING_STAGES]
    return {'processing_seconds': sum(s['seconds'] for s in timed),
            'excluded_seconds': sum(s['seconds'] for s in stages if s['name'] not in PROCESSING_STAGES),
            'stages': [{'name': s['name'], 'seconds': round(s['seconds'], 2), 'processing': s['name'] in PROCESSING_STAGES,
                        'max_rss_kb': s.get('max_rss_kb')} for s in stages]}


def compare_task3b(new_selection, old_selection, new_eval, old_eval, tol=1e-9):
    """Pure: does this run reproduce the recorded Task 3B selection and results?"""
    out = {'same_selected': new_selection['selected'] == old_selection['selected'],
           'same_validation_order': new_selection['validation_order'] == old_selection['validation_order'], 'differences': []}
    for i, m in old_selection['validation_metrics'].items():
        for k in ['mean_weekly_ic', 'mean_weekly_spread', 'mean_weekly_half_accuracy']:
            a, b = new_selection['validation_metrics'][i][k], m[k]
            if (a is None) != (b is None) or (a is not None and abs(a - b) > tol):
                out['differences'].append(['validation', i, k, a, b])
    if new_eval is not None and old_eval is not None:
        for i, c in old_eval['test_2017']['permutation']['candidates'].items():
            for k in ['ic', 'spread', 'half_accuracy']:
                a, b = new_eval['test_2017']['permutation']['candidates'][i][k]['observed'], c[k]['observed']
                if abs(a - b) > tol:
                    out['differences'].append(['test_2017', i, k, a, b])
    out['reproduced'] = out['same_selected'] and out['same_validation_order'] and not out['differences']
    return out


def _gib(value):
    return None if value is None else round(value / 2 ** 30, 2)


def disk_summary(samples):
    """Pure: per-datanode peak DFS/non-DFS use and minimum remaining space across samples (GiB)."""
    out = {}
    for p in samples:
        for d in p.get('datanodes', []):
            o = out.setdefault(d['host'], {'capacity': d['capacity'], 'peak_dfs_used': 0, 'peak_non_dfs_used': 0,
                                           'peak_total_used': 0, 'min_remaining': None})
            dfs, other = d['dfs_used'] or 0, d['non_dfs_used'] or 0
            o['peak_dfs_used'] = max(o['peak_dfs_used'], dfs)
            o['peak_non_dfs_used'] = max(o['peak_non_dfs_used'], other)
            o['peak_total_used'] = max(o['peak_total_used'], dfs + other)
            if d['remaining'] is not None:
                o['min_remaining'] = d['remaining'] if o['min_remaining'] is None else min(o['min_remaining'], d['remaining'])
    return {h: {k: _gib(v) for k, v in o.items()} for h, o in sorted(out.items())}


class Sampler(threading.Thread):
    def __init__(self, interval=10):
        super().__init__(daemon=True)
        self.interval, self.samples, self.stop_event = interval, [], threading.Event()
        self.rm = 'http://' + socket.getfqdn() + ':8088/ws/v1/cluster/nodes'
        # NameNode JMX: per-datanode DFS used, non-DFS used (YARN local dirs, shuffle and logs share
        # the core data volume) and remaining bytes. No HDFS superuser rights needed, unlike dfsadmin.
        self.nn = 'http://' + socket.getfqdn() + ':9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo'

    def run(self):
        while not self.stop_event.is_set():
            point = {'utc': utc()}
            try:
                with urllib.request.urlopen(self.rm, timeout=5) as resp:
                    nodes = json.loads(resp.read())['nodes']['node']
                point['nodes'] = [{'host': n['nodeHostName'], 'used_mb': n.get('usedMemoryMB'),
                                   'available_mb': n.get('availMemoryMB'), 'used_vcores': n.get('usedVirtualCores')} for n in nodes]
            except Exception as e:  # sampling must never break the pipeline
                point['rm_error'] = type(e).__name__
            try:
                with urllib.request.urlopen(self.nn, timeout=5) as resp:
                    live = json.loads(json.loads(resp.read())['beans'][0]['LiveNodes'])
                point['datanodes'] = [{'host': h.split(':')[0], 'capacity': d.get('capacity'), 'dfs_used': d.get('usedSpace'),
                                       'non_dfs_used': d.get('nonDfsUsedSpace'), 'remaining': d.get('remaining')}
                                      for h, d in live.items()]
            except Exception as e:
                point['nn_error'] = type(e).__name__
            try:
                usage = shutil.disk_usage('/mnt')
                point['primary_mnt_used'], point['primary_mnt_free'] = usage.used, usage.free
            except Exception as e:
                point['disk_error'] = type(e).__name__
            try:
                mem = {k: int(v.split()[0]) for k, v in (l.split(':', 1) for l in Path('/proc/meminfo').read_text().splitlines())}
                point['primary_used_mb'] = (mem['MemTotal'] - mem['MemAvailable']) // 1024
            except Exception as e:
                point['meminfo_error'] = type(e).__name__
            self.samples.append(point)
            self.stop_event.wait(self.interval)

    def summary(self):
        peaks = {}
        for p in self.samples:
            for n in p.get('nodes', []):
                peaks[n['host']] = max(peaks.get(n['host'], 0), n['used_mb'] or 0)
        used = [p['primary_used_mb'] for p in self.samples if 'primary_used_mb' in p]
        return {'interval_seconds': self.interval, 'samples': len(self.samples), 'yarn_peak_used_mb_by_node': peaks,
                'primary_host_peak_used_mb': max(used) if used else None,
                'datanode_disk_gib': disk_summary(self.samples),
                'primary_mnt_peak_used_gib': _gib(max((p['primary_mnt_used'] for p in self.samples if 'primary_mnt_used' in p),
                                                      default=None)),
                'primary_mnt_min_free_gib': _gib(min((p['primary_mnt_free'] for p in self.samples if 'primary_mnt_free' in p),
                                                     default=None)),
                'scope': 'YARN container allocations, primary host memory, per-datanode disk (NameNode JMX) and primary '
                         '/mnt usage, sampled; peaks and minima are bounds between samples.'}


class Run:
    def __init__(self, run_id, profile, source_commit, resources=None, work=None, task3b_reference=DEFAULT_TASK3B_REFERENCE):
        import boto3
        from portable_inputs import require_bucket, check_reference_files
        require_bucket(BUCKET)
        check_reference_files(REPO, task3b_reference)
        self.task3b_reference = task3b_reference.rstrip('/')
        self.resources = validate_run(run_id, profile, resources or {})
        self.run_id, self.profile, self.source_commit = run_id, profile, source_commit
        self.archive_limit = PROFILES[profile]
        self.root = '/user/hadoop/quant-kings/project/' + run_id
        self.task2_root = self.root + '/task2'
        self.reference_model = self.root + '/reference/S0_risk_only'
        self.database = 'qk_' + run_id.replace('-', '_')
        self.work = Path(work or (REPO / 'runs' / run_id))
        self.logs, self.evidence = self.work / 'logs', self.work / 'evidence'
        self.logs.mkdir(parents=True, exist_ok=True)
        self.evidence.mkdir(parents=True, exist_ok=True)
        self.prefix = 'evidence/project/' + run_id
        self.s3 = boto3.client('s3', region_name=REGION)
        self.sampler, self.processing_started = None, None
        self.state = {'run_id': run_id, 'profile': profile, 'archive_limit': self.archive_limit,
                      'source_commit': source_commit, 'bucket': BUCKET, 'region': REGION, 'resources': self.resources, 'hdfs_root': self.root,
                      'hive_database': self.database, 'task3b_reference': self.task3b_reference,
                      'started_utc': utc(), 'stages': [], 'status': 'running'}
        self.save()

    # ---- infrastructure -------------------------------------------------
    def save(self):
        (self.evidence / 'run.json').write_text(json.dumps(self.state, indent=2, default=str))
        self.s3.put_object(Bucket=BUCKET, Key=self.prefix + '/run.json', ContentType='application/json',
                           Body=json.dumps(self.state, indent=2, default=str).encode(), ServerSideEncryption='AES256')

    def command(self, name, argv):
        print('START', name, flush=True)
        log = self.logs / (name + '.log')
        started, tick = utc(), time.monotonic()
        with log.open('w') as out:
            out.write('$ ' + ' '.join(argv) + '\n')
            out.flush()
            proc = subprocess.run(['/usr/bin/time', '-v', *argv], stdout=out, stderr=subprocess.STDOUT, cwd=str(REPO))
        text = log.read_text(errors='replace')
        rss = re.findall(r'Maximum resident set size \(kbytes\): (\d+)', text)
        stage = {'name': name, 'started_utc': started, 'completed_utc': utc(), 'seconds': time.monotonic() - tick,
                 'exit_code': proc.returncode, 'max_rss_kb': int(rss[-1]) if rss else None}
        self.state['stages'].append(stage)
        self.s3.upload_file(str(log), BUCKET, self.prefix + '/logs/' + log.name, ExtraArgs={'ServerSideEncryption': 'AES256'})
        self.save()
        print(json.dumps(stage), flush=True)
        if proc.returncode:
            self.state['status'] = 'failed at ' + name
            self.save()
            raise RuntimeError(name + ' failed; last log lines:\n' + text[-4000:])
        return text

    def hdfs(self, *args):
        return subprocess.check_output(['hdfs', 'dfs', *args], text=True)

    def spark(self, name, script, args, py_files=()):
        return self.command(name, spark_argv(script, args, self.resources, py_files))

    # ---- stages ---------------------------------------------------------
    def environment(self):
        def out(argv):
            try:
                return subprocess.run(argv, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=120).stdout[-3000:]
            except Exception as e:
                return type(e).__name__
        env = {'python': sys.version, 'host': socket.getfqdn(),
               'spark': out(['spark-submit', '--version']), 'hadoop': out(['hadoop', 'version']),
               'hive': out(['hive', '--version']), 'yarn_nodes': out(['yarn', 'node', '-list']),
               'hdfs_report': out(['hdfs', 'dfsadmin', '-report'])[:3000],
               'numpy': out([sys.executable, '-c', 'import numpy; print(numpy.__version__)']).strip()}
        for path in ['/mnt/var/lib/info/extraInstanceData.json', '/mnt/var/lib/info/job-flow.json']:
            if Path(path).exists():
                env[Path(path).name] = Path(path).read_text()[:3000]
        self.state['environment'] = env
        self.save()
        return env

    def stage_raw(self):
        """Restore the 1,045 selected originals into HDFS (excluded from processing time)."""
        sys.path.insert(0, str(REPO / 'scripts' / 'task2'))
        import run_pipeline
        tick = time.monotonic()
        run_pipeline.BUCKET = BUCKET
        staging = run_pipeline.restore(self.s3, self.command)
        self.hdfs('-mkdir', '-p', self.root + '/reference')
        self.command('stage-reference-model', ['hdfs', 'dfs', '-put',
                     str(REPO / 'models' / 'downside' / 'S0_risk_only'), self.root + '/reference'])
        summary = self.evidence / 'integrity-summary.json'
        self.spark('verify_staged', REPO / 'scripts' / 'task2' / 'verify_staged.py', ['--summary', summary])
        staging['integrity'] = json.loads(summary.read_text()) if summary.exists() else None
        staging['seconds_including_integrity'] = time.monotonic() - tick
        self.state['staging'] = staging
        self.save()
        return staging

    def start_processing(self):
        self.hdfs('-mkdir', '-p', self.task2_root)
        self.sampler = Sampler()
        self.sampler.start()
        self.processing_started = time.monotonic()
        self.state['processing_started_utc'] = utc()
        self.save()

    def streaming(self):
        listing = sorted(p.split()[-1] for p in self.hdfs('-ls', RAW_ROOT + '/gdelt/archives/*.zip').splitlines()
                         if p.startswith('-'))
        if len(listing) != 731:
            raise ValueError('All 731 selected GDELT archives must be staged first')
        selected = listing[:self.archive_limit]
        with tempfile.NamedTemporaryFile(mode='w') as handle:
            handle.write('\n'.join(selected) + '\n')
            handle.flush()
            self.hdfs('-put', '-f', handle.name, self.task2_root + '/archives.txt')
        jars = glob.glob('/usr/lib/hadoop-mapreduce/hadoop-streaming*.jar') + glob.glob('/usr/lib/hadoop/hadoop-streaming*.jar')
        if not jars:
            raise FileNotFoundError('Hadoop Streaming JAR not found')
        self.state['streaming_input_archives'] = len(selected)
        return self.command('streaming', streaming_argv(jars[0], self.run_id, self.task2_root,
                                                        self.resources['streaming_map_limit']))

    def hive_events(self):
        return self.command('hive_events', ['hive', '--hivevar', 'database=' + self.database, '--hivevar',
                                            'run_root=' + self.task2_root, '-f', str(REPO / 'sql' / '02_task2_events.sql')])

    def spark_features(self):
        summary = self.evidence / 'preparation-summary.json'
        self.spark('spark_features', REPO / 'scripts' / 'task2' / 'prepare_features.py',
                   ['--root', self.task2_root, '--database', self.database, '--config', REPO / 'config' / 'project.json',
                    '--expected-archives', self.archive_limit, '--summary', summary])
        self.state['preparation'] = json.loads(summary.read_text())
        self.save()
        return {k: self.state['preparation'][k] for k in ['study_a', 'checks']}

    def _downside(self, phase):
        self.spark('downside_' + phase, REPO / 'scripts' / 'pipeline' / 'run_downside_pipeline.py',
                   ['--phase', phase, '--task2-root', self.task2_root, '--output-root', self.root + '/downside',
                    '--plan', REPO / 'config' / 'downside-test-plan.json', '--recorded-test', REPO / RECORDED['downside_test'],
                    '--reference-model', self.reference_model,
                    '--reference-summary', REPO / 'evidence/project/final-full-ref-2/downside-train.json',
                    '--evidence-dir', self.evidence, '--shuffle-partitions', 8], DOWNSIDE_PY_FILES)
        return json.loads((self.evidence / ('downside-' + phase + '.json')).read_text())

    def downside_train(self):
        r = self._downside('train')
        return {'reproduction_from_raw': r['reproduction_from_raw'], 'refit_equivalent': r['refit_vs_frozen']['equivalent'],
                'matches_recorded_test': r['matches_recorded_test']['all_equal'], 'assessment': r['assessment']}

    def downside_reload(self):
        return self._downside('reload')['reload']

    def downside_significance(self):
        """Permutation tests on saved scores; included in current processing time."""
        out = self.evidence / 'downside-significance.json'
        self.spark('downside_significance', REPO / 'scripts' / 'pipeline' / 'downside_significance.py',
                   ['--downside-root', self.root + '/downside', '--recorded', self.evidence / 'downside-train.json',
                    '--out', out])
        r = json.loads(out.read_text())
        self.state['downside_significance'] = {y: {'model_p': v['model_vs_chance']['p_value'],
                                                   'baseline_p': v['baseline_vs_chance']['p_value'],
                                                   'paired_p': v['model_minus_baseline']['p_value_two_sided']}
                                               for y, v in r['years'].items()}
        self.save()
        return self.state['downside_significance']

    def _task3b(self, name, script, args):
        plan = REPO / 'config' / 'task3b-peer-plan.json'
        return self.spark(name, REPO / 'scripts' / 'task3b' / script, list(args) + ['--plan', plan],
                          [REPO / 'scripts' / 'task3b' / 'peer_common.py'])

    def task3b_prepare(self):
        self._task3b('task3b_prepare', 'peer_prepare.py', ['--task2-root', self.task2_root, '--output-root',
                                                           self.root + '/task3b', '--summary', self.evidence / 'task3b' / 'prepare.json'])
        return json.loads((self.evidence / 'task3b' / 'prepare.json').read_text())['checks']

    def task3b_train(self):
        self._task3b('task3b_train', 'peer_train.py', ['--output-root', self.root + '/task3b', '--evidence-dir',
                                                       self.evidence / 'task3b', '--run-id', self.run_id,
                                                       '--source-commit', self.source_commit])
        s = json.loads((self.evidence / 'task3b' / 'selection.json').read_text())
        return {'selected': s['selected'], 'best_learned': s['best_learned'], 'order': s['validation_order']}

    def task3b_evaluate(self):
        self._task3b('task3b_evaluate', 'peer_evaluate.py', ['--output-root', self.root + '/task3b', '--evidence-dir',
                                                             self.evidence / 'task3b'])
        e = json.loads((self.evidence / 'task3b' / 'evaluation.json').read_text())
        return {'reload': {k: v['passed'] for k, v in e['reload'].items()},
                'test_2017_selected': e['test_2017']['permutation']['candidates'][e['selected']]['ic']}

    def hive_task3b(self):
        selected = json.loads((self.evidence / 'task3b' / 'selection.json').read_text())['selected']
        return self.command('hive_task3b', ['hive', '--hivevar', 'database=' + self.database, '--hivevar',
                                            'root=' + self.root + '/task3b', '--hivevar', 'selected=' + selected,
                                            '-f', str(REPO / 'sql' / '04_task3b_peers.sql')])[-3000:]

    def task4_analytics(self):
        """Hive on Tez: Task 4's three business questions over this run's downside outputs."""
        out = self.root + '/task4'
        text = self.command('task4_analytics', ['hive', '--hivevar', 'database=' + self.database,
                                                '--hivevar', 'downside=' + self.root + '/downside', '--hivevar', 'out=' + out,
                                                '-f', str(REPO / 'sql' / '05_task4_downside.sql')])
        folder = self.evidence / 'task4'
        folder.mkdir(parents=True, exist_ok=True)
        for name in ['summary', 'cuts']:
            target = folder / (name + '.csv')
            target.unlink(missing_ok=True)
            subprocess.check_call(['hdfs', 'dfs', '-getmerge', out + '/' + name, str(target)])
        return [line for line in text.splitlines() if line.startswith('T4_')]

    def task4_report(self):
        """Reconcile the Hive summary with the downside evaluation, state findings, draw the charts."""
        folder = self.evidence / 'task4'
        self.command('task4_report', [sys.executable, str(REPO / 'scripts' / 'task4' / 'downside_report.py'),
                                      '--summary', str(folder / 'summary.csv'), '--cuts', str(folder / 'cuts.csv'),
                                      '--downside-train', str(self.evidence / 'downside-train.json'),
                                      '--out-dir', str(folder)])
        r = json.loads((folder / 'task4-analytics.json').read_text())
        self.state['task4'] = {'reconciled': r['reconciliation_with_downside_train']['all_match'],
                               'figures': r['figures'], 'findings': r['findings']}
        self.save()
        return self.state['task4']

    def _recorded(self, key):
        from portable_inputs import repository_path
        return json.loads(repository_path(REPO, key).read_text())

    def reproduction(self):
        out = {}
        old = json.loads(Path(RECORDED['task2_preparation']).read_text())
        new = self.state['preparation']
        out['task2'] = {'checks_all_true': all(new['checks'].values()),
                        'study_a_matches_recorded': new['study_a'] == old['study_a'],
                        'note': 'Recorded counts come from the full 31 October run; a reduced profile changes GDELT coverage only.'}
        d = json.loads((self.evidence / 'downside-train.json').read_text())
        out['downside'] = {'rebuilt_counts_match_recorded': d['reproduction_from_raw']['counts_match_recorded'],
                           'refit_equivalent_to_frozen': d['refit_vs_frozen']['equivalent'],
                           'metrics_match_recorded_2017_test': d['matches_recorded_test']['all_equal']}
        t4 = json.loads((self.evidence / 'task4' / 'task4-analytics.json').read_text())
        out['task4'] = {'hive_counts_match_spark_evaluation': t4['reconciliation_with_downside_train']['all_match']}
        new_sel = json.loads((self.evidence / 'task3b' / 'selection.json').read_text())
        new_eval = json.loads((self.evidence / 'task3b' / 'evaluation.json').read_text())
        out['task3b'] = compare_task3b(new_sel, self._recorded(self.task3b_reference + '/selection.json'), new_eval,
                                       self._recorded(self.task3b_reference + '/evaluation.json'))
        out['task3b']['reference'] = self.task3b_reference
        out['scope'] = {'mode': 'portable', 'historical_row_comparison_performed': False,
                        'note': 'Rebuilt counts, leakage checks, submitted-model equivalence and all recorded metrics are checked. Historical per-row prepared-table equality remains evidence from the dated original runs.'}
        passed = (all(out['task2'][k] for k in ['checks_all_true', 'study_a_matches_recorded'])
                  and all(out['downside'].values()) and all(out['task4'].values()) and out['task3b']['reproduced'])
        # Study A is price-only and must agree even for reduced GDELT profiles.
        out['passed'] = passed
        self.state['reproduction'] = out
        (self.evidence / 'reproduction.json').write_text(json.dumps(out, indent=2, default=str))
        self.save()
        if not passed:
            raise ValueError('Reproduction checks failed; see reproduction.json')
        return out

    def export(self):
        return self.command('export', ['s3-dist-cp', '--src', 'hdfs://' + self.root,
                                       '--dest', 's3://' + BUCKET + '/outputs/project/' + self.run_id])[-1500:]

    def finish(self):
        if self.sampler:
            self.sampler.stop_event.set()
            self.sampler.join(timeout=30)
            (self.evidence / 'resources.json').write_text(json.dumps({'summary': self.sampler.summary(),
                                                                       'samples': self.sampler.samples}, default=str))
            self.state['resources_observed'] = self.sampler.summary()
        if self.processing_started is not None:
            self.state['wall_seconds_from_processing_start'] = time.monotonic() - self.processing_started
        self.state['timing'] = summarize_stages(self.state['stages'])
        self.state['timing']['processing_stage_seconds'] = self.state['timing']['processing_seconds']
        self.state['timing']['end_to_end_seconds'] = self.state.get('wall_seconds_from_processing_start')
        if self.processing_started is not None:
            self.state['timing']['processing_seconds'] = self.state['wall_seconds_from_processing_start']
        self.state['timing']['policy'] = 'Current source: all processing stages including significance; end-to-end wall includes orchestration and checks. Only staging/setup excluded.'
        text = '\n'.join(p.read_text(errors='replace') for p in self.logs.glob('*.log'))
        self.state['mapreduce_job_ids'] = sorted(set(re.findall(r'job_\d+_\d+', text)))
        self.state['application_ids'] = sorted(set(re.findall(r'application_\d+_\d+', text)))
        self.state['hive_query_ids'] = sorted(set(re.findall(r'hive_\d+_[A-Za-z0-9_-]+', text)))
        try:
            self.state['hdfs_usage'] = self.hdfs('-du', '-s', '-h', self.root).strip()
        except subprocess.CalledProcessError:
            self.state['hdfs_usage'] = None
        self.state['status'] = 'completed'
        self.state['completed_utc'] = utc()
        self.save()
        for path in sorted(self.evidence.rglob('*')):
            if path.is_file():
                self.s3.upload_file(str(path), BUCKET, self.prefix + '/' + path.relative_to(self.evidence).as_posix(),
                                    ExtraArgs={'ServerSideEncryption': 'AES256'})
        return self.state['timing']

