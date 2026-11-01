"""Preserve actual Task 3 YARN reports, HDFS health and software versions."""
import platform
import subprocess
from common import arguments, evidence_key, get_json, hdfs_root, put_json, s3_client, utc_now


def command(argv):
    p = subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if p.returncode:
        raise RuntimeError(str(argv) + ': ' + p.stdout[-4000:])
    return {'argv': argv, 'exit_code': p.returncode, 'output': p.stdout}


def main():
    args, plan = arguments(__doc__)
    client = s3_client(plan)
    records = {name: get_json(client, plan, evidence_key(args.run_id) + '/' + name + '.json')
               for name in ['selection', 'evaluation', 'reload-verification', 'notebook-status']}
    applications = [records[n]['application_id'] for n in ['selection', 'evaluation', 'reload-verification']]
    reports = [command(['yarn', 'application', '-status', application]) for application in applications]
    for report in reports:
        if 'SUCCEEDED' not in report['output']:
            raise ValueError('YARN report does not show success')
    import numpy
    import nbclient
    import nbformat
    result = {'completed_utc': utc_now(), 'source_commit': args.source_commit,
              'application_reports': reports,
              'yarn_list': command(['yarn', 'application', '-list', '-appStates', 'ALL']),
              'hdfs_fsck': command(['hdfs', 'fsck', hdfs_root(args.run_id)]),
              'hdfs_usage': command(['hdfs', 'dfs', '-du', '-s', hdfs_root(args.run_id)]),
              'replication': command(['hdfs', 'getconf', '-confKey', 'dfs.replication']),
              'python_version': platform.python_version(), 'numpy_version': numpy.__version__,
              'nbclient_version': nbclient.__version__, 'nbformat_version': nbformat.__version__,
              'checks': {'fresh_reload_passed': records['reload-verification']['passed'],
                         'notebook_completed': records['notebook-status']['status'] == 'completed',
                         'three_distinct_applications': len(set(applications)) == 3}}
    if not all(result['checks'].values()) or 'HEALTHY' not in result['hdfs_fsck']['output']:
        raise ValueError('Final runtime validation failed')
    put_json(client, plan, evidence_key(args.run_id) + '/runtime-evidence.json', result)
    print(str(result), flush=True)


if __name__ == '__main__':
    main()
