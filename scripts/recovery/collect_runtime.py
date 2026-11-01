"""Collect Task 4 application, SQL/job locators, HDFS health and versions."""
import json
import platform
import subprocess
from review_io import arguments, client, now, put_json


def command(argv):
    result=subprocess.run(argv,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    if result.returncode:raise RuntimeError(str(argv)+': '+result.stdout[-4000:])
    return {'argv':argv,'exit_code':result.returncode,'output':result.stdout}


def main():
    args,plan=arguments(__doc__)
    s3=client(plan)
    response=s3.get_object(Bucket=plan['bucket'],Key='evidence/model-review/'+args.run_id+'/retest.json')
    with response['Body'] as body:analysis=json.loads(body.read())
    dev_response=s3.get_object(Bucket=plan['bucket'],Key='evidence/model-review/'+args.run_id+'/develop.json')
    with dev_response['Body'] as body:development=json.loads(body.read())
    app=analysis['application_id']
    report=command(['yarn','application','-status',app])
    fsck=command(['hdfs','fsck','/user/hadoop/quant-kings/model-review/'+args.run_id])
    if 'SUCCEEDED' not in report['output'] or 'HEALTHY' not in fsck['output']:
        raise ValueError('Task 4 application/HDFS health check failed')
    import numpy,nbformat,nbclient
    evidence={'completed_utc':now(),'source_commit':args.source_commit,'application_id':app,
              'application_report':report,'hdfs_fsck':fsck,
              'hdfs_usage':command(['hdfs','dfs','-du','-s','/user/hadoop/quant-kings/model-review/'+args.run_id]),
              'replication':command(['hdfs','getconf','-confKey','dfs.replication']),
              'python_version':platform.python_version(),'numpy_version':numpy.__version__,
              'nbformat_version':nbformat.__version__,'nbclient_version':nbclient.__version__,
              'development_application_report':command(['yarn','application','-status',development['application_id']]),
              'checks':analysis['fresh_reload_checks'],'selection':development['selected_by_2016']}
    put_json(s3,plan,'evidence/model-review/'+args.run_id+'/runtime-evidence.json',evidence)
    print(json.dumps({'application_id':app,'checks':evidence['checks']},indent=2))


if __name__=='__main__':
    main()
