"""Collect YARN and HDFS evidence for the bounded development experiment."""
import json
import platform
import subprocess
from review_io import arguments,client,put_json,now


def command(argv):
    r=subprocess.run(argv,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
    if r.returncode:raise RuntimeError(r.stdout[-3000:])
    return {'argv':argv,'output':r.stdout,'exit_code':r.returncode}


def main():
    args,plan=arguments(__doc__);s3=client(plan);prefix='evidence/downside-refinement/'+args.run_id
    reports={}
    for phase in ['develop','retest']:
        r=s3.get_object(Bucket=plan['bucket'],Key=prefix+'/'+phase+'.json')
        with r['Body'] as body:reports[phase]=json.loads(body.read())
    applications=[command(['yarn','application','-status',r['application_id']]) for r in reports.values()]
    root='/user/hadoop/quant-kings/downside-refinement/'+args.run_id
    fsck=command(['hdfs','fsck',root])
    if any('SUCCEEDED' not in a['output'] for a in applications) or 'HEALTHY' not in fsck['output']:raise ValueError('Application/HDFS check failed')
    record={'completed_utc':now(),'source_commit':args.source_commit,'python_version':platform.python_version(),
        'applications':applications,'hdfs_fsck':fsck,'hdfs_usage':command(['hdfs','dfs','-du','-s',root]),
        'replication':command(['hdfs','getconf','-confKey','dfs.replication']),
        'reload_checks':reports['retest']['reload_checks'],'test_2017_evaluated':False}
    put_json(s3,plan,prefix+'/runtime-evidence.json',record)
    print(json.dumps({'status':'completed','reloads':len(record['reload_checks'])}))


if __name__=='__main__':main()
