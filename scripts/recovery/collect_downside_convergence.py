"""Collect real YARN/HDFS execution evidence and complete output inventory."""
import json
import subprocess
from convergence_io import arguments
from review_io import client,put_json,now

def command(argv):
    r=subprocess.run(argv,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    if r.returncode:raise RuntimeError(r.stdout[-3000:])
    return {'argv':argv,'output':r.stdout,'exit_code':r.returncode}

def main():
    a,p=arguments(__doc__);s3=client(p);prefix='evidence/downside-convergence/'+a.run_id;reports={}
    for phase in ['develop','retest']:
        with s3.get_object(Bucket=p['bucket'],Key=prefix+'/'+phase+'.json')['Body'] as body:reports[phase]=json.loads(body.read())
    applications=[command(['yarn','application','-status',v['application_id']]) for v in reports.values()]
    root='/user/hadoop/quant-kings/downside-convergence/'+a.run_id
    fsck=command(['hdfs','fsck',root])
    if any('SUCCEEDED' not in v['output'] for v in applications) or 'HEALTHY' not in fsck['output']:raise ValueError('Execution/HDFS check failed')
    put_json(s3,p,prefix+'/runtime-evidence.json',{'completed_utc':now(),'source_commit':a.source_commit,'applications':applications,
        'hdfs_fsck':fsck,'hdfs_usage':command(['hdfs','dfs','-du','-s',root]),'replication':command(['hdfs','getconf','-confKey','dfs.replication']),
        'reload_checks':reports['retest']['reload_checks']})
    output_prefix='outputs/downside-convergence/'+a.run_id+'/';objects=[]
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=p['bucket'],Prefix=output_prefix):
        objects += [{'key':x['Key'],'bytes':x['Size'],'etag':x['ETag']} for x in page.get('Contents',[])]
    put_json(s3,p,prefix+'/artifact-manifest.json',{'complete':True,'objects':objects})

if __name__=='__main__':main()
