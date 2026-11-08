"""Reconcile final model, quote-audit and policy artifacts with all Spark apps."""
import json
import platform
from review_io import arguments,client,put_json,now
from collect_downside_actions import command


def main():
    a,p=arguments(__doc__);s3=client(p);prefix='evidence/downside-actions/'+a.run_id
    reports={}
    for name in ['develop','retest','quote-diagnosis','delayed-quote-audit','policy-supplement']:
        with s3.get_object(Bucket=p['bucket'],Key=prefix+'/'+name+'.json')['Body'] as body:reports[name]=json.loads(body.read())
    applications=[command(['yarn','application','-status',r['application_id']]) for r in reports.values()]
    root='/user/hadoop/quant-kings/downside-actions/'+a.run_id
    fsck=command(['hdfs','fsck',root])
    if any('Final-State : SUCCEEDED' not in r['output'] for r in applications) or 'Status: HEALTHY' not in fsck['output']:raise ValueError('Application/HDFS failed')
    runtime={'completed_utc':now(),'source_commit':reports['develop']['source_commit'],'policy_source_commit':a.source_commit,
        'python_version':platform.python_version(),'applications':applications,'hdfs_fsck':fsck,
        'hdfs_usage':command(['hdfs','dfs','-du','-s',root]),'replication':command(['hdfs','getconf','-confKey','dfs.replication']),
        'reload_checks':reports['retest']['reload_checks'],'test_2017_evaluated':False}
    put_json(s3,p,prefix+'/runtime-evidence.json',runtime)
    objects=[]
    output='outputs/downside-actions/'+a.run_id+'/'
    for page in s3.get_paginator('list_objects_v2').paginate(Bucket=p['bucket'],Prefix=output):
        objects += [{'key':x['Key'],'bytes':x['Size'],'etag':x['ETag']} for x in page.get('Contents',[])]
    put_json(s3,p,prefix+'/artifact-manifest.json',{'bucket':p['bucket'],'prefix':output,'complete':True,'objects':objects})
    print(json.dumps({'applications':len(applications),'artifact_files':len(objects)}))


if __name__=='__main__':main()
