"""Read-only EMR execution evidence collector; no financial transformations."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import re
import subprocess
import urllib.request
import xml.etree.ElementTree as ET
import boto3

def command(argv):
    r=subprocess.run(argv,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
    return {'argv':argv,'exit_code':r.returncode,'output':r.stdout}
def main():
    ap=argparse.ArgumentParser()
    ap.add_argument('--prefix',required=True)
    args=ap.parse_args()
    bucket='quant-kings-corpus-043472819396-ap-southeast-2-an'
    home=Path('/home/hadoop/quant-kings-task2')
    ids={'stage-20261031-v1':'s-07555231NL1Y4KK4QFN2','dev-20261031-v1':'s-08727573AUS6YHLYCCBT','full-20261031-v1':'s-03476403NYD3DKF5XF3D'}
    evidence={'completed_utc':datetime.now(timezone.utc).isoformat(),'runs':{},'settings':{}}
    for run_id,step_id in ids.items():
        source=Path('/mnt/var/log/hadoop/steps')/step_id/'syslog'
        text=source.read_text(errors='replace') if source.exists() else ''
        hive=home/('logs-'+run_id)/'hive-tez.log'
        if hive.exists():text+='\n'+hive.read_text(errors='replace')
        spark=home/('logs-'+run_id)/'pyspark-features.log'
        if spark.exists():text+='\n'+spark.read_text(errors='replace')
        evidence['runs'][run_id]={'step_id':step_id,'mapreduce_job_ids':sorted(set(re.findall(r'job_\d+_\d+',text))),'application_ids':sorted(set(re.findall(r'application_\d+_\d+',text))),'hive_query_ids':sorted(set(re.findall(r'Query ID\s*=\s*([A-Za-z0-9_-]+)',text)))}
    for name,port,endpoint in [('yarn',8088,'/ws/v1/cluster/apps'),('mapreduce_history',19888,'/ws/v1/history/mapreduce/jobs')]:
        try:
            with urllib.request.urlopen('http://localhost:'+str(port)+endpoint+'?user.name=hadoop',timeout=20) as response:
                evidence[name]=json.load(response)
        except Exception as error:
            evidence[name]={'error':str(error)}
    names={'dfs.replication','mapreduce.framework.name','yarn.nodemanager.resource.memory-mb','yarn.nodemanager.resource.cpu-vcores','yarn.scheduler.maximum-allocation-mb','hive.execution.engine','hive.metastore.uris'}
    for component,file in [('hadoop','hdfs-site.xml'),('hadoop','mapred-site.xml'),('hadoop','yarn-site.xml'),('hive','hive-site.xml')]:
        path=Path('/etc')/component/'conf'/file
        if path.exists():
            for prop in ET.parse(path).getroot().findall('property'):
                if prop.findtext('name') in names:evidence['settings'][prop.findtext('name')]=prop.findtext('value')
    evidence['yarn_applications']=command(['yarn','application','-list','-appStates','ALL'])
    evidence['raw_fsck']=command(['hdfs','fsck','/user/hadoop/quant-kings/raw'])
    evidence['prepared_fsck']=command(['hdfs','fsck','/user/hadoop/quant-kings/task2/full-20261031-v1'])
    client=boto3.client('s3',region_name='ap-southeast-2')
    client.put_object(Bucket=bucket,Key=args.prefix+'/execution-evidence.json',Body=json.dumps(evidence,indent=2).encode(),ContentType='application/json')
    print(json.dumps({'runs':evidence['runs'],'settings':evidence['settings'],'raw_fsck_healthy':'Status: HEALTHY' in evidence['raw_fsck']['output'],'prepared_fsck_healthy':'Status: HEALTHY' in evidence['prepared_fsck']['output']},indent=2))

if __name__=='__main__':main()
