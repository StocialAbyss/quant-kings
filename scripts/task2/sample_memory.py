"""Bounded host-memory sampling; no application arguments or secrets recorded."""
from pathlib import Path
from datetime import datetime,timezone
import csv,io,json,subprocess,time,socket
import boto3
home=Path('/home/hadoop/quant-kings-task2')
home.mkdir(exist_ok=True)
client=boto3.client('s3',region_name='ap-southeast-2')
node=socket.gethostname()
points=[]
def save():
    body={'node':node,'interval_seconds':5,'scope':'Host memory; Java/Python RSS sums can double-count shared pages. Sampled maxima are lower bounds between samples.','samples':points}
    client.put_object(Bucket='quant-kings-corpus-043472819396-ap-southeast-2-an',Key='evidence/task2/resource-sampling-20261031/'+node+'.json',Body=json.dumps(body).encode(),ContentType='application/json')
try:
    for i in range(1080):
        if (home/'memory-stop').exists():break
        mem={}
        for line in Path('/proc/meminfo').read_text().splitlines():
            k,v=line.split(':',1);mem[k]=int(v.strip().split()[0])
        proc=subprocess.check_output(['ps','-eo','rss=,comm='],text=True)
        java=python=0
        for line in proc.splitlines():
            parts=line.split(None,1)
            if len(parts)!=2:continue
            if parts[1]=='java':java+=int(parts[0])
            if parts[1].startswith('python'):python+=int(parts[0])
        points.append({'utc':datetime.now(timezone.utc).isoformat(),'total_kib':mem['MemTotal'],'available_kib':mem['MemAvailable'],'used_kib':mem['MemTotal']-mem['MemAvailable'],'java_rss_sum_kib':java,'python_rss_sum_kib':python})
        if i%12==0:save()
        time.sleep(5)
finally:save()
