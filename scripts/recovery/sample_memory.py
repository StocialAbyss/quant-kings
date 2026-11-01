"""Bounded host samples; no process arguments or secret values collected."""
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import socket
import time
import boto3


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--run-id',required=True)
    p.add_argument('--bucket',required=True)
    args=p.parse_args()
    s3=boto3.client('s3',region_name='ap-southeast-2')
    node,samples=socket.gethostname(),[]
    def save():
        payload={'node':node,'interval_seconds':5,'scope':'MemTotal minus MemAvailable; includes OS/services/monitoring; sampled peaks are lower bounds.','samples':samples}
        s3.put_object(Bucket=args.bucket,Key='evidence/model-review/'+args.run_id+'/memory/'+node+'.json',
                      Body=json.dumps(payload).encode(),ContentType='application/json',ServerSideEncryption='AES256')
    try:
        for _ in range(900):
            if Path('/tmp/quant-kings-model-review-memory-stop').exists():break
            memory={line.split(':')[0]:int(line.split(':')[1].strip().split()[0]) for line in Path('/proc/meminfo').read_text().splitlines()}
            samples.append({'utc':datetime.now(timezone.utc).isoformat(),'total_kib':memory['MemTotal'],
                            'available_kib':memory['MemAvailable'],'used_kib':memory['MemTotal']-memory['MemAvailable']})
            if len(samples)%12==1:save()
            time.sleep(5)
    finally:save()


if __name__=='__main__':
    main()
