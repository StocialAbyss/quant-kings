"""Execute the recorded quote-coverage policy supplement without model refits."""
from pathlib import Path
import nbformat
from nbclient import NotebookClient
from review_io import arguments,client,put_json,now


def main():
    a,p=arguments(__doc__);work=Path(a.plan).resolve().parent;s3=client(p)
    prefix='evidence/downside-actions/'+a.run_id
    setup='''from pathlib import Path
import subprocess
WORK=Path.cwd()
'''
    code="""pyfiles=','.join(str(WORK/n) for n in ['downside_actions.py','downside_features.py','downside_refinement.py','downside_delayed_policy.py','review_io.py'])
cmd=['spark-submit','--master','yarn','--deploy-mode','client','--num-executors','2','--executor-cores','2','--executor-memory','6g','--py-files',pyfiles,str(WORK/'run_action_policy_supplement.py'),'--plan',str(WORK/'downside-actions-plan.json'),'--run-id',"""+repr(a.run_id)+",'--source-commit',"+repr(a.source_commit)+""",'--original-by-year']
with (WORK/'policy-supplement.log').open('w') as stream:
    result=subprocess.run(cmd,cwd=WORK,stdout=stream,stderr=subprocess.STDOUT)
print((WORK/'policy-supplement.log').read_text(errors='replace')[-5000:])
if result.returncode:raise RuntimeError('Policy supplement failed')
"""
    n=nbformat.v4.new_notebook(cells=[nbformat.v4.new_markdown_cell('# Original opening-price policy: independent yearly quote gates\nThe global quote gate was too broad: 2015 lacks execution quotes, while 2014 and 2016 have complete quotes. Report the original fixed policy for complete years and leave 2015 explicitly unavailable. Do not change stock cohorts, execution dates, models, costs or alert budgets. The delayed-quote alternative was also blocked and is not used. No model refits or return-based selection.'),nbformat.v4.new_code_cell(setup),nbformat.v4.new_code_cell(code)],metadata={'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'language_info':{'name':'python'}})
    status={'source_commit':a.source_commit,'started_utc':now(),'status':'running'}
    try:
        NotebookClient(n,timeout=1800,kernel_name='python3',resources={'metadata':{'path':str(work)}}).execute();status['status']='completed'
    finally:
        path=work/'Downside_Policy_Supplement_Executed.ipynb';nbformat.write(n,path)
        s3.upload_file(str(path),p['bucket'],prefix+'/'+path.name,ExtraArgs={'ServerSideEncryption':'AES256','ContentType':'application/x-ipynb+json'})
        log=work/'policy-supplement.log'
        if log.exists():s3.upload_file(str(log),p['bucket'],prefix+'/logs/'+log.name,ExtraArgs={'ServerSideEncryption':'AES256'})
        status['completed_utc']=now();status['executed_code_cells']=sum(c.cell_type=='code' and c.execution_count is not None for c in n.cells)
        if status['status']!='completed':status['status']='failed'
        put_json(s3,p,prefix+'/policy-notebook-status.json',status)


if __name__=='__main__':main()
