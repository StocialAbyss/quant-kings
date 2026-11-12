"""Execute the real neural comparison notebook; preserve original outputs privately."""
from pathlib import Path
from convergence_io import arguments
from review_io import client,put_json,now

def main():
    a,p=arguments(__doc__);s3=client(p)
    import nbformat
    from nbclient import NotebookClient
    work=Path(a.plan).resolve().parent;prefix='evidence/downside-convergence/'+a.run_id
    setup='''from pathlib import Path
import subprocess
WORK=Path.cwd()
RUN_ID='''+repr(a.run_id)+'''
SOURCE='''+repr(a.source_commit)+'''
def run_phase(phase):
    names=['convergence_io.py','downside_convergence.py','neural_io.py','downside_neural.py','downside_features.py','downside_metrics.py','downside_refinement.py','run_downside.py','review_io.py','metrics.py']
    cmd=['spark-submit','--py-files',','.join(str(WORK/n) for n in names),'--master','yarn','--deploy-mode','client','--num-executors','2','--executor-cores','2','--executor-memory','6g',str(WORK/'run_downside_convergence.py'),'--plan',str(WORK/'neural-convergence-plan.json'),'--runtime',str(WORK/'private-runtime.json'),'--run-id',RUN_ID,'--source-commit',SOURCE,'--phase',phase]
    path=WORK/(phase+'.log')
    with path.open('w') as stream:result=subprocess.run(cmd,cwd=str(WORK),stdout=stream,stderr=subprocess.STDOUT)
    print(path.read_text(errors='replace')[-5000:])
    if result.returncode:raise RuntimeError('Spark phase failed; inspect '+str(path))
'''
    v=nbformat.v4;nb=v.new_notebook(cells=[v.new_markdown_cell('# Exploratory Spark neural-network comparison\nSix new MLP fits: 300/500 iterations, eight neurons, three fixed seeds. Reuse saved 100-iteration models and logistic. Select iteration budget using 2016; assess the fixed selection and original baseline on the already-exposed 2017 period. No fresh-holdout or profit claim.'),v.new_code_cell(setup),v.new_code_cell("run_phase('develop')"),v.new_code_cell("run_phase('retest')")],metadata={'kernelspec':{'display_name':'Python 3','name':'python3','language':'python'},'language_info':{'name':'python'}})
    path=work/'Downside_Convergence_Executed.ipynb';status={'run_id':a.run_id,'source_commit':a.source_commit,'started_utc':now(),'status':'running'}
    put_json(s3,p,prefix+'/notebook-status.json',status)
    try:
        NotebookClient(nb,timeout=1800,kernel_name='python3',resources={'metadata':{'path':str(work)}}).execute()
        status['status']='completed'
    finally:
        nbformat.write(nb,path);s3.upload_file(str(path),p['bucket'],prefix+'/'+path.name,ExtraArgs={'ServerSideEncryption':'AES256'})
        for log in work.glob('*.log'):s3.upload_file(str(log),p['bucket'],prefix+'/logs/'+log.name,ExtraArgs={'ServerSideEncryption':'AES256'})
        status['completed_utc']=now();status['executed_code_cells']=sum(c.cell_type=='code' and c.execution_count is not None for c in nb.cells)
        if status['status']!='completed':status['status']='failed'
        put_json(s3,p,prefix+'/notebook-status.json',status)

if __name__=='__main__':main()
