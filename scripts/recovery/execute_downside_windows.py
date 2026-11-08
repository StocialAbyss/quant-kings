"""Execute and retain the real single-feature notebook, including failures."""
from pathlib import Path
import subprocess
from review_io import arguments,client,put_json,now


def main():
    args,plan=arguments(__doc__)
    import nbformat
    from nbclient import NotebookClient
    work=Path(args.plan).resolve().parent;s3=client(plan)
    prefix='evidence/downside-windows/'+args.run_id
    setup='''from pathlib import Path
import subprocess
WORK=Path.cwd()
RUN_ID='''+repr(args.run_id)+'''
SOURCE='''+repr(args.source_commit)+'''
def run_phase(phase):
    cmd=['spark-submit','--master','yarn','--deploy-mode','client','--num-executors','2','--executor-cores','2','--executor-memory','6g',str(WORK/'run_downside_windows.py'),'--plan',str(WORK/'downside-windows-plan.json'),'--run-id',RUN_ID,'--source-commit',SOURCE,'--phase',phase]
    log=WORK/(phase+'.log')
    with log.open('w') as stream:
        result=subprocess.run(cmd,cwd=str(WORK),stdout=stream,stderr=subprocess.STDOUT)
    print(log.read_text(errors='replace')[-5000:])
    if result.returncode:raise RuntimeError('Spark phase failed; see '+str(log))
'''
    nbf=nbformat.v4
    nb=nbf.new_notebook(cells=[nbf.new_markdown_cell('# Downside annual-origin training-history experiment\nCompare expanding history with 6/12/24 calendar months, once-yearly fits and fixed features/target/cohorts. Reuse identical histories. Selection uses only 2014/2015 before 2016 fitting. Already-exposed periods are not an independent holdout. At most thirteen actual fits; no 2017 evaluation or default change.'),nbf.new_code_cell(setup),
        nbf.new_markdown_cell('## Fit and compare on chronological development folds'),nbf.new_code_cell("run_phase('develop')"),
        nbf.new_markdown_cell('## Fresh Spark application: reload every final saved pipeline including derived transforms'),nbf.new_code_cell("run_phase('retest')")],
        metadata={'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'language_info':{'name':'python'}})
    path=work/'Downside_Windows_Executed.ipynb'
    status={'started_utc':now(),'run_id':args.run_id,'source_commit':args.source_commit,'status':'running'}
    put_json(s3,plan,prefix+'/notebook-status.json',status)
    try:
        NotebookClient(nb,timeout=1800,kernel_name='python3',resources={'metadata':{'path':str(work)}}).execute()
        status['status']='completed'
    finally:
        nbformat.write(nb,path)
        s3.upload_file(str(path),plan['bucket'],prefix+'/'+path.name,ExtraArgs={'ServerSideEncryption':'AES256','ContentType':'application/x-ipynb+json'})
        for log in work.glob('*.log'):
            s3.upload_file(str(log),plan['bucket'],prefix+'/logs/'+log.name,ExtraArgs={'ServerSideEncryption':'AES256'})
        status['completed_utc']=now();status['executed_code_cells']=sum(c.cell_type=='code' and c.execution_count is not None for c in nb.cells)
        if status['status']!='completed':status['status']='failed'
        put_json(s3,plan,prefix+'/notebook-status.json',status)


if __name__=='__main__':main()
