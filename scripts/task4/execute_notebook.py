"""Execute and preserve the real Task 4 EMR notebook and subprocess logs."""
from pathlib import Path
from analytics_io import arguments, client, now, put_json


def main():
    args, plan = arguments(__doc__)
    import nbformat
    from nbclient import NotebookClient
    work = Path(args.plan).resolve().parent
    s3, evidence = client(plan), 'evidence/task4/' + args.run_id
    setup = '''from pathlib import Path
import json, os, subprocess
WORK = Path(os.environ.get('QK_TASK4_WORKDIR', '.')).resolve()
RUN_ID = ''' + repr(args.run_id) + '''
SOURCE_COMMIT = ''' + repr(args.source_commit) + '''
def run_helper(script, spark=False):
    command = (['spark-submit','--master','yarn','--deploy-mode','client',
                '--num-executors','2','--executor-cores','2','--executor-memory','6g']
               if spark else ['python3'])
    command += [str(WORK/script),'--plan',str(WORK/'task4-plan.json'),
                '--run-id',RUN_ID,'--source-commit',SOURCE_COMMIT]
    log = WORK/(script.replace('.py','')+'.log')
    with log.open('w') as output:
        result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, cwd=str(WORK))
    print(log.read_text(errors='replace')[-6000:])
    if result.returncode:
        raise RuntimeError(script + ' failed; see complete saved log')
'''
    nbf = nbformat.v4
    notebook = nbf.new_notebook(cells=[
        nbf.new_markdown_cell('# Quant Kings: Task 4\nFrozen-model business analytics. All financial joins/aggregations run in PySpark/Spark SQL. No model fitting or test-based model selection. Three questions: momentum/reversal versus relative volume; GDELT conditions and interactions; held-out errors by quarter and lagged range.'),
        nbf.new_code_cell(setup),
        nbf.new_code_cell("run_helper('run_analytics.py', spark=True)"),
        nbf.new_code_cell("run_helper('collect_runtime.py')"),
        nbf.new_markdown_cell('## Figures and interpretation\nSmall aggregate query results are rendered by scripts/task4/plot_analytics.py. See docs/task4-execution-20261101.md for figures, sample counts, interpretation and limitations. This Task 4 notebook is separate from the final combined end-to-end submission notebook.')],
        metadata={'kernelspec':{'name':'python3','display_name':'Python 3','language':'python'},
                  'language_info':{'name':'python'}})
    status = {'started_utc':now(),'run_id':args.run_id,'source_commit':args.source_commit,'status':'running'}
    put_json(s3, plan, evidence+'/notebook-status.json', status)
    try:
        NotebookClient(notebook, timeout=1800, kernel_name='python3', resources={'metadata':{'path':str(work)}}).execute()
        status['status']='completed'
    finally:
        destination=work/'Task4_Analytics_Executed.ipynb'
        nbformat.write(notebook,destination)
        s3.upload_file(str(destination),plan['bucket'],evidence+'/'+destination.name,
                       ExtraArgs={'ServerSideEncryption':'AES256','ContentType':'application/x-ipynb+json'})
        for log in sorted(work.glob('*.log')):
            s3.upload_file(str(log),plan['bucket'],evidence+'/logs/'+log.name,ExtraArgs={'ServerSideEncryption':'AES256'})
        if status['status']!='completed':status['status']='failed'
        status.update(completed_utc=now(),executed_code_cells=sum(c.cell_type=='code' and c.execution_count is not None for c in notebook.cells))
        put_json(s3,plan,evidence+'/notebook-status.json',status)


if __name__=='__main__':
    main()
