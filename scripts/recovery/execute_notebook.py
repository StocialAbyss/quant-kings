"""Execute the Task 3 notebook on EMR; preserve real outputs even on failure."""
from pathlib import Path
import json
import sys
from review_io import arguments, put_json, client as s3_client, now as utc_now

def evidence_key(run_id):
    return 'evidence/model-review/'+run_id


def main():
    args, plan = arguments(__doc__)
    import nbformat
    from nbclient import NotebookClient
    work = Path(args.plan).resolve().parent
    client = s3_client(plan)
    notebook_path = work / 'Continuation_Models_Executed.ipynb'
    nbf = nbformat.v4
    setup = '''from pathlib import Path
import json, os, subprocess
WORK = Path(os.environ.get('QK_REVIEW_WORKDIR', '.')).resolve()
RUN_ID = ''' + repr(args.run_id) + '''
SOURCE_COMMIT = ''' + repr(args.source_commit) + '''
PLAN = WORK / 'recovery-plan.json'
def run_stage(phase):
    script='review_models.py'
    log = WORK / (phase + '.log')
    command = ['spark-submit', '--master', 'yarn', '--deploy-mode', 'client',
               '--num-executors', '2', '--executor-cores', '2', '--executor-memory', '6g',
               str(WORK / script), '--plan', str(PLAN), '--run-id', RUN_ID,
               '--source-commit', SOURCE_COMMIT, '--phase', phase]
    print('Executing:', ' '.join(command), flush=True)
    with log.open('w') as output:
        result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, cwd=str(WORK))
    print(log.read_text(errors='replace')[-6000:])
    if result.returncode:
        raise RuntimeError(script + ' failed; complete log: ' + str(log))
'''
    notebook = nbf.new_notebook(cells=[
        nbf.new_markdown_cell('# Continuation and reversal model comparison\nFixed nine-model grid on the existing corpus. This is a model-only follow-up, not the full-project runtime benchmark. New 2017 results are exploratory because this period was previously examined.'),
        nbf.new_code_cell(setup),
        nbf.new_markdown_cell('## Chronological development and frozen selection\nThree forward folds, baseline comparison, nine complete pipelines and reference predictions saved before the retest.'),
        nbf.new_code_cell("run_stage('develop')"),
        nbf.new_markdown_cell('## Fresh reload and reused-period exploratory comparison\nReproduce 2016 predictions before reading 2017. No fitting or selection in this application.'),
        nbf.new_code_cell("run_stage('retest')")],
        metadata={'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                  'language_info': {'name': 'python'}})
    status = {'started_utc': utc_now(), 'run_id': args.run_id, 'source_commit': args.source_commit,
              'status': 'running', 'notebook': notebook_path.name}
    put_json(client, plan, evidence_key(args.run_id) + '/notebook-status.json', status)
    try:
        NotebookClient(notebook, timeout=1800, kernel_name='python3',
                       resources={'metadata': {'path': str(work)}}).execute()
        status['status'] = 'completed'
    finally:
        nbformat.write(notebook, notebook_path)
        client.upload_file(str(notebook_path), plan['bucket'], evidence_key(args.run_id) + '/' + notebook_path.name,
                           ExtraArgs={'ServerSideEncryption': 'AES256', 'ContentType': 'application/x-ipynb+json'})
        for log in sorted(work.glob('*.log')):
            client.upload_file(str(log), plan['bucket'], evidence_key(args.run_id) + '/logs/' + log.name,
                               ExtraArgs={'ServerSideEncryption': 'AES256'})
        status['completed_utc'] = utc_now()
        status['executed_code_cells'] = sum(c.cell_type == 'code' and c.execution_count is not None for c in notebook.cells)
        if status['status'] != 'completed':
            status['status'] = 'failed'
        put_json(client, plan, evidence_key(args.run_id) + '/notebook-status.json', status)


if __name__ == '__main__':
    main()
