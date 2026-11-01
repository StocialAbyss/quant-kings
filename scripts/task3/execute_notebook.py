"""Execute the Task 3 notebook on EMR; preserve real outputs even on failure."""
from pathlib import Path
import json
import sys
from common import arguments, evidence_key, put_json, s3_client, utc_now


def main():
    args, plan = arguments(__doc__)
    import nbformat
    from nbclient import NotebookClient
    work = Path(args.plan).resolve().parent
    client = s3_client(plan)
    notebook_path = work / 'Task3_Models_Executed.ipynb'
    nbf = nbformat.v4
    setup = '''from pathlib import Path
import json, os, subprocess
WORK = Path(os.environ.get('QK_TASK3_WORKDIR', '.')).resolve()
RUN_ID = ''' + repr(args.run_id) + '''
SOURCE_COMMIT = ''' + repr(args.source_commit) + '''
PLAN = WORK / 'task3-plan.json'
def run_stage(script):
    log = WORK / (script.replace('.py', '') + '.log')
    command = ['spark-submit', '--master', 'yarn', '--deploy-mode', 'client',
               '--num-executors', '2', '--executor-cores', '2', '--executor-memory', '6g',
               str(WORK / script), '--plan', str(PLAN), '--run-id', RUN_ID,
               '--source-commit', SOURCE_COMMIT]
    print('Executing:', ' '.join(command), flush=True)
    with log.open('w') as output:
        result = subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, cwd=str(WORK))
    print(log.read_text(errors='replace')[-6000:])
    if result.returncode:
        raise RuntimeError(script + ' failed; complete log: ' + str(log))
'''
    notebook = nbf.new_notebook(cells=[
        nbf.new_markdown_cell('# Quant Kings: Task 3\nExecuted on EMR using frozen corpus-only inputs. Training, test evaluation and reload use three separate Spark applications. This notebook covers Task 3; the combined final pipeline/analytics notebook remains submission work.'),
        nbf.new_code_cell(setup),
        nbf.new_markdown_cell('## Train and freeze on validation\nOnly train/validation partitions are read. Complete checkpoints and selection are saved before the next cell.'),
        nbf.new_code_cell("run_stage('train_models.py')"),
        nbf.new_markdown_cell('## Evaluate frozen models\nTest results do not change model choices.'),
        nbf.new_code_cell("run_stage('evaluate_models.py')"),
        nbf.new_markdown_cell('## Fresh-session saved-model reproduction\nNo fit is called in this application.'),
        nbf.new_code_cell("run_stage('verify_models.py')")],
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
