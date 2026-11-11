# Final cluster session: checklist

One session on one new cluster, in three parts:

| Part | What | Run ID(s) | Approximate time |
|---|---|---|---|
| 1 | Rerun from Appendix A, word for word | `final-full-ref-2` | 20 min set-up, then 6 min staging and 35 min processing |
| 2 | Scaling series (3 x quarter, 3 x half) | `sc-quarter-ref-1..3`, `sc-half-ref-1..3` | about 2 h 15 min, unattended |
| 3 | Collect the evidence and terminate | none | 10 min |

Total is about 3.5 hours of cluster time. Three m5.xlarge on demand cost about USD 0.75 an hour with the EMR fee, so about USD 3. Part 1 also produces the significance tests and the calibration chart, because they now run inside the pipeline.

**Ctrl+C rule.** Every long command below runs under `nohup ... &`. Pressing Ctrl+C never stops a run. Ctrl+C is only needed to stop *watching* a log (`tail -f`), and the checklist says so each time. If the Session Manager tab closes, the runs carry on: reconnect, run `sudo su - hadoop`, then `cd ~/qkp`.

## Before the session (laptop)

1. Put this package into the repository, then run the offline tests:
   ```
   python3 -m unittest discover -s tests
   ```
   Spark tests skip on a laptop without PySpark. Everything else must pass.
2. Commit and push to `mowli`. **Everything run in the session must come from this one commit.**
3. Make the code zip on that commit. `git archive` writes the commit hash into the zip comment, and Appendix A reads it back from there:
   ```
   git archive --format=zip -o qk-code.zip HEAD
   ```
4. Upload `qk-code.zip` to `s3://quant-kings-corpus-043472819396-ap-southeast-2-an/code/qk-code.zip`, replacing the old one. Use the S3 console's Upload button, or CloudShell's Actions → Upload file followed by `aws s3 cp qk-code.zip s3://quant-kings-corpus-043472819396-ap-southeast-2-an/code/`.
5. Note the time and the commit hash for Appendix B.

## Part 1: Appendix A rerun (`final-full-ref-2`)

Keep the report open at Appendix A. Do exactly what it says. Wherever you have to do something it does not say, write it down: those notes become the "deviations" line in Appendix B.

1. **A1, create the cluster.** In the EMR console, open the last Quant Kings cluster and choose **Clone**. Check each setting against A1:
   - emr-7.10.0 with Hadoop, Hive, Tez, Spark and JupyterHub;
   - 1 primary and 2 core m5.xlarge, a 30 GiB root volume, 200 GiB gp3 per core node;
   - `dfs.replication` 2;
   - the bootstrap action `s3://<bucket>/scripts/pipeline/bootstrap.sh`;
   - no steps;
   - idle auto-termination after 1 hour.

   Create it. Note the cluster ID and the time it reaches **Waiting**, which takes about 10–15 minutes.
2. **A2, connect.** Open EC2 → the primary instance → Connect → Session Manager. Then:
   ```
   sudo su - hadoop
   ```
3. **A2, get the code.** Paste the three Appendix A lines exactly, replacing `<bucket>`:
   ```
   mkdir -p ~/qkp && cd ~/qkp
   aws s3 cp s3://quant-kings-corpus-043472819396-ap-southeast-2-an/code/qk-code.zip . && unzip -oq qk-code.zip
   export COMMIT=$(unzip -z qk-code.zip | tail -1); echo $COMMIT
   /opt/qk-nb/bin/python -m ipykernel install --user
   ```
   The printed hash must equal the commit you pushed. **If it does not, stop**: the zip in S3 is the old one.
4. **A2, optional check.**
   ```
   python3 -m unittest discover -s tests
   ```
   It finishes on its own; no Ctrl+C needed.
5. **A4, start the run.**
   ```
   nohup /opt/qk-nb/bin/python scripts/pipeline/execute_project.py --run-id final-full-ref-2 --profile full --source-commit "$COMMIT" > final-full-ref-2.out 2>&1 &
   ```
   Press Enter once more if the prompt does not come back. The run is now in the background.
6. **Watch progress** (repeat whenever you like; it returns at once):
   ```
   python3 -c "import json;s=json.load(open('runs/final-full-ref-2/evidence/run.json'));print([x['name'] for x in s['stages']][-3:], s.get('status'))"
   ```
   `status` reads `completed` at the end, after about 41 minutes. If `final-full-ref-2.out` shows "Notebook stopped", go to A6 and **do not start Part 2**.
7. **A5, check the results**, as Appendix A lists:
   ```
   cat runs/final-full-ref-2/evidence/reproduction.json
   python3 -m json.tool runs/final-full-ref-2/evidence/downside-significance.json | head -60
   ls runs/final-full-ref-2/evidence/task4/
   ```
   Expected:
   - every reproduction value is `true`;
   - `downside-significance.json` exists (the stage stops if its AP does not equal the recorded AP);
   - `task4/` holds six charts including `task4-q1-calibration.png`.

## Part 2: scaling series (same cluster, straight after Part 1)

1. Start it. It runs all six runs in a row and stops at the first failure.
   ```
   cd ~/qkp
   nohup bash scripts/pipeline/scaling_runs.sh "$COMMIT" > scaling-runs.out 2>&1 &
   ```
   If the session dropped since Part 1, `$COMMIT` is empty. Run the `export COMMIT=...` line from Part 1 step 3 again first.
2. Watch it:
   ```
   tail -f scaling-runs.log
   ```
   **Press Ctrl+C to stop watching.** This does not stop the runs. Expect lines like `DONE sc-quarter-ref-1`, about 20 minutes for each quarter run and 25 for each half run, ending with `ALL 6 SCALING RUNS COMPLETE`.
3. You can leave meanwhile. The cluster's idle timer does not run while jobs are running, but **come back within about 3 hours**, because the cluster terminates after 1 hour idle once the runs finish. Evidence is uploaded to S3 after each run, so nothing is lost if it does.
4. If a line says `FAIL`, read the end of `sc-....out` and `runs/<id>/logs/`. Then send the run ID and the last 30 lines to Claude before rerunning anything.

## Part 3: collect and clean up

1. Confirm that all seven runs are in S3. In CloudShell or on the primary:
   ```
   for r in final-full-ref-2 sc-quarter-ref-1 sc-half-ref-1 sc-quarter-ref-2 sc-half-ref-2 sc-quarter-ref-3 sc-half-ref-3; do aws s3 ls s3://quant-kings-corpus-043472819396-ap-southeast-2-an/evidence/project/$r/run.json || echo "MISSING $r"; done
   ```
2. **Terminate the cluster** in the EMR console. Then check EC2 for leftover instances or volumes, as A6 says.
3. Build the bundle in **CloudShell**. The models still come from `final-full-ref-1`, the run the report cites:
   ```
   cd ~ && rm -rf qk && mkdir qk && cd qk
   aws s3 cp s3://quant-kings-corpus-043472819396-ap-southeast-2-an/code/qk-code.zip . && unzip -oq qk-code.zip
   bash scripts/pipeline/collect_submission_evidence.sh
   ```
   Download `qk-evidence-bundle.zip` (Actions → Download file, path `/home/cloudshell-user/qk-evidence-bundle.zip`). Send it to Claude.

## Notes for Appendix B (fill in during the session)

| Item | Value |
|---|---|
| Who ran it, date | |
| Commit | |
| Cluster ID, time created, time Waiting | |
| Steps followed from Appendix A | A1–A5 |
| Deviations from the text of Appendix A, if any | |
| `final-full-ref-2` processing time; all reproduction checks true? | |
| Scaling series start and end; any failures | |
| Cluster terminated at | |

After the bundle arrives, Claude runs `scripts/pipeline/scaling_summary.py --write` and extends `scripts/verify_report_numbers.py` to the new numbers. Claude also updates report sections 4–6 and Appendices A and B: the notebook now has 40 cells and 20 code cells, and Task 4 has six charts. The new results go in only as measured; if a test is not significant, the report says so.
