# Evidence

`project/` holds the submission evidence: the definitive portable run (`submission-full-20261116-1`, 16 November), the dated runs behind the report figures (`final-full-ref-1`, `final-full-alt-1`), the Appendix A rerun (`final-full-ref-2`), the 12-run timing series (`t4-*`), the scaling series (`sc-*`) and its fit (`scaling-summary/`), timing summaries, the first combined runs, and `verification/` (report numbers recomputed by `scripts/verify_report_numbers.py`). Each run folder has `run.json`, stage `logs/`, `resources.json`, the stage outputs' JSON summaries, `reproduction.json` and the executed notebook. `COLLECTED.txt` there records when the bundle was copied from S3. `downside-test/` holds the single held-out 2017 test. Other folders hold evidence for earlier experiments.

`task1/` contains verified summaries, selected-file provenance, final fsck, a runtime snapshot, execution records and exact script SHA-256s from the 30 October EMR work. See [the audit report](../docs/task1-quality-audit-20261030.md).

The 29 October inventory/status files remain historical local checkpoints; their SEC selection predates the official inventory. Use the later Task 1 manifest and summaries for the selected corpus.

Full per-file SHA audit, archive/file details, raw data, revision metadata and logs remain in S3. The runtime snapshot was captured during staging at 08:06 UTC and includes transient under-replication; the later final fsck confirms healthy replication. Staging-summary's pending quality field is historical; the combined quality summary provides completion. All timings are development/audit evidence, not an assessed end-to-end processing benchmark.
