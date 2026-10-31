# Quant Kings: When Do Stock Trends Continue or Reverse?

INF2006 group project.

**Status: proposal for team discussion, 31 October 2026. Task 2 remains paused.**

## Proposed problem and research question

A team reviewing roughly 500 supplied stock series needs a systematic way to prioritise weekly research. Recent price moves can persist or reverse; we will investigate whether price, volume and event conditions help distinguish the outcomes.

**Can recent price movements, unusual trading volume and lagged event information predict a stock's performance relative to the supplied stock basket over the following week?**

The proposed output is a weekly relative-performance prediction, stock ranking and predefined research weights. We would compare momentum/reversal baselines with a small Spark ML model, then test GDELT's incremental contribution on matching observations.

Read the [full proposal and team decision checklist](docs/project-direction-proposal-20261031.md) before implementing. It covers hypotheses, dataset roles, proposed metrics, leakage controls, resource constraints and unresolved target/basket/weighting definitions.

The Simons-inspired element is disciplined discovery and validation of small statistical signals. This is a research proposal, not a claim to reproduce proprietary trading methods or establish profitability.

The completed Task 1 work below remains valid. The old volatility configuration is retained as historical context until the team agrees on a replacement. No model target or pipeline has been changed by this documentation update.

## Task 1 completed: four-source corpus

The official corpus was staged and audited on EMR on **30 October 2026**: **1,045 files / 13,080,675,994 bytes**, with originals preserved unchanged in S3.

| Source | Verified inventory |
|---|---|
| Prices | 1 CSV; 619,040 bars / 505 stocks; 605,887 candidate usable in-scope bars after 23 quality flags |
| GDELT | 731 ZIPs; 144,207,180 rows / 58 fields; 689 core-field flags; zero duplicate event IDs |
| SEC | Official 311 submissions / 303 inventory issuers; 156 10-K and 155 10-Q; all final checks passed |
| Wikinews | 2 history dumps; 265,900 pages / 1,954,230 revisions; 90,053 namespace-0 revisions dated 2013-2017 |

HDFS SHA-256 matched 1,044 acquisition receipts. The price CSV hash is a measured baseline without an original acquisition receipt. Final fsck was healthy. Read the [quality audit](docs/task1-quality-audit-20261030.md) for limitations and superseded checks.

- [Task 1 status and corpus locations](docs/task1-corpus.md)
- [Reproduction and recovery](docs/task1-runbook.md)
- [Verified summaries, manifest and job records](evidence/task1/)
- [Professor reference configuration](config/emr-task1-reference.json)

The cluster auto-terminated after 1,800 idle seconds. HDFS was ephemeral; S3 inputs and evidence persist. **Task 2 remains paused.** No prepared modelling dataset, features, trained models or assessed full processing benchmark are claimed.

## Structure
| Path | Purpose |
|---|---|
| scripts/ | Distributed inspection and subsequent processing |
| sql/ | Hive tables and queries |
| notebooks/ | Development notes and actual final EMR notebook export |
| config/ | Shared settings without credentials |
| docs/ | Setup, scope and data definitions |
| data/ | Acquisition instructions; bulk data excluded from Git |
| evidence/ | Small verified run records and aggregated results |
| tests/ | Synthetic checks, not project-data evidence |

## Member branches
| Member | Branch |
|---|---|
| Daryl | daryl |
| Russell | russell |
| Mowli | mowli |
| Derrick | derrick |

Clone the repository, then switch to your branch before editing:
~~~bash
git clone https://github.com/StocialAbyss/quant-kings.git
cd quant-kings
git switch daryl
~~~
Replace daryl with your assigned branch. For a fresh clone, git switch finds the matching remote branch.

Before work, save/commit your changes, fetch and merge the latest main into your own branch:
~~~bash
git fetch origin
git merge origin/main
~~~
Commit selected files and push to your branch, then open a pull request with base main and your branch as the compare branch:
~~~bash
git add scripts/inspect_stocks.py
git commit -m "Describe the actual change"
git push -u origin daryl
~~~
The commands are examples; stage the files you actually changed. Have a teammate review and resolve conflicts before merging. Avoid force-pushing shared history. If a member branch is reused after a PR, prefer a normal merge commit rather than squash/rebase, or synchronise it carefully before starting the next PR.

Branches organise work; they do not restrict who can push. Teammates must separately accept collaborator invitations. No invitations or branch-protection rules are created by this starter.

Agree on schemas and keys before dividing tasks. Avoid simultaneous edits to one notebook; keep reusable processing in scripts. Record actual contributions and AI assistance as work progresses.

## Architecture and runtime
HDFS stores raw/prepared data; Hadoop Streaming will parse/audit event archives; Hive performs SQL processing; PySpark builds features and labels; Spark ML trains complete pipelines. The stock inspector alone does not fulfil every engine requirement.

Use the lecturer-issued EMR settings and bundled Spark installation. Record actual EMR/Python/Spark versions. Local checks do not replace assessed EMR execution. The synthetic CI job uses Spark 3.5.6, Python 3.11 and Java 17 on Linux.

Keep raw data, row-level audits, PEM files and credentials out of Git. Preserve model checkpoints separately for final submission.

## Implementation reference
https://spark.apache.org/docs/3.5.6/sql-data-sources-csv.html
