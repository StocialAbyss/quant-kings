# Market Risk Analytics: Five-Day Stock Volatility Forecasting

INF2006 group project.

## Research question
Can historical price and trading-volume features predict stock volatility over the next five trading days, and does adding GDELT event information improve those predictions?

## Task 1: all four sources
Build and document a raw corpus containing prices, GDELT Events, a documented SEC filing selection and the two October 2026 Wikinews history dumps. Follow [the four-source acquisition guide](docs/task1-corpus.md). Later modelling can use selected stock/GDELT features.

## First milestone
Resolve exact inputs, acquire original files, record provenance and inspect quality across all four sources. This starter contains no measured project results, trained models or completed EMR evidence.

1. Follow [the first-run guide](docs/first-run.md).
2. Review [scope and evaluation](docs/project-scope.md).
3. Record sources and measurements in [the data dictionary](docs/data-dictionary.md).
4. Review invalid values, duplicate stock/date keys and coverage before implementing features.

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
