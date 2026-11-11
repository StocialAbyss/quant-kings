# Completed follow-up: 30 October 2026

The earlier initial-acquisition record below is historical. The CSV is now staged and fully audited: 619,040 bars, 505 identifiers, source dates 2013-02-08 to 2018-02-07; 605,910 in-scope rows, 23 quality flags and 605,887 candidate usable bars. Zero duplicate stock/date keys. The HDFS hash matches the earlier local measurement; an original acquisition receipt/publisher-authenticated hash remains unavailable. See [the final audit](task1-quality-audit-20261030.md). Its completed checks supersede the pending checklist below.

---

# Stock snapshot: initial acquisition record

## Evidence supplied by Daryl

Recorded from the PowerShell outputs shared on 28 October 2026 (Singapore date). These are user-reported local measurements, not an independently executed inspection or an EMR result.

| Field | Reported value |
|---|---|
| Filename | all_stocks_5yr.csv |
| Repository-relative location | data/raw/all_stocks_5yr.csv (ignored by Git) |
| File size | 29,580,549 bytes |
| SHA-256 | 6aea253cd19de60b568143991aaf1fa482456565c389205658d236e595e716cf |
| Header | date,open,high,low,close,volume,Name |
| First displayed record date | 2013-02-08 |
| First displayed series | AAL |

Reference source linked by the brief: https://raw.githubusercontent.com/plotly/datasets/master/all_stocks_5yr.csv

The user obtained the file during the acquisition walkthrough, but the exact download/acquisition timestamp, immutable source revision and equivalence to any separately issued snapshot have not been established. A matching header and sample do not establish full-file quality or coverage.

## Next verification

1. Confirm the acquired bytes are the intended project input; retain the original file and source provenance.
2. Record exact acquisition details where available; do not substitute file timestamps for a confirmed download timestamp without labelling them.
3. Transfer the file to the EMR primary node, compare SHA-256 with the value above, then stage it in HDFS and verify again.
4. Run the distributed inspector and record actual rows, full date coverage, series counts, missing/invalid values and duplicate-key findings.
5. Keep the raw CSV outside Git and preserve run/application IDs with measured evidence.

When this record was written, the row count, last date, number of series, quality findings, HDFS location and EMR execution had not yet been measured; the note at the top gives the final values. No model results are claimed.
