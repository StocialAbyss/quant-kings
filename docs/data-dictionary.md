# Audited raw-source dictionary

Measured on the complete staged corpus, 30 October 2026. See [the full quality audit](task1-quality-audit-20261030.md).

| Source | Format/keys | Timing and interpretation |
|---|---|---|
| Prices | CSV: date, open, high, low, close, volume, Name; stock/date unique | Source 2013-02-08 to 2018-02-07; project scope ends 2017-12-29. Adjustment conventions/investability unverified. |
| GDELT 1.0 | ZIP TSV; 58 fields; GlobalEventID globally unique after follow-up | DATEADDED 2015-07-01 to 2017-06-30; SQLDATE reaches 2005. Later-added old events were not available earlier. |
| SEC | Original TXT complete submissions; accession and inventory CIK | Distinguish acceptance datetime, filed date and report period; multiple header CIKs valid. |
| Wikinews | BZ2 XML full history; page ID and revision ID | Full history 2004-2026; historical article scope is namespace 0 and 2013-2017 revision timestamps. |

Prices: finite positive observed OHLC; low <= open/close <= high; nonnegative integral volume; valid stock/date keys. Zero volume is investigated, not automatically rejected. There are 23 in-scope quality flags and 605,887 candidate usable bars before feature/label exclusions. The 51 panel-calendar gaps are not an independently verified exchange calendar.

GDELT zero-based fields: 0 GlobalEventID; 1 SQLDATE; 25 IsRootEvent; 26 EventCode; 27 EventBaseCode; 28 EventRootCode; 29 QuadClass; 30 GoldsteinScale; 31 NumMentions; 32 NumSources; 33 NumArticles; 34 AvgTone; 56 DATEADDED (8 digits); 57 SOURCEURL. Keep event codes as strings. SOURCEURL may be a source citation. Optional actor blanks are not automatically malformed. The 112 event-code flags are a subset of the 689 core-field flagged rows.

Wikinews revision audit Parquet: kind, source, page_id, namespace, revision_id, timestamp, in_scope, missing_text, deleted_text, summary. It contains compact metadata, not a prepared text corpus. The completed parser emitted revision and summary rows; the final page check covers page identities represented by revisions. The unexecuted safer parser revision additionally emits page rows.

Manifest JSONL: relative_path under HDFS raw root, source_key in S3, bytes, expected_sha256. The price expected hash is null without an original receipt; its measured baseline is recorded separately. Raw sources remain unchanged.
