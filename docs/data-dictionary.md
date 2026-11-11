# Data dictionary

This covers the four raw sources, the derived tables the combined pipeline writes, and how the tables relate. Raw-source measurements come from the complete staged corpus on 30 October 2026 ([full quality audit](task1-quality-audit-20261030.md)); derived-table counts come from the final run `final-full-ref-1` (10 November 2026). Raw files stay unchanged; every derived table can be rebuilt from them by `notebooks/QuantKings_Combined_Pipeline.ipynb`.

## 1. Raw sources

| Source and version | Files and bytes | Native keys | Coverage | Used in modelling |
| --- | --- | --- | --- | --- |
| Daily prices, `all_stocks_5yr.csv` (Kaggle; measured SHA-256 in `docs/stock-source-record.md`, re-acquisition check `evidence/task1/price-reacquisition-20261103.json`) | 1 CSV, 29.6 MB, 619,040 rows | `Name` + `date`, unique | Source 2013-02-08 to 2018-02-07; project scope 2013-02-08 to 2017-12-29; 505 tickers | Yes: features, labels, splits |
| GDELT 1.0 Events daily exports | 731 ZIP (tab-separated), 9.61 GB compressed, 54.7 GB expanded, 144,207,180 rows × 58 fields | `GlobalEventID`, unique across the corpus | `DATEADDED` 2015-07-01 to 2017-06-30; `SQLDATE` back to 2005 | Yes: market-wide daily context |
| SEC EDGAR complete submissions, per the issued `data/SEC_Filing_Inventory.csv` | 311 TXT, 2.78 GB; 156 10-K, 155 10-Q | Accession number; inventory CIK (10 digits, leading zeros kept) | Filed 2013–2017; 303 issuers | No (staged and audited only) |
| English Wikinews full-history XML dumps, dated 1 October 2026 | 2 BZ2, 0.66 GB; 265,900 pages, 1,954,230 revisions | Page ID; revision ID, unique | Revisions 2004–2026; in scope: namespace 0, revision timestamps 2013–2017 (90,053) | No (staged and audited only) |

`evidence/task1/raw-manifest.jsonl` lists each original: `relative_path` (under the HDFS raw root), `source_key` (S3), `bytes` and `expected_sha256`. The price file has no original acquisition receipt, so its expected hash is null; its measured SHA-256 is in `docs/stock-source-record.md`.

### Prices

| Field | Type | Unit | Meaning |
| --- | --- | --- | --- |
| `date` | date | trading day | The session the bar describes |
| `open`, `high`, `low`, `close` | decimal | US dollars per share, as supplied | Session prices. Whether they are split- or dividend-adjusted is not verified. |
| `volume` | integer | shares | Session volume |
| `Name` | string | ticker | One of 505 tickers in the file (a survivor universe, not historical index membership) |

**Validity rule:** finite positive open, high, low and close; low ≤ open and close ≤ high; non-negative integral volume; a valid key. Zero volume is investigated, not rejected.

**Audit findings:**
- 13,130 rows fall outside the scope dates.
- Inside the scope, 11 rows have missing values and 12 break OHLC ordering. These 23 rows are rejected, leaving 605,887 usable bars.
- There are 51 within-stock date gaps. They are kept as gaps, never filled. The panel calendar is not a verified exchange calendar.

### GDELT 1.0 events

The fields used are listed by zero-based position. Event codes are kept as strings.

| Position | Field | Type and unit | Meaning |
| --- | --- | --- | --- |
| 0 | `GlobalEventID` | integer | Event key |
| 1 | `SQLDATE` | YYYYMMDD | When the event happened (can be years before it was added) |
| 25 | `IsRootEvent` | 0/1 | Lead event of its article |
| 26–28 | `EventCode`, `EventBaseCode`, `EventRootCode` | CAMEO code string | Event type |
| 29 | `QuadClass` | 1–4 | 3 and 4 are conflict classes (used for conflict share) |
| 30 | `GoldsteinScale` | −10 to +10 | Theoretical impact on stability |
| 31–33 | `NumMentions`, `NumSources`, `NumArticles` | counts | Coverage of the event |
| 34 | `AvgTone` | −100 to +100 | Average tone of covering articles |
| 56 | `DATEADDED` | YYYYMMDD | When GDELT published the event. **This, not `SQLDATE`, decides availability.** |
| 57 | `SOURCEURL` | URL | Source citation |

**Audit findings:**
- All 731 archives read cleanly, with every row at 58 fields.
- 689 rows have a non-numeric Goldstein value; 112 of them also have a bad event code. These are rejected with their raw bytes kept.
- 4,586,308 rows have a `SQLDATE` earlier than their `DATEADDED`, so they could not have been known on their event date.
- Actor fields are often blank (Actor2 country in 79.3 million rows). Blank actors are not malformed rows, but they rule out stock-level entity linking.

### SEC submissions

Each file is an original EDGAR complete-submission text file.

- **Acceptance datetime, filed date and report period are distinct times.** Only the acceptance datetime would be safe for availability.
- **Issuers.** 12 submissions name several issuers. Inventory CIK membership is checked across all header issuers.
- **Audit.** All 311 files passed accession, CIK, form, date, completeness and hash checks.

### Wikinews

The audit table `revision_audit` (Parquet) has these fields: `kind`, `source`, `page_id`, `namespace`, `revision_id`, `timestamp` (UTC), `in_scope`, `missing_text`, `deleted_text`, `summary`. It holds compact metadata, not a prepared text corpus.

**Audit findings:**
- Revision IDs have zero duplicates.
- 7,922 revisions have empty text and 2,531 carry a deleted-text marker. Of the in-scope article revisions, 21 are unusable.

## 2. Derived tables (combined pipeline)

Run root: `/user/hadoop/quant-kings/project/<run-id>/`. Spark writes Parquet, and Hive writes ORC through external tables in the run's own database `qk_<run_id>`. Every table is exported to `s3://<bucket>/outputs/project/<run-id>/`.

| Table (location) | Engine | Grain and key | Main columns | Final-run rows |
| --- | --- | --- | --- | --- |
| `streaming_records` (`streaming/`) | Hadoop Streaming | one JSON line per daily category partial, rejected row or archive audit | `record_type` and its fields | – |
| `event_daily` (`hive/event_daily`) | Hive | one row per archive day; key `archive_date` | `available_date` (= `archive_date` + 2 days), `events`, `tone_sum`, `goldstein_sum`, `conflict_events`, `mentions`, `sources`, `articles`, `backfills` | one per archive (731) |
| `event_rejected` (`hive/event_rejected`) | Hive | one row per rejected raw line; key `archive` + `line_number` | `reasons`, `raw_base64`, `raw_sha256` | 689 |
| `archive_audit` (`hive/archive_audit`) | Hive | one row per archive | `raw_rows`, `accepted_rows`, `rejected_rows` | 731 |
| `event_features` (`hive/event_features`) | Hive | one row per available date; key `available_date` | `tone_7` (7-day mean tone), `event_intensity` (log of 7-day against prior 28-day daily event rate), `conflict_share_7` | days with full 35-day windows |
| `cleaned/prices` | PySpark | one row per accepted bar; key `Name` + `date` | `open`, `high`, `low`, `close`, `volume` | 605,887 |
| `rejected/prices`, `excluded/prices_outside_scope` | PySpark | rejected and out-of-scope bars with reasons | as raw, plus flags | 23; 13,130 |
| `audit/weekly_candidates` | PySpark | one row per ticker × weekly anchor; key `Name` + `anchor_date` | `split`, `preparation_status`, price features, `target` | 129,280 (117,333 accepted) |
| `prepared/study_a`, `prepared/study_b` | PySpark | accepted weekly rows by `split`; study B = study A rows with GDELT coverage, joined to `event_features` | price features (+ GDELT features in B) | A 117,333 (66,082 / 25,720 / 25,531); B 48,482 (9,782 / 25,720 / 12,980) |
| `downside/frames/<year>` | PySpark | one row per ticker × anchor in 2016 or 2017; key `Name` + `anchor_date` | `sigma_20`, `log_relative_volume_20`, history features, `label_complete`, `label_end_date`, `downside_label` | 26,220; 26,035 |
| `downside/scores/<year>` | Spark ML | same key | `risk_score` (probability), `alert` (top 10% of the week) | 26,220; 26,035 |
| `downside/baselines/history_frequency/<year>` | Spark | same key | `risk_score`, `alert` for the comparison baseline | 26,220; 26,035 |
| `downside/watchlist/2017_top10`, `2017_top15` | Spark | the alerted rows of 2017 | `Name`, `anchor_date`, `risk_score` | 10% and 15% of each week |
| `downside/models/S0_risk_only` | Spark ML | PipelineModel (log transform, scaler, logistic regression) | – | – |
| `task3b/...` and `t3b_*` Hive tables | PySpark, Hive | peers per formation; weekly peer-relative frame; scores | see `docs/task3b-peer-relative.md` | – |
| `t4_frames`, `t4_scores`, `t4_baseline` (external), `t4_cuts`, `t4_rows`, `t4_summary` | Hive | Task 4 groupings and aggregates | see `docs/task4-downside.md` | `t4_rows` = 48,231 realised forecasts |

## 3. Time semantics

| Concept | Definition |
| --- | --- |
| Weekly anchor | The first panel session of each Friday-to-Thursday bucket (`anchor_date`). Forecasts are made at 00:00 UTC on that day. |
| Stock features | Use bars up to the session before the anchor (`history_date`). A lag must span exactly its number of session IDs, so gaps are never bridged. |
| Downside label | 1 if any of the 20 observed closes from the anchor session onwards is at least 5% below the anchor session's open. A window that is incomplete or contains a session gap is unavailable, never 0. Windows containing a one-day price jump above 40% are flagged (`source_jump_window`) and counted in the evidence. |
| Maturity | A label belongs to the year (and split) in which its 20-session window ends (`label_end_date`). Forecasts whose windows cross a split boundary are excluded. |
| GDELT availability | An archive counts as available two calendar days after its `DATEADDED` (`available_date`). The anchor joins the GDELT row whose `available_date` equals `anchor_date`. |
| SEC availability (if used) | The acceptance datetime, not the report period or filed date |

## 4. Supported relationships between tables

| From | To | Join | Supported? | Notes |
| --- | --- | --- | --- | --- |
| Raw prices | `cleaned/prices` | `Name` + `date` | Yes | Every raw in-scope row is accepted or rejected with a reason; counts reconcile (619,040 = 605,887 + 23 + 13,130). |
| Raw GDELT archives | `archive_audit`, `event_daily` | archive file → `archive_date` | Yes | `raw_rows` = `accepted_rows` + `rejected_rows` for every archive. |
| `event_daily` | `event_features` | `available_date` | Yes | Rolling windows over consecutive archive days only. |
| Weekly price rows | `event_features` | `anchor_date` = `available_date` | Yes, market-wide | Every stock in a week gets the same news context; no stock-level news link is claimed. |
| `downside/frames` | `scores`, `baselines` | `Name` + `anchor_date` (+ year) | Yes | One-to-one; checked by the Task 4 inner joins and reconciliation. |
| Price tickers | SEC filings | ticker ↔ CIK | **No verified mapping** | The inventory gives CIK and issuer name only. The 303 issuers are not the 505 tickers, and historical ticker–CIK maps were not verified. |
| SEC submissions | Inventory | accession + CIK | Yes | Any header issuer may match the inventory CIK (12 multi-issuer files). |
| Price tickers | Wikinews | entity in article text | **Not attempted** | No verified entity linking; Wikinews is staged and audited only. |
| Price tickers | GDELT actors | actor names or codes | **Not attempted** | Actors are often blank and are not company identifiers. |

These relationships explain the modelling scope in report section 1: only prices and market-wide GDELT context can be joined to the 505 tickers without an unverified mapping.
