# Task 1: build a four-source raw corpus

## Scope
Task 1 includes ALL FOUR sources, following the user's clarification of the teaching requirement. Later modelling uses selected stock/GDELT inputs. Inclusion in the corpus does not mean every field or source must become a predictive feature.

| Source | Required raw scope / reference from brief | Current evidence |
|---|---|---|
| Prices | Entire supplied daily OHLCV snapshot, 2013-2017 | Local file independently checked: 29,580,549 bytes, SHA-256 recorded in stock source record |
| GDELT Events | Daily archives 2015-07-01 through 2017-06-30; 731 planned files | URLs can be enumerated; local acquisition not yet established |
| SEC EDGAR | Original 10-K/10-Q filings, 2013-2017; reference 311 filings / 303 issuers | 20 local indexes verified; a documented 300-submission project selection is prepared; original filing downloads pending |
| Wikinews | Two October 2026 history dumps; retain originals, later inspect 2013-2017 revisions | Snapshot source supplied and part names identified; publisher checksums/local bytes unverified |

Reference counts/sizes are not measured results. A local download is not HDFS staging, a checksum is not complete content-quality validation, and no local inventory alone completes Task 1.

## 1. Update local code
From the existing cloned project folder:
~~~powershell
git remote set-url origin https://github.com/StocialAbyss/quant-kings.git
git switch daryl
git pull --ff-only origin daryl
python scripts/corpus.py plan
~~~
The existing local folder may still be named stock-volatility-forecasting; renaming it is unnecessary. All code updates are on daryl.

## 2. Catalogue and acquire
The helper uses only Python's standard library. It accepts official source URLs, keeps raw files in data/raw/, records SHA-256, acquisition timestamps, byte sizes and source URLs, refuses to overwrite existing originals, and reports failures. Existing files are rechecked but their original acquisition time is never inferred.

First acquire three training-period GDELT archives:
~~~powershell
python scripts/corpus.py download --source gdelt --limit 3
~~~
After checking the sample and disk space, acquire the full selection:
~~~powershell
python scripts/corpus.py download --source gdelt --all
~~~
Allow space for roughly 10 GB compressed GDELT plus the expanded data (brief reference about 55 GB) and processing outputs. Actual sizes must be measured. Local acquisition is allowed before EMR; financial-table preparation remains distributed.

The helper validates ZIP structure / bzip2 signatures and fingerprints bytes. It does not claim publisher-checksum equality for files without an expected hash, full ZIP CRC validation, successful XML parsing, row counts or content completeness. Obtain and verify publisher checksum files as additional evidence.

### SEC catalogue and selection
The supplied SEC link is an access guide rather than a fixed downloadable collection. The SEC quarterly master indexes identify individual filings and their original complete-submission text URLs. Build a catalogue from the 20 quarters covering 2013-2017:
~~~powershell
python scripts/sec_catalog.py download-indexes --user-agent "SIT corpus project YOUR_REAL_CONTACT_EMAIL" --all
python scripts/sec_catalog.py catalogue
~~~
Replace YOUR_REAL_CONTACT_EMAIL with your actual address. Omitting --all checks just the first quarterly index. The helper saves original indexes and acquisition receipts under data/raw/sec/indexes/, validates the index format, and writes data/sec-candidates.csv only after all 20 indexes parse. This catalogue is metadata, not the filing corpus. It excludes amendments and forms other than 10-K and 10-Q, and retains issuer CIK, accession, filing date and source index.

Catalogue rows identify CIK/accession pairs. A joint submission can appear under multiple registrant CIKs with the same accession; retain these associations and their CIK-specific URLs. Count distinct accessions separately from filing/registrant entries when reporting corpus size. A repeated identical CIK/accession pair still stops publication for investigation. Failed runs leave only a .part output, which the next run rebuilds automatically; original indexes are unchanged.

Use an issued accession/issuer list if one exists. Otherwise, document a reproducible selection within the course's permitted scope before downloading filings. The reference 311 filings / 303 issuers is not itself an accession list and must not be presented as our measured result. Do not select every candidate by default: that would collect a much larger corpus than the reference workload.

### Prepared SEC project selection
The repository now includes a bounded document-processing selection in data/sec-filings.csv: 300 distinct submissions, with 30 10-K and 30 10-Q submissions per filing year, 2013-2017. This is our declared project sample, not the brief's reference 311-filings/303-issuers collection. Follow any separately issued assessed profile if it specifies different inputs.

The rule uses only index metadata. Collapse candidate entries by accession; use the lowest numeric registrant CIK to choose one original-submission URL for acquisition; rank accessions by SHA-256("2006|" + accession) within each year/form group and take 30. No price outcomes, model results or document content affect selection. Retain every indexed registrant association for selected accessions in data/sec-filing-registrants.csv.

Measured selection metadata: 300 distinct submissions, 295 primary CIKs, 313 registrant associations covering 308 CIKs. These units must not be conflated. config/sec-selection.json records the rule, input catalogue hash and counts. This sample supports corpus/document-processing work; historical stock-ticker links, market representativeness and predictive usefulness have not been established. Some selected issuers may be outside the price universe. Actual original-file byte size and acquisition success must be measured after download.

The small filing list and selection record are committed to daryl, so pulling that branch is sufficient to use the selection. To reproduce it from the generated candidate catalogue:
~~~powershell
python scripts/select_sec_filings.py --per-stratum 30 --seed 2006
~~~
The selector refuses to overwrite a different existing selection and safely accepts an identical rerun. It sets SEC selection_confirmed true after preparing the documented manifest. Original quarterly indexes remain untouched. The optional --catalogue argument accepts an existing catalogue at another location.

Start with three original submissions and use your actual project contact in the declared User-Agent:
~~~powershell
python scripts/corpus.py download --source sec --limit 3 --sec-user-agent "SIT corpus project your-real-email@example.com"
~~~
After checking the sample, download the complete 300-submission selection:
~~~powershell
python scripts/corpus.py download --source sec --all --sec-user-agent "SIT corpus project your-real-email@example.com"
~~~
Replace the example email with your real contact. The downloader is sequential and spaces SEC requests by one second. It requires SEC-DOCUMENT/SEC-HEADER markers and the expected accession near the start of a submission, rejecting HTML denial responses even when HTTP succeeds. These are initial format/identity checks, not a complete document-quality audit. Respect SEC fair-access instructions and retry 403/429 responses only after resolving the cause.

### Wikinews selection and access issue
The user supplied the October 2026 snapshot URL. Its mirrored dump listing identifies these two history parts, now selected in config/corpus-sources.json:
- enwikinews-20261001-pages-meta-history1.xml-p1p481753.bz2
- enwikinews-20261001-pages-meta-history1.xml-p481754p3096188.bz2

The official October legacy endpoint was inaccessible during checking. Wikimedia documents scheduled unavailability from 26-31 October 2026. On 29 October, both original October history parts were confirmed available through C3SL, which Wikimedia lists as a dump mirror. config/corpus-sources.json now uses HTTPS URLs on wikipedia.c3sl.ufpr.br while preserving each canonical dumps.wikimedia.org URL. Exact expected sizes and MD5 values are taken from C3SL's copy of the dump metadata/checksum lists; see docs/wikinews-source-record.md.

Pull the updated daryl branch, then download the same selected files through the mirror:
~~~powershell
git switch daryl
git pull --ff-only origin daryl
python scripts/corpus.py download --source wikinews --all
~~~
Expected archive sizes are 482,143,381 and 179,859,131 bytes, totalling 662,002,512 bytes. The helper validates expected size, expected MD5 and bzip2 signatures, records SHA-256 and acquisition time, and retains actual, resolved and canonical URLs in each receipt. A download is published only after its initial checks pass. Expect two downloaded lines, or existing_checked if originals are already present. Silent periods while streaming are normal: there is currently no percentage progress display. Preserve the .bz2 originals for HDFS staging; complete bzip2/XML parsing and row/revision audits remain pending.

A lecturer-provided copy can also supply the same snapshot/files. Expected checksums here come from a mirrored copy of publisher metadata, not an independently retrieved checksum list from the temporarily inaccessible canonical endpoint; document that limitation. Preserve the specified history corpus rather than replacing it with current articles, a newer dump or revision metadata without article text.

## 3. Inventory every source
Create a new dated evidence file, not an overwrite:
~~~powershell
python scripts/corpus.py inventory --report evidence/corpus-inventory-20261029.json
~~~
The report lists all planned files and counts present, missing and invalid files by source. It also shows unconfirmed selections. Local-files-complete requires all selected files present plus a confirmed selection; task1_complete remains false because HDFS and quality evidence still need verification.

Do not commit raw files or compressed datasets. Review the small inventory before committing it. Commit hashes and relative paths, not credentials or private local paths.

## 4. Stage originals in HDFS
Once personal AWS access is resolved, create separate locations for:
- /user/hadoop/corpus/raw/prices
- /user/hadoop/corpus/raw/gdelt
- /user/hadoop/corpus/raw/sec
- /user/hadoop/corpus/raw/wikinews
- /user/hadoop/corpus/expanded/gdelt

Transfer files, verify matching byte sizes/hashes before and after staging, and retain an HDFS listing per source. Keep GDELT ZIP originals; expand separate tab-delimited copies for distributed parsing. XML history processing must respect page/revision boundaries.

## 5. Complete the raw-quality audit
| Source | Checks and evidence |
|---|---|
| Prices | Actual row/series/date counts, missing/invalid values, OHLC consistency, exact and conflicting duplicates, calendar coverage |
| GDELT | Expected versus present archive days, archive integrity, delimiter/field counts, parsed/rejected rows, duplicate identifiers, missing tone/geography, event versus addition dates |
| SEC | Supplied versus present accessions, unique CIKs, form/date coverage, checksum/size, encoding, HTML/SGML/XML content, empty/truncated/error-response files and document units |
| Wikinews | Both parts accounted for, bzip2/XML integrity, namespaces, page/revision IDs and timestamps, revision/text coverage in 2013-2017, duplicates and missing/deleted text |

Inspect the originals; preserve questionable observations and provenance. Do not clean, filter or overwrite them in place. Reconcile raw file/record units with later accepted/rejected outputs.

## 6. Task 1 completion checklist
- [ ] Exact selected inputs for all four sources are resolved.
- [ ] All originals present, with byte sizes, acquisition records and fingerprints.
- [ ] Publisher checksums compared where available.
- [ ] Corpus inventory distinguishes reference from measured counts.
- [ ] Data dictionaries document native IDs, schemas, units and time semantics.
- [ ] Raw-quality checks and limitations recorded for every source.
- [ ] Original corpus staged in HDFS on EMR with dated verification evidence.
- [ ] Reacquisition/rerun instructions and issued workload settings recorded.

## Source/access references
- Project Instructions.pdf, Task 1 and cloud constraints; all-four scope clarified by user.
- https://data.gdeltproject.org/events/
- https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data
- https://dumps.wikimedia.org/enwikinews/20261001/
- https://wikitech.wikimedia.org/wiki/Legacy_content_dumps_sunset
- Candidate listing: https://openbsd.c3sl.ufpr.br/wikipedia/enwikinews/20261001/
