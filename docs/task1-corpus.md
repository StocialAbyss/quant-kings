# Task 1: build a four-source raw corpus

## Scope
Task 1 includes ALL FOUR sources, following the user's clarification of the teaching requirement. Later modelling uses selected stock/GDELT inputs. Inclusion in the corpus does not mean every field or source must become a predictive feature.

| Source | Required raw scope / reference from brief | Current evidence |
|---|---|---|
| Prices | Entire supplied daily OHLCV snapshot, 2013–2017 | Local file independently checked: 29,580,549 bytes, SHA-256 recorded in stock source record |
| GDELT Events | Daily archives 2015-07-01 through 2017-06-30; 731 planned files | URLs can be enumerated; local acquisition not yet established |
| SEC EDGAR | Issued original 10-K/10-Q selection; reference 311 filings / 303 issuers, 2013–2017 | Exact accession/file manifest missing |
| Wikinews | Two issued October 2026 history dumps; retain originals, later inspect 2013–2017 revisions | Candidate filenames identified; exact selection/checksums and local bytes unconfirmed |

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

### SEC dependency
Obtain the lecturer's exact ZIP/list/accession manifest. data/sec-filings.csv is deliberately header-only. Each selected source file needs CIK, accession, form, filed date, official URL and a unique data/raw/sec/... destination; expected SHA-256 can be left blank until verified.

Do not fill it with an arbitrary sample to match the reference count. When the exact selection is established, document it and set selection_confirmed to true in config/corpus-sources.json. The helper refuses SEC downloads while unconfirmed.

For an approved manifest, use your actual project contact in the declared User-Agent:
~~~powershell
python scripts/corpus.py download --source sec --all --sec-user-agent "SIT corpus project your-real-email@example.com"
~~~
Replace the example email; it is not a valid project identity. The downloader is sequential and spaces SEC requests by one second. Respect SEC fair-access instructions and retry 403/429 responses only after resolving the cause.

### Wikinews dependency and access issue
The two candidate parts in config/corpus-sources.json are:
- enwikinews-20261001-pages-meta-history1.xml-p1p481753.bz2
- enwikinews-20261001-pages-meta-history1.xml-p481754p3096188.bz2

Confirm these against the exact issued files/checksums before setting selection_confirmed true. The official October legacy endpoint was inaccessible during checking. Wikimedia documents a scheduled legacy-dump brownout from 26–31 October 2026.

Use a lecturer-provided copy if available. A mirror copy can be considered only with the same snapshot/files and matching publisher checksums, recording both canonical and actual acquisition source. Do not silently replace the history corpus with current articles, a newer dump or revision metadata without article text. Automatic downloads remain blocked until confirmed.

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
| Wikinews | Both parts accounted for, bzip2/XML integrity, namespaces, page/revision IDs and timestamps, revision/text coverage in 2013–2017, duplicates and missing/deleted text |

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
