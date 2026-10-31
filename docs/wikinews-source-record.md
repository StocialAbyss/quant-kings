# Completed follow-up: 30 October 2026

The access-check record below predates acquisition. Both selected dumps are now staged and fully parsed: 265,900 pages, 1,954,230 revisions and 90,053 namespace-0 revisions dated 2013-2017. Acquisition SHA-256 receipts matched HDFS bytes; XML/revision checks completed. Mirrored checksum metadata is still not independent publisher authentication. See [the final audit](task1-quality-audit-20261030.md). The earlier pending statements apply only to the initial access check.

---

# Wikinews October 2026 acquisition source

Source-access check date: 29 October 2026. No full archive download is claimed by this record.

The required snapshot remains English Wikinews 20261001, complete page/revision history. Wikimedia's legacy-dump sunset notice schedules unavailability on the canonical download endpoint during 26-31 October 2026. C3SL appears in Wikimedia's current dump mirror list. Its HTTPS archive endpoints answered bounded byte-range requests with HTTP 206, expected total sizes and the bzip2 signature BZh for both parts.

| History part suffix | Exact bytes | Expected MD5 from mirrored metadata |
|---|---:|---|
| pages-meta-history1.xml-p1p481753.bz2 | 482143381 | ca4d73dd09999ca7d6ed0b1bda4cb50c |
| pages-meta-history1.xml-p481754p3096188.bz2 | 179859131 | e5f379f253734a6a118d17e807bf93ca |

Prefix both suffixes with enwikinews-20261001-. The total is 662002512 bytes. The mirrored SHA-1 list also reports ac16df847d16b7898e9c5169617429148e9d9103 and 2b3c46906f3499cc47a7071acdcb777b0556b1af respectively; the downloader uses MD5 for comparison and independently records local SHA-256.

Canonical base: https://dumps.wikimedia.org/enwikinews/20261001/

Actual configured acquisition base: https://wikipedia.c3sl.ufpr.br/enwikinews/20261001/

Metadata was successfully retrieved from C3SL's alternate host/path:
- https://openbsd.c3sl.ufpr.br/wikipedia/enwikinews/20261001/enwikinews-20261001-md5sums.txt
- https://openbsd.c3sl.ufpr.br/wikipedia/enwikinews/20261001/enwikinews-20261001-sha1sums.txt
- https://openbsd.c3sl.ufpr.br/wikipedia/enwikinews/20261001/dumpstatus.json

Checksums and sizes agreed between the mirror's checksum lists and dumpstatus.json. These copies are on the same mirror infrastructure; independent canonical metadata verification remains unavailable. Do not describe this as an independent authentication check or as completed local archive/XML validation.

References:
- https://meta.wikimedia.org/wiki/Mirroring_Wikimedia_project_XML_dumps
- https://wikitech.wikimedia.org/wiki/Legacy_content_dumps_sunset

After acquisition, retain each receipt alongside the raw archive. Receipts identify canonical URL, actual URL, resolved URL, timestamps, measured bytes, expected MD5 and measured SHA-256. Preserve the originals; later audit revision timestamps, namespaces, text availability, duplicates and 2013-2017 coverage using distributed tools.
