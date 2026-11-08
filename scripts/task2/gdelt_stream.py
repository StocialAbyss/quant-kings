"""Hadoop Streaming archive mapper and daily reducer; standard library only."""
import argparse
from collections import defaultdict
from datetime import datetime
from functools import lru_cache
import base64
import hashlib
import io
import itertools
import json
import math
import os
import subprocess
import sys
import zipfile


@lru_cache(maxsize=4096)
def valid_day(value):
    try:
        return len(value) == 8 and datetime.strptime(value, "%Y%m%d").strftime("%Y%m%d") == value
    except (ValueError, TypeError):
        return False


def inspect_line(raw, archive, line_number):
    fields = raw.rstrip(b"\r\n").split(b"\t")
    reasons = []
    if len(fields) != 58:
        reasons.append("field_count")
    else:
        if not fields[0].isdigit() or int(fields[0]) <= 0:
            reasons.append("event_id")
        for index, name in [(1, "event_date"), (56, "dateadded")]:
            if not valid_day(fields[index].decode("ascii", errors="replace")):
                reasons.append(name)
        if fields[25] not in (b"0", b"1"):
            reasons.append("root_flag")
        if not fields[26].isdigit():
            reasons.append("event_code")
        if fields[29] not in (b"1", b"2", b"3", b"4"):
            reasons.append("quadclass")
        for index, name, limit in [(30, "goldstein", 10), (34, "tone", 100)]:
            try:
                value = float(fields[index])
                if not math.isfinite(value) or abs(value) > limit:
                    reasons.append(name)
            except ValueError:
                reasons.append(name)
        for index, name in [(31, "mentions"), (32, "sources"), (33, "articles")]:
            if not fields[index].isdigit():
                reasons.append(name)
    if reasons:
        return None, {"record_type": "rejected", "archive": archive, "line_number": line_number,
                      "reasons": ",".join(reasons), "raw_base64": base64.b64encode(raw).decode(),
                      "raw_sha256": hashlib.sha256(raw).hexdigest()}
    return fields, None


def archive_records(content, archive):
    groups = defaultdict(lambda: {"events": 0, "tone_sum": 0.0, "goldstein_sum": 0.0,
                                  "mentions": 0, "sources": 0, "articles": 0, "backfills": 0,
                                  "conflict_events": 0})
    total = rejected = 0
    with zipfile.ZipFile(io.BytesIO(content)) as source:
        members = [m for m in source.infolist() if not m.is_dir()]
        if len(members) != 1:
            raise ValueError("Expected one TSV member: " + archive)
        with source.open(members[0]) as stream:
            for total, raw in enumerate(stream, 1):
                fields, bad = inspect_line(raw, archive, total)
                if bad:
                    rejected += 1
                    yield "R|%s|%012d" % (archive, total), bad
                    continue
                added = fields[56].decode()
                if added != archive[:8]:
                    raise ValueError("DATEADDED/archive mismatch: " + archive)
                group = groups[(added, fields[28].decode(), fields[29].decode())]
                group["events"] += 1
                group["tone_sum"] += float(fields[34])
                group["goldstein_sum"] += float(fields[30])
                for index, name in [(31, "mentions"), (32, "sources"), (33, "articles")]:
                    group[name] += int(fields[index])
                group["backfills"] += fields[1] < fields[56]
                group["conflict_events"] += fields[29] in (b"3", b"4")
    for (day, root_code, quadclass), counts in groups.items():
        yield "D|" + day, dict(counts, root_code=root_code, quadclass=quadclass)
    yield "A|" + archive, {"record_type": "audit", "archive": archive,
                            "archive_date": archive[:8], "raw_rows": total,
                            "accepted_rows": total - rejected, "rejected_rows": rejected,
                            "category_partials": len(groups)}


def mapper(lines, output):
    for line in lines:
        path = line.strip()
        if not path:
            continue
        if "\t" in path and path.split("\t", 1)[0].isdigit():
            path = path.split("\t", 1)[1]
        if not path.startswith("/user/hadoop/quant-kings/raw/gdelt/archives/") or not path.endswith(".zip"):
            raise ValueError("Unexpected archive path: " + path)
        env = dict(os.environ, HADOOP_HEAPSIZE="256", HADOOP_CLIENT_OPTS="-Xmx256m")
        content = subprocess.check_output(["hdfs", "dfs", "-cat", path], env=env)
        for key, value in archive_records(content, path.rsplit("/", 1)[-1]):
            output.write(key + "\t" + json.dumps(value, separators=(",", ":")) + "\n")


def reducer(lines, output):
    def pairs():
        for line in lines:
            key, value = line.rstrip("\n").split("\t", 1)
            yield key, json.loads(value)
    for key, rows in itertools.groupby(pairs(), lambda item: item[0]):
        if key.startswith("D|"):
            values = [item[1] for item in rows]
            names = ["events", "tone_sum", "goldstein_sum", "mentions", "sources", "articles", "backfills", "conflict_events"]
            result = {name: sum(v[name] for v in values) for name in names}
            result.update(record_type="daily", archive_date=key[2:], category_partials=len(values))
            output.write(json.dumps(result, separators=(",", ":")) + "\n")
        else:
            for _, value in rows:
                output.write(json.dumps(value, separators=(",", ":")) + "\n")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["mapper", "reducer"])
    args = parser.parse_args()
    (mapper if args.mode == "mapper" else reducer)(sys.stdin, sys.stdout)


if __name__ == "__main__":
    main()
