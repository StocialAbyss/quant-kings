#!/usr/bin/env python3
"""Price audit reducer (Hadoop Streaming).

Receives rows sorted by (ticker, date). For every raw row it emits one
classified record, so raw rows = accepted + rejected + out_of_scope.

Output TSV (no header; \\N = NULL for Hive):
  ticker, trade_date, open, high, low, close, volume,
  status         ACCEPTED | REJECTED | OUT_OF_SCOPE
  reason_codes   rejection reasons, '|'-separated, \\N if none
  flags          non-rejecting review flags, '|'-separated, \\N if none
  prev_close     close of the previous ACCEPTED row of the same ticker
  overnight_gap  open / prev_close - 1
  next_gap       overnight_gap of the next ACCEPTED row (for spike-reversal review)

Rejection rules match the Task 1 audit (docs/task1-quality-audit-20261030.md).
Review flags never delete data; they feed the manual event review.
"""
import math
import sys
from collections import Counter
from datetime import date as Date

SCOPE_START, SCOPE_END = "2013-02-08", "2017-12-29"
JUMP_THRESHOLD = 0.25          # |open/prev_close - 1| that triggers review
NULL = "\\N"
counters = Counter()


def num(s):
    try:
        x = float(s)
    except ValueError:
        return None
    return x if math.isfinite(x) else None


def valid_date(s):
    try:
        Date.fromisoformat(s)
        return len(s) == 10
    except ValueError:
        return False


def fmt(x):
    return NULL if x is None else repr(round(x, 10))


class Ticker:
    """Buffers rows after the last ACCEPTED row so its next_gap can be filled
    in, while keeping output in date order."""

    def __init__(self):
        self.prev_close = None
        self.last_key = None
        self.queue = []          # [held accepted record, later non-accepted...]

    def hold(self, rec):
        self.queue.append(rec)

    def flush(self, next_gap=None):
        if self.queue and self.queue[0][7] == "ACCEPTED":
            rec = self.queue[0]
            rec[-1] = fmt(next_gap)
            if (next_gap is not None and "JUMP_REVIEW" in rec[9]
                    and rec[11] != NULL):
                gap = float(rec[11])
                if gap * next_gap < 0 and abs(next_gap) > 0.5 * abs(gap):
                    rec[9] = rec[9] + "|SPIKE_REVERSAL"
                    counters["flag_SPIKE_REVERSAL"] += 1
        for rec in self.queue:
            print("\t".join(rec))
        self.queue = []


def emit(fields, status, reasons, flags, prev_close=None, gap=None):
    counters["status_" + status] += 1
    for r in reasons:
        counters["reason_" + r] += 1
    for f in flags:
        counters["flag_" + f] += 1
    return fields + [status, "|".join(reasons) or NULL, "|".join(flags) or NULL,
                     fmt(prev_close), fmt(gap), NULL]


state = Ticker()
current = None

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t")
    parts = (parts + [""] * 7)[:7]
    name, d, o, h, l, c, v = parts
    if name != current:
        state.flush()
        state, current = Ticker(), name

    reasons, flags = [], []
    if not name:
        reasons.append("MISSING_TICKER")
    if not valid_date(d):
        reasons.append("BAD_DATE")
    elif (name, d) == state.last_key:
        reasons.append("DUPLICATE_KEY")
    state.last_key = (name, d)

    in_scope = valid_date(d) and SCOPE_START <= d <= SCOPE_END
    po, ph, pl, pc, pv = (num(x) for x in (o, h, l, c, v))
    if None in (po, ph, pl, pc):
        reasons.append("MISSING_NUMERIC")
    elif min(po, ph, pl, pc) <= 0:
        reasons.append("NONPOSITIVE_PRICE")
    elif not (pl <= min(po, pc) and ph >= max(po, pc)):
        reasons.append("OHLC_INCONSISTENT")
    if pv is None or pv != int(pv):
        reasons.append("BAD_VOLUME")
    elif pv < 0:
        reasons.append("NEGATIVE_VOLUME")
    elif pv == 0:
        flags.append("ZERO_VOLUME")

    fields = [name, d, o or NULL, h or NULL, l or NULL, c or NULL, v or NULL]
    if valid_date(d) and not in_scope:
        state.hold(emit(fields, "OUT_OF_SCOPE", reasons, flags))
        continue
    if reasons:
        state.hold(emit(fields, "REJECTED", reasons, flags))
        continue

    gap = None if state.prev_close is None else po / state.prev_close - 1
    state.flush(next_gap=gap)
    if gap is not None and abs(gap) > JUMP_THRESHOLD:
        flags.append("JUMP_REVIEW")
    state.hold(emit(fields, "ACCEPTED", reasons, flags, state.prev_close, gap))
    state.prev_close = pc

state.flush()
for k, n in sorted(counters.items()):
    sys.stderr.write(f"reporter:counter:price_audit,{k},{n}\n")
