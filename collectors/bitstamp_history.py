"""Bitstamp BTC/USD 1-minute historical CSV (github.com/ff137/bitstamp-btcusd-minute-data).

Isolated, offline module: reads a local copy of the CSV(.gz), validates and classifies every row.
No network, no database. Rows are returned as `HistoricalCandle`s with exact Decimal values.

Source facts (verified 2026-10-29 on commit dc73ca7 of the source repository):
  * header `timestamp,open,high,low,close,volume`; `timestamp` = UTC open time in seconds,
    candle = [timestamp, timestamp + 60 s); one row for every minute (complete grid).
  * rows up to 1736208000 (2025-01-07) derive from the Kaggle dataset "Bitcoin Historical Data"
    (Zielak, v706, CC BY-SA 4.0); later rows from the public Bitstamp API (CC BY 4.0).
  * minutes without trades were filled with a flat candle at the previous close and volume 0:
    such rows are NOT observations and are classified `synthetic_flat` here.
Classification (volume = base asset BTC):
  observed          volume > 0                                   -> real trades in that minute
  synthetic_flat    volume = 0, open=high=low=close=previous close -> filler, no trade evidence
  zero_volume_flat  volume = 0, flat, but no / different previous close (e.g. the first row)
  zero_volume_range volume = 0 but high > low (a price range without trades: suspicious)
Rejected (never returned): unparsable or non-finite numbers, non-minute-aligned or non-increasing
timestamps, non-positive prices, high/low inconsistent with open/close, negative volume, more than
8 decimals. Exact duplicate rows are dropped and counted; conflicting duplicates are rejected.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import io
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

SOURCE_CODE = "bitstamp"
SYMBOL = "BTCUSD"
BASE_ASSET = "BTC"
QUOTE_ASSET = "USD"
PARSER_VERSION = "bitstamp-csv/1"
EXPECTED_HEADER = ("timestamp", "open", "high", "low", "close", "volume")
MAX_SCALE = 8
MINUTE_S = 60

OBSERVED = "observed"
SYNTHETIC_FLAT = "synthetic_flat"
ZERO_VOLUME_FLAT = "zero_volume_flat"
ZERO_VOLUME_RANGE = "zero_volume_range"
CANDLE_TYPES = (OBSERVED, SYNTHETIC_FLAT, ZERO_VOLUME_FLAT, ZERO_VOLUME_RANGE)


@dataclass(frozen=True)
class HistoricalCandle:
    period_start: int  # epoch seconds, UTC, minute aligned
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    candle_type: str
    provenance_flag: str | None = None  # e.g. suspected_outage from the source's sidecar

    @property
    def is_observation(self) -> bool:
        return self.candle_type == OBSERVED

    def canonical(self) -> str:
        """Stable text form used for content hashes (independent of file encoding)."""
        return "|".join((str(self.period_start), _canon(self.open), _canon(self.high),
                         _canon(self.low), _canon(self.close), _canon(self.volume),
                         self.candle_type, self.provenance_flag or ""))


@dataclass(frozen=True)
class SourceFile:
    path: str
    sha256: str
    size_bytes: int
    source_url: str
    source_version: str
    license: str
    attribution: str


@dataclass
class ParseReport:
    rows_read: int = 0
    accepted: int = 0
    by_type: Counter = field(default_factory=Counter)
    rejected: Counter = field(default_factory=Counter)
    reject_examples: list[str] = field(default_factory=list)
    exact_duplicates: int = 0
    missing_minutes: int = 0
    gaps: list[tuple[int, int]] = field(default_factory=list)  # [start, end) epoch seconds
    first_ts: int | None = None
    last_ts: int | None = None

    def reject(self, reason: str, line_no: int, raw: list[str]) -> None:
        self.rejected[reason] += 1
        if len(self.reject_examples) < 20:
            self.reject_examples.append(f"line {line_no}: {reason}: {','.join(raw)[:120]}")


def _canon(d: Decimal) -> str:
    return format(d.normalize(), "f")


def sha256_file(path: str | Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while block := fh.read(chunk):
            h.update(block)
    return h.hexdigest()


def describe_source(path: str | Path, *, source_url: str, source_version: str,
                    license: str, attribution: str,
                    expected_sha256: str | None = None) -> SourceFile:
    """Checksum + provenance of a downloaded file; fails if the checksum is not the expected one."""
    p = Path(path)
    digest = sha256_file(p)
    if expected_sha256 and digest != expected_sha256:
        raise ValueError(f"{p.name}: sha256 {digest} != expected {expected_sha256}")
    return SourceFile(str(p), digest, p.stat().st_size, source_url, source_version, license,
                      attribution)


def load_provenance(path: str | Path) -> list[tuple[int, int, str]]:
    """Sidecar intervals [start, end) with their flag, sorted by start."""
    out = []
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            start, end = int(row["start_timestamp"]), int(row["end_timestamp"])
            if end <= start or start % MINUTE_S or end % MINUTE_S:
                raise ValueError(f"bad provenance interval {row}")
            out.append((start, end, row["flag"]))
    return sorted(out)


def _open_text(path: str | Path) -> io.TextIOBase:
    if str(path).endswith(".gz"):
        return io.TextIOWrapper(gzip.open(path, "rb"), encoding="utf-8", newline="")
    return open(path, encoding="utf-8", newline="")


def _number(text: str) -> Decimal:
    value = Decimal(text.strip())
    if not value.is_finite():
        raise InvalidOperation("not finite")
    return value


def _scale(value: Decimal) -> int:
    exponent = value.normalize().as_tuple().exponent
    return max(0, -exponent) if isinstance(exponent, int) else 0


def iter_candles(path: str | Path, report: ParseReport, *, start: int | None = None,
                 end: int | None = None,
                 provenance: list[tuple[int, int, str]] | None = None,
                 previous: HistoricalCandle | None = None
                 ) -> Iterator[HistoricalCandle]:
    """Validated, classified candles with start <= period_start < end, in time order.

    `previous` is the last candle of a preceding file (e.g. the bulk file before the daily
    updates file), so classification and gap detection continue across the file boundary.
    """
    intervals = list(provenance or [])
    iv = 0
    prev: HistoricalCandle | None = previous
    prev_raw: tuple[str, ...] | None = None
    gap_anchor = previous is not None  # True once prev is a reported row (gaps in range only)
    with _open_text(path) as fh:
        reader = csv.reader(fh)
        header = tuple(next(reader, ()))
        if header != EXPECTED_HEADER:
            raise ValueError(f"unexpected header {header!r}, expected {EXPECTED_HEADER!r}")
        for line_no, raw in enumerate(reader, start=2):
            if not raw:
                continue
            if len(raw) != 6:
                report.rows_read += 1
                report.reject("column_count", line_no, raw)
                continue
            try:
                ts = int(raw[0])
                o, h, lo, c, v = (_number(x) for x in raw[1:])
            except (ValueError, InvalidOperation):
                report.rows_read += 1
                report.reject("unparsable", line_no, raw)
                continue
            if end is not None and ts >= end:
                break
            if start is not None and ts < start:
                # Not reported, but remembered: the first row in range needs the previous close.
                prev = HistoricalCandle(ts, o, h, lo, c, v, OBSERVED)
                prev_raw = tuple(raw)
                gap_anchor = False
                continue
            report.rows_read += 1
            if ts % MINUTE_S:
                report.reject("not_minute_aligned", line_no, raw)
                continue
            if prev is not None and ts <= prev.period_start:
                if ts == prev.period_start and tuple(raw) == prev_raw:
                    report.exact_duplicates += 1
                else:
                    report.reject("duplicate_conflict" if ts == prev.period_start
                                  else "out_of_order", line_no, raw)
                continue
            if min(o, h, lo, c) <= 0:
                report.reject("non_positive_price", line_no, raw)
                continue
            if h < max(o, c, lo) or lo > min(o, c, h):
                report.reject("ohlc_inconsistent", line_no, raw)
                continue
            if v < 0:
                report.reject("negative_volume", line_no, raw)
                continue
            if max(_scale(x) for x in (o, h, lo, c, v)) > MAX_SCALE:
                report.reject("too_many_decimals", line_no, raw)
                continue
            if v > 0:
                kind = OBSERVED
            elif h > lo:
                kind = ZERO_VOLUME_RANGE
            elif prev is not None and o == prev.close:
                kind = SYNTHETIC_FLAT
            else:
                kind = ZERO_VOLUME_FLAT
            while iv < len(intervals) and intervals[iv][1] <= ts:
                iv += 1
            flag = intervals[iv][2] if iv < len(intervals) and intervals[iv][0] <= ts else None
            if prev is not None and gap_anchor and ts - prev.period_start > MINUTE_S:
                report.gaps.append((prev.period_start + MINUTE_S, ts))
                report.missing_minutes += (ts - prev.period_start) // MINUTE_S - 1
            candle = HistoricalCandle(ts, o, h, lo, c, v, kind, flag)
            report.accepted += 1
            report.by_type[kind] += 1
            if report.first_ts is None:
                report.first_ts = ts
            report.last_ts = ts
            prev, prev_raw, gap_anchor = candle, tuple(raw), True
            yield candle


def utc(ts: int) -> datetime:
    return datetime.fromtimestamp(ts, UTC)
