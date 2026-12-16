"""Daily BTC/USD reference price from several venues (design decision 2026-10-29).

Until 2018 Node1 keeps only a DAILY reference for on-chain analysis (minute reference from 2018
later). Rules:
  * per venue, a daily bar is built from OBSERVED data only (minutes with trades, or trades);
    a day without any observation has no bar (never invented, never 0);
  * reference price of a UTC day = arithmetic mean of the venues' daily closes (owner rule:
    "where a day comes from two sources, take their average"); one venue -> its close;
  * a day without any venue observation (inside the covered range) gets the mean of the nearest
    previous and next reference prices, flagged `interpolated` (rule 2026-10-29) – it is
    marked as not observed (no sources) so analyses can leave it out;
  * if the venues disagree by more than DIVERGENCE, or a single venue's day jumps and reverts,
    the day is flagged and listed for investigation with a likely reason;
  * investigated days are recorded in a reviews file
    (config/historical/daily_reference_reviews.csv):
    action `exclude` drops that venue's close for the day (rule 2026-10-29: a stale close
    caused by a data gap is excluded, flag `excluded_stale_close`), action `keep` keeps it and
    adds the review flag (e.g. `reviewed_premium`) so the finding is not reported again.
"""
from __future__ import annotations

import csv
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

from collectors.bitstamp_history import HistoricalCandle

METHOD_VERSION = "daily-mean-closes/1"  # changes whenever a rule below changes
DIVERGENCE = Decimal("0.05")       # max/min spread of venue closes, relative to the mean
SPIKE_MOVE = Decimal("0.25")       # single-venue close this far from both neighbouring days ...
SPIKE_NEIGHBOURS = Decimal("0.10")  # ... while the neighbours agree within this
THIN_MINUTES = 60                  # fewer observed minutes than this = thin trading day
STALE_S = 3600                     # last trade this long before midnight = stale close
MTGOX_TROUBLE_FROM = date(2013, 6, 20)  # USD withdrawals suspended -> premium vs other venues
Q = Decimal("0.00000001")


@dataclass(frozen=True)
class DailyBar:
    source: str
    day: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    base_volume: Decimal
    observed_minutes: int | None = None  # minutes with trades (None if unknown)
    trades: int | None = None
    last_trade_at: int | None = None  # epoch seconds of the day's last trade (None if unknown)


@dataclass(frozen=True)
class ReferenceDay:
    day: date
    price: Decimal
    sources: dict  # source -> close
    spread: Decimal  # (max - min) / mean, 0 for one source
    flags: tuple[str, ...] = ()

    @property
    def n_sources(self) -> int:
        return len(self.sources)


@dataclass(frozen=True)
class Review:
    day: date
    source: str
    action: str  # exclude | keep
    flag: str
    reason: str


def load_reviews(path) -> dict[tuple[date, str], Review]:
    out = {}
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            r = Review(date.fromisoformat(row["day"]), row["source"], row["action"],
                       row["flag"], row["reason"])
            if r.action not in ("exclude", "keep") or not r.flag or not r.reason:
                raise ValueError(f"bad review row {row}")
            if (r.day, r.source) in out:
                raise ValueError(f"duplicate review {r.day} {r.source}")
            out[(r.day, r.source)] = r
    return out


@dataclass(frozen=True)
class Finding:
    day: date
    kind: str  # divergent | spike
    detail: str
    likely_reason: str


def _day(ts: int) -> date:
    return datetime.fromtimestamp(ts, UTC).date()


def daily_from_candles(candles: Iterable[HistoricalCandle], source: str) -> list[DailyBar]:
    """Daily bars from 1m candles; only observed minutes count (fillers are ignored)."""
    out: list[DailyBar] = []
    cur: dict | None = None
    for c in candles:
        if not c.is_observation:
            continue
        d = _day(c.period_start)
        if cur is None or cur["day"] != d:
            if cur is not None:
                out.append(DailyBar(source, **cur))
            cur = {"day": d, "open": c.open, "high": c.high, "low": c.low, "close": c.close,
                   "base_volume": Decimal(0), "observed_minutes": 0}
        cur["high"] = max(cur["high"], c.high)
        cur["low"] = min(cur["low"], c.low)
        cur["close"] = c.close
        cur["base_volume"] += c.volume
        cur["observed_minutes"] += 1
        cur["last_trade_at"] = c.period_start + 59
    if cur is not None:
        out.append(DailyBar(source, **cur))
    return out


def daily_from_trades(trades: Iterable[tuple[int, Decimal, Decimal]], source: str
                      ) -> list[DailyBar]:
    """Daily bars from (epoch seconds, price, amount) trades in time order."""
    out: list[DailyBar] = []
    cur: dict | None = None
    minutes: set = set()
    for ts, price, amount in trades:
        d = _day(ts)
        if cur is None or cur["day"] != d:
            if cur is not None:
                out.append(DailyBar(source, observed_minutes=len(minutes), **cur))
            cur = {"day": d, "open": price, "high": price, "low": price, "close": price,
                   "base_volume": Decimal(0), "trades": 0}
            minutes = set()
        cur["high"] = max(cur["high"], price)
        cur["low"] = min(cur["low"], price)
        cur["close"] = price
        cur["base_volume"] += amount
        cur["trades"] += 1
        cur["last_trade_at"] = ts
        minutes.add(ts // 60)
    if cur is not None:
        out.append(DailyBar(source, observed_minutes=len(minutes), **cur))
    return out


def build_reference(series: dict[str, list[DailyBar]],
                    reviews: dict[tuple[date, str], Review] | None = None) -> list[ReferenceDay]:
    reviews = reviews or {}
    by_day: dict[date, dict[str, DailyBar]] = defaultdict(dict)
    for source, bars in series.items():
        for b in bars:
            if b.day in by_day and source in by_day[b.day]:
                raise ValueError(f"{source}: two bars for {b.day}")
            by_day[b.day][source] = b
    out = []
    for d in sorted(by_day):
        review_flags = []
        for (rd, src), rv in sorted(reviews.items()):
            if rd != d or src not in by_day[d]:
                continue
            review_flags.append(rv.flag)
            if rv.action == "exclude":
                if len(by_day[d]) == 1:
                    raise ValueError(f"review {d} {src}: cannot exclude the only venue")
                del by_day[d][src]
        closes = {s: b.close for s, b in sorted(by_day[d].items())}
        mean = sum(closes.values()) / len(closes)
        spread = (max(closes.values()) - min(closes.values())) / mean
        if spread > DIVERGENCE:
            # a stale close (data gap / no late trades) is excluded. Applied only on
            # divergent days and only when another venue traded in the day's last hour.
            day_end = int(datetime(d.year, d.month, d.day, tzinfo=UTC).timestamp()) + 86400
            fresh = [s for s, b in by_day[d].items()
                     if b.last_trade_at is not None and b.last_trade_at >= day_end - STALE_S]
            stale = [s for s, b in by_day[d].items()
                     if b.last_trade_at is not None and b.last_trade_at < day_end - STALE_S]
            if fresh and stale:
                for s in stale:
                    review_flags.append(f"auto_excluded_stale_close:{s}")
                    del by_day[d][s]
                closes = {s: b.close for s, b in sorted(by_day[d].items())}
                mean = sum(closes.values()) / len(closes)
                spread = (max(closes.values()) - min(closes.values())) / mean
        flags = ["single_source"] if len(closes) == 1 else []
        mins = [b.observed_minutes for b in by_day[d].values()]
        if all(m is not None and m < THIN_MINUTES for m in mins):
            flags.append("thin")
        if spread > DIVERGENCE:
            flags.append("divergent")
        flags += review_flags
        out.append(ReferenceDay(d, mean.quantize(Q), closes, spread.quantize(Q), tuple(flags)))
    return fill_missing_days(out)


def fill_missing_days(reference: list[ReferenceDay]) -> list[ReferenceDay]:
    """Days without any venue get mean(previous observed day, next observed day), flagged."""
    out: list[ReferenceDay] = []
    for r in reference:
        if out:
            prev = out[-1]
            gap = (r.day - prev.day).days - 1
            if gap > 0:
                price = ((prev.price + r.price) / 2).quantize(Q)
                for k in range(1, gap + 1):
                    out.append(ReferenceDay(prev.day + timedelta(days=k), price, {}, Decimal(0),
                                            ("interpolated", f"gap_days_{gap}")))
        out.append(r)
    return out


def _when(b: DailyBar) -> str:
    last = (datetime.fromtimestamp(b.last_trade_at, UTC).strftime("last %H:%M")
            if b.last_trade_at is not None else "last ?")
    mins = f", {b.observed_minutes} min" if b.observed_minutes is not None else ""
    return last + mins


def _reason(day: date, bars: dict[str, DailyBar]) -> str:
    reasons = []
    for s, b in sorted(bars.items()):
        if b.observed_minutes is not None and b.observed_minutes < THIN_MINUTES:
            reasons.append(f"thin trading on {s} ({b.observed_minutes} min with trades)")
    if "mtgox" in bars and day >= MTGOX_TROUBLE_FROM:
        reasons.append("Mt.Gox premium (USD withdrawals suspended from 2013-06-20)")
    return "; ".join(reasons) or "unexplained - check news/exchange status manually"


def investigate(reference: list[ReferenceDay], series: dict[str, list[DailyBar]]
                ) -> list[Finding]:
    bars = {(b.source, b.day): b for bars_ in series.values() for b in bars_}
    out: list[Finding] = []
    for r in reference:
        if "divergent" in r.flags and not any(f.startswith("reviewed") for f in r.flags):
            day_bars = {s: bars[(s, r.day)] for s in r.sources}
            detail = ", ".join(f"{s} {c} ({_when(day_bars[s])})" for s, c in r.sources.items())
            out.append(Finding(r.day, "divergent", f"spread {100 * r.spread:.1f}%: {detail}",
                               _reason(r.day, day_bars)))
    for source, src_bars in series.items():
        by_day = {b.day: b for b in src_bars}
        for b in src_bars:
            prev, nxt = by_day.get(b.day - timedelta(days=1)), by_day.get(b.day + timedelta(1))
            if prev is None or nxt is None:
                continue
            if (abs(b.close / prev.close - 1) >= SPIKE_MOVE
                    and abs(b.close / nxt.close - 1) >= SPIKE_MOVE
                    and abs(nxt.close / prev.close - 1) <= SPIKE_NEIGHBOURS):
                out.append(Finding(b.day, "spike",
                                   f"{source} close {b.close} vs {prev.close} / {nxt.close}",
                                   _reason(b.day, {source: b})))
    return sorted(out, key=lambda f: (f.day, f.kind))


@dataclass
class ReferenceSummary:
    days: int = 0
    interpolated: list = field(default_factory=list)
    by_sources: dict = field(default_factory=dict)  # n_sources -> days
    divergent: int = 0
    first: date | None = None
    last: date | None = None
    missing_days: list = field(default_factory=list)


def summarize(reference: list[ReferenceDay]) -> ReferenceSummary:
    s = ReferenceSummary()
    seen = set()
    for r in reference:
        s.days += 1
        s.by_sources[r.n_sources] = s.by_sources.get(r.n_sources, 0) + 1
        s.divergent += "divergent" in r.flags
        if "interpolated" in r.flags:
            s.interpolated.append(r.day)
        seen.add(r.day)
    if reference:
        s.first, s.last = reference[0].day, reference[-1].day
        d = s.first
        while d <= s.last:
            if d not in seen:
                s.missing_days.append(d)
            d += timedelta(days=1)
    return s
