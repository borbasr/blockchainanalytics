"""BTC 1m candles from public venue APIs, saved one UTC day per file (NETWORK; files only).

Used for the minute BTC/USD reference from 2018 (design decision 2026-10-29: venues Binance,
Coinbase, Bitstamp, OKX if data exists). Raw layer only – no reference logic here.

Day file `<out>/<YYYY>/<MM>/<YYYY-MM-DD>.json.gz` (written atomically, so an existing file means
the day is complete and a re-run skips it):
  {"venue", "symbol", "day", "url", "fetched_at", "requests",
   "rows": [[epoch_s, open, high, low, close, base_volume], ...]}   # prices as exact strings
Minutes without trades are absent (venues do not return them); an empty `rows` list means the
venue returned nothing for that day.

Coinbase Exchange: GET /products/BTC-USD/candles?granularity=60&start&end, <= 300 candles per
request with both ends counted -> 4 h windows of 240 minutes; rows [time, low, high, open, close,
volume], newest first. OKX: GET /api/v5/market/history-candles?instId&bar=1m&after=<ms>&limit=100,
returns candles OLDER than `after`, newest first, [ts_ms, o, h, l, c, vol, volCcy, volCcyQuote,
confirm]; only confirmed candles (confirm == "1") are kept.
"""
from __future__ import annotations

import gzip
import json
import os
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

DAY_S = 86400
COINBASE_URL = "https://api.exchange.coinbase.com/products/{symbol}/candles"
COINBASE_WINDOW_S = 4 * 3600
OKX_URL = "https://www.okx.com/api/v5/market/history-candles"
OKX_LIMIT = 100
BITSTAMP_URL = "https://www.bitstamp.net/api/v2/ohlc/{symbol}/"
BITSTAMP_LIMIT = 1000
RETRY_STATUS = {429, 500, 502, 503, 504}


@dataclass
class FetchStats:
    days_written: int = 0
    days_skipped: int = 0  # already on disk
    empty_days: int = 0
    rows: int = 0
    requests: int = 0
    failed_days: list = field(default_factory=list)
    first_day_with_data: date | None = None
    last_day_with_data: date | None = None
    stopped_early: str = ""

    def saw(self, day: date, n: int) -> None:
        if n:
            self.first_day_with_data = min(filter(None, (self.first_day_with_data, day)))
            self.last_day_with_data = max(filter(None, (self.last_day_with_data, day)))
        else:
            self.empty_days += 1


def day_path(out: Path, day: date) -> Path:
    return out / f"{day:%Y}" / f"{day:%m}" / f"{day.isoformat()}.json.gz"


def save_day(out: Path, day: date, payload: dict) -> Path:
    path = day_path(out, day)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    with gzip.open(tmp, "wt", encoding="utf-8") as fh:
        json.dump(payload, fh, separators=(",", ":"))
    os.replace(tmp, path)
    return path


def load_day(path: Path) -> dict:
    with gzip.open(path, "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _num(x) -> str:
    """Exact decimal text of a JSON number/string (parsed with parse_float=Decimal)."""
    d = Decimal(str(x))
    if not d.is_finite():
        raise ValueError(f"not a finite number: {x!r}")
    return format(d.normalize(), "f") if d else "0"


def _check_row(row: list, day_start: int) -> None:
    ts, o, h, lo, c, v = row[0], *(Decimal(x) for x in row[1:])
    if ts % 60 or not day_start <= ts < day_start + DAY_S:
        raise ValueError(f"candle {ts} outside the day / not minute aligned")
    if min(o, h, lo, c) <= 0 or h < max(o, c, lo) or lo > min(o, c, h) or v < 0:
        raise ValueError(f"inconsistent candle {row}")


def _get(client, url: str, params: dict, *, sleep: Callable, tries: int = 6):
    delay = 1.0
    for attempt in range(tries):
        try:
            r = client.get(url, params=params)
        except Exception:  # network error: retried like a 5xx
            if attempt == tries - 1:
                raise
            sleep(delay)
            delay *= 2
            continue
        if r.status_code in RETRY_STATUS and attempt < tries - 1:
            sleep(delay)
            delay *= 2
            continue
        r.raise_for_status()
        return json.loads(r.text, parse_float=Decimal)
    raise RuntimeError("unreachable")


def coinbase_day(client, day: date, *, symbol: str = "BTC-USD", sleep=time.sleep,
                 pace: float = 0.15, now: int | None = None) -> tuple[list, int]:
    now = int(time.time()) if now is None else now
    start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())
    url = COINBASE_URL.format(symbol=symbol)
    rows: dict[int, list] = {}
    requests = 0
    for a in range(start, start + DAY_S, COINBASE_WINDOW_S):
        if a > now:  # the API answers 400 for a window in the future (2026-11-11)
            break
        b = min(a + COINBASE_WINDOW_S - 60, now // 60 * 60)  # inclusive end: <= 240 candles
        data = _get(client, url, {"granularity": 60,
                                  "start": datetime.fromtimestamp(a, UTC).isoformat(),
                                  "end": datetime.fromtimestamp(b, UTC).isoformat()},
                    sleep=sleep)
        requests += 1
        if not isinstance(data, list):
            raise ValueError(f"coinbase: unexpected response {str(data)[:200]}")
        for t, low, high, op, close, vol in data:
            t = int(t)
            if a <= t <= b:
                rows[t] = [t, _num(op), _num(high), _num(low), _num(close), _num(vol)]
        sleep(pace)
    out = [rows[t] for t in sorted(rows)]
    for r in out:
        _check_row(r, start)
    return out, requests


def okx_day(client, day: date, *, symbol: str = "BTC-USDT", sleep=time.sleep,
            pace: float = 0.12, now: int | None = None) -> tuple[list, int]:
    start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())
    after = (start + DAY_S) * 1000
    rows: dict[int, list] = {}
    requests = 0
    while True:
        data = _get(client, OKX_URL, {"instId": symbol, "bar": "1m", "after": str(after),
                                      "limit": str(OKX_LIMIT)}, sleep=sleep)
        requests += 1
        sleep(pace)
        if not isinstance(data, dict) or str(data.get("code")) != "0":
            raise ValueError(f"okx: error response {str(data)[:200]}")
        batch = data.get("data") or []
        if not batch:
            break
        oldest = after
        for ts_ms, o, h, lo, c, vol, *rest in batch:
            ts_ms = int(ts_ms)
            oldest = min(oldest, ts_ms)
            confirmed = not rest or str(rest[-1]) == "1"
            if start * 1000 <= ts_ms < (start + DAY_S) * 1000 and confirmed:
                t = ts_ms // 1000
                rows[t] = [t, _num(o), _num(h), _num(lo), _num(c), _num(vol)]
        if oldest <= start * 1000 or oldest >= after:
            break
        after = oldest
    out = [rows[t] for t in sorted(rows)]
    for r in out:
        _check_row(r, start)
    return out, requests


def bitstamp_day(client, day: date, *, symbol: str = "btcusd", sleep=time.sleep,
                 pace: float = 0.2, now: int | None = None) -> tuple[list, int]:
    """Bitstamp OHLC API (live updating; the history before 2026-10-29 came from file archives).

    Observed 2026-11-11: with `start`, `end` and `limit` the API returns the LAST `limit` candles
    up to `end`. So the day is paged BACKWARDS by `end`, 1000 candles per request, until the
    start of the day is reached. Minutes without trades come back with volume 0 (the readers
    count only volume > 0 as observed).
    """
    start = int(datetime(day.year, day.month, day.day, tzinfo=UTC).timestamp())
    url = BITSTAMP_URL.format(symbol=symbol)
    rows: dict[int, list] = {}
    requests = 0
    end = start + DAY_S - 60
    while end >= start:
        data = _get(client, url, {"step": 60, "limit": BITSTAMP_LIMIT, "start": start,
                                  "end": end, "exclude_current_candle": "true"}, sleep=sleep)
        requests += 1
        sleep(pace)
        try:
            batch = data["data"]["ohlc"]
        except (KeyError, TypeError):
            raise ValueError(f"bitstamp: unexpected response {str(data)[:200]}") from None
        oldest = end + 60
        for c in batch:
            t = int(c["timestamp"])
            oldest = min(oldest, t)
            if start <= t < start + DAY_S:
                rows[t] = [t, _num(c["open"]), _num(c["high"]), _num(c["low"]),
                           _num(c["close"]), _num(c["volume"])]
        if oldest > end or oldest <= start:  # nothing older came back / the day is covered
            break
        end = oldest - 60
    out = [rows[t] for t in sorted(rows)]
    for r in out:
        _check_row(r, start)
    return out, requests


VENUES = {
    "bitstamp": (bitstamp_day, "btcusd", BITSTAMP_URL.format(symbol="btcusd")),
    "coinbase": (coinbase_day, "BTC-USD", COINBASE_URL.format(symbol="BTC-USD")),
    "okx": (okx_day, "BTC-USDT", OKX_URL),
}


def days(first: date, last: date, newest_first: bool) -> Iterator[date]:
    n = (last - first).days + 1
    for i in range(n):
        yield last - timedelta(i) if newest_first else first + timedelta(i)


def fetch_range(venue: str, out: Path, first: date, last: date, *, client, symbol: str = "",
                newest_first: bool = False, stop_after_empty: int = 0,
                log: Callable[[str], None] = print, sleep=time.sleep,
                max_failures: int = 50) -> FetchStats:
    """Fetch every day in [first, last]; days already on disk are skipped (resumable).

    newest_first + stop_after_empty: walk back in time and stop after that many consecutive
    empty days once data has been seen (the venue's history has ended), or after that many empty
    days at the very start (no data at all).
    """
    fn, default_symbol, url = VENUES[venue]
    symbol = symbol or default_symbol
    stats = FetchStats()
    empty_run = 0
    for d in days(first, last, newest_first):
        path = day_path(out, d)
        if path.exists():
            n = len(load_day(path)["rows"])
            stats.days_skipped += 1
        else:
            try:
                rows, req = fn(client, d, symbol=symbol, sleep=sleep)
            except Exception as exc:  # recorded, the run continues with the next day
                stats.failed_days.append((d.isoformat(), f"{type(exc).__name__}: {exc}"[:300]))
                log(f"{venue} {d}: FAILED {exc}")
                if len(stats.failed_days) >= max_failures:
                    stats.stopped_early = f"{max_failures} failed days"
                    break
                continue
            save_day(out, d, {"venue": venue, "symbol": symbol, "day": d.isoformat(), "url": url,
                              "fetched_at": datetime.now(UTC).isoformat(timespec="seconds"),
                              "requests": req, "rows": rows})
            stats.days_written += 1
            stats.requests += req
            n = len(rows)
        stats.rows += n
        stats.saw(d, n)
        if d.day == 1 or n == 0:
            log(f"{venue} {d}: {n} minutes (written {stats.days_written}, skipped "
                f"{stats.days_skipped}, failed {len(stats.failed_days)})")
        empty_run = 0 if n else empty_run + 1
        if stop_after_empty and empty_run >= stop_after_empty:
            stats.stopped_early = (f"{empty_run} consecutive empty days ending {d}"
                                   + ("" if stats.first_day_with_data else " - no data at all"))
            break
    return stats


def stats_json(stats: FetchStats, venue: str, symbol: str, first: date, last: date) -> dict:
    return {"venue": venue, "symbol": symbol, "range": [first.isoformat(), last.isoformat()],
            "days_written": stats.days_written, "days_skipped": stats.days_skipped,
            "empty_days": stats.empty_days, "minutes": stats.rows, "requests": stats.requests,
            "first_day_with_data": stats.first_day_with_data and
            stats.first_day_with_data.isoformat(),
            "last_day_with_data": stats.last_day_with_data and
            stats.last_day_with_data.isoformat(),
            "failed_days": stats.failed_days, "stopped_early": stats.stopped_early,
            "finished_at": datetime.now(UTC).isoformat(timespec="seconds")}
