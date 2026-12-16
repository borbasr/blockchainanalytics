"""Parsers (and one fetcher) for daily BTC/USD series used by the daily reference price.

Each parser returns `DailyBar`s for one venue, validated (positive prices, consistent OHLC,
non-negative volume, one bar per UTC day, increasing days). Sources:
  * kraken  – Kraken OHLCVT archive, daily file `XBTUSD_1440.csv` (headerless:
              timestamp, open, high, low, close, volume, trades – column order verified on the
              first real file before use; 8-column files are refused until then)
  * coinbase – Coinbase Exchange public candles API, saved JSON pages
              (each candle: [time, low, high, open, close, volume])
  * mtgox   – trade dumps `unixtime,price,amount` (e.g. bitcoincharts mtgoxUSD.csv.gz)
The Bitstamp daily series comes from collectors.bitstamp_history + daily_from_candles.
"""
from __future__ import annotations

import csv
import gzip
import io
import json
import time
from collections.abc import Iterator
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from collectors.daily_reference import DailyBar, daily_from_trades

DAY_S = 86400
COINBASE_URL = "https://api.exchange.coinbase.com/products/BTC-USD/candles"
COINBASE_MAX = 300  # candles per request (API limit)
COINBASE_PAGE_DAYS = 290  # below the limit: the API counts both ends of the range


def _check(bar: DailyBar, prev: DailyBar | None) -> DailyBar:
    if min(bar.open, bar.high, bar.low, bar.close) <= 0:
        raise ValueError(f"{bar.source} {bar.day}: non-positive price")
    if bar.high < max(bar.open, bar.close, bar.low) or bar.low > min(bar.open, bar.close):
        raise ValueError(f"{bar.source} {bar.day}: inconsistent OHLC")
    if bar.base_volume < 0:
        raise ValueError(f"{bar.source} {bar.day}: negative volume")
    if prev is not None and bar.day <= prev.day:
        raise ValueError(f"{bar.source} {bar.day}: not after {prev.day}")
    return bar


def _utc_day(ts: int, source: str) -> date:
    if ts % DAY_S:
        raise ValueError(f"{source}: timestamp {ts} is not a UTC day start")
    return datetime.fromtimestamp(ts, UTC).date()


def parse_kraken_daily(path: str | Path, source: str = "kraken") -> list[DailyBar]:
    out: list[DailyBar] = []
    with open(path, newline="", encoding="utf-8") as fh:
        for n, row in enumerate(csv.reader(fh), start=1):
            if not row:
                continue
            if len(row) != 7:
                raise ValueError(f"{path}:{n}: expected 7 columns (t,o,h,l,c,v,trades), "
                                 f"got {len(row)} - verify the archive format first")
            ts, o, h, lo, c, v, trades = row
            bar = DailyBar(source, _utc_day(int(ts), source), Decimal(o), Decimal(h),
                           Decimal(lo), Decimal(c), Decimal(v), None, int(trades))
            out.append(_check(bar, out[-1] if out else None))
    return out


def parse_coinbase_pages(paths: list[str | Path], source: str = "coinbase") -> list[DailyBar]:
    rows: dict[int, list] = {}
    for p in paths:
        for cndl in json.loads(Path(p).read_text(encoding="utf-8")):
            ts = int(cndl[0])
            if ts in rows and rows[ts] != cndl:
                raise ValueError(f"{source}: conflicting candles for {ts}")
            rows[ts] = cndl
    out: list[DailyBar] = []
    for ts in sorted(rows):
        _, low, high, op, close, vol = rows[ts]
        bar = DailyBar(source, _utc_day(ts, source), Decimal(str(op)), Decimal(str(high)),
                       Decimal(str(low)), Decimal(str(close)), Decimal(str(vol)))
        out.append(_check(bar, out[-1] if out else None))
    return out


def iter_trades(path: str | Path) -> Iterator[tuple[int, Decimal, Decimal]]:
    """Trades `unixtime,price,amount` (headerless, .gz allowed), validated, time ordered."""
    opener = gzip.open if str(path).endswith(".gz") else open
    last = -1
    with opener(path, "rb") as raw:
        for n, row in enumerate(csv.reader(io.TextIOWrapper(raw, encoding="utf-8")), start=1):
            if not row:
                continue
            ts, price, amount = int(row[0]), Decimal(row[1]), Decimal(row[2])
            if price <= 0 or amount < 0:
                raise ValueError(f"{path}:{n}: bad trade {row}")
            if ts < last:
                raise ValueError(f"{path}:{n}: trades not in time order")
            last = ts
            yield ts, price, amount


def parse_trade_dump(path: str | Path, source: str) -> list[DailyBar]:
    bars = daily_from_trades(iter_trades(path), source)
    for i, b in enumerate(bars):
        _check(b, bars[i - 1] if i else None)
    return bars


def fetch_coinbase_daily(out_dir: str | Path, start: date, end: date, *, client=None,
                         sleep=time.sleep) -> list[Path]:
    """Save Coinbase daily candles [start, end) as JSON pages (network; run on the server)."""
    import httpx

    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    own = client is None
    client = client or httpx.Client(timeout=httpx.Timeout(20.0),
                                    headers={"User-Agent": "node1-history/1"})
    paths = []
    try:
        a = datetime(start.year, start.month, start.day, tzinfo=UTC)
        stop = datetime(end.year, end.month, end.day, tzinfo=UTC)
        while a < stop:
            b = min(stop, datetime.fromtimestamp(a.timestamp() + COINBASE_PAGE_DAYS * DAY_S, UTC))
            r = client.get(COINBASE_URL, params={"granularity": DAY_S, "start": a.isoformat(),
                                                 "end": b.isoformat()})
            r.raise_for_status()
            page = out / f"coinbase_btc-usd_1d_{a:%Y%m%d}_{b:%Y%m%d}.json"
            page.write_text(json.dumps(r.json()), encoding="utf-8")
            paths.append(page)
            a = b
            sleep(0.5)
    finally:
        if own:
            client.close()
    return paths
