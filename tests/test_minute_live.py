"""Live minute reference: only final minutes, append only, waits for a lagging venue."""
import json
from datetime import UTC, date, datetime
from decimal import Decimal as D
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from collectors import minute_sources as ms

pq = pytest.importorskip("pyarrow.parquet")

DAY = date(2026, 10, 29)
D0 = int(datetime(2026, 10, 29, tzinfo=UTC).timestamp())
LAG, WAIT = 900, 7200


def _price(venue: str, t: int) -> D:
    base = D(80000) + D((t - D0) // 60)
    return base + {"coinbase": 0, "okx": 10, "bitstamp": -10, "binance": 5}[venue]


class Venues:
    """Mock of the three public APIs; `now` is the venues' clock, `down` the failing hosts."""

    def __init__(self):
        self.now = D0
        self.down: set[str] = set()
        self.requests = 0

    def _minutes(self, a: int, b: int):
        return [t for t in range(a, b + 1, 60) if t + 60 <= self.now and t >= D0]

    def __call__(self, request):
        self.requests += 1
        url = urlparse(str(request.url))
        q = parse_qs(url.query)
        host = next(v for v in ("coinbase", "okx", "bitstamp") if v in url.netloc)
        if host in self.down:
            return httpx.Response(503)
        if host == "coinbase":
            a = int(datetime.fromisoformat(q["start"][0]).timestamp())
            if a > self.now:
                return httpx.Response(400)  # the real API rejects a window in the future
            b = int(datetime.fromisoformat(q["end"][0]).timestamp())
            return httpx.Response(200, text=json.dumps(
                [[t, 1, 1e9, 1, float(_price(host, t)), 0.5] for t in self._minutes(a, b)]))
        if host == "okx":
            after = int(q["after"][0]) // 1000
            ts = self._minutes(D0, after - 60)[-100:]
            return httpx.Response(200, json={"code": "0", "data": [
                [str(t * 1000), "1", "1000000000", "1", str(_price(host, t)), "2", "2", "2", "1"]
                for t in reversed(ts)]})
        # observed 2026-11-11: start + end + limit -> the LAST `limit` candles up to `end`
        ts = self._minutes(int(q["start"][0]), int(q["end"][0]))[-int(q["limit"][0]):]
        return httpx.Response(200, json={"data": {"pair": "BTC/USD", "ohlc": [
            {"timestamp": str(t), "open": "1", "high": "1000000000", "low": "1",
             "close": str(_price(host, t)), "volume": "0" if t == D0 + 300 else "3"}
            for t in ts]}})


def _binance(until: int):
    def rows(a, b):
        return [(t, _price("binance", t), D(1), 7, "USDT" if t == D0 + 120 else None)
                for t in range(a, min(b, until), 60)]
    return rows




def _rows(tmp):
    files = sorted((tmp / "live" / "btc_usd_1m").glob("*/*/reference.parquet"))
    return [r for f in files for r in pq.read_table(f).to_pylist()]


def test_bitstamp_day_pages_backwards_over_the_whole_day(tmp_path):
    venues = Venues()
    venues.now = D0 + 86400 + 3600
    client = httpx.Client(transport=httpx.MockTransport(venues))
    rows, req = ms.bitstamp_day(client, DAY, sleep=lambda s: None)
    assert len(rows) == 1440 and req == 2 and rows[0][0] == D0 and rows[-1][0] == D0 + 86340
    assert rows[5][5] == "0" and rows[6][4] == str(_price("bitstamp", D0 + 360))
















