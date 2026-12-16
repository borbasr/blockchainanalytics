"""Live continuation of the minute BTC/USD reference (`minute-mean-closes/1`, rules unchanged).

The batch reference ends on 2026-10-28; this module appends later minutes to a separate "live"
root with the same layout (`btc_usd_1m/YYYY/MM/reference.parquet`). Design decision 2026-11-11:
only FINAL minutes are written – a minute is appended once and never changed afterwards.

A minute [t, t+60) is final when
  * it ended at least `lag_s` ago (venue candles are closed and published), and
  * every venue's data is known up to it (`known_until`), or the venue has been lagging for
    `max_wait_s` of wall time (then it is left out, like a venue without trades).
Venue data: Coinbase / OKX / Bitstamp day files (collectors/minute_sources.py; a day fetched
before it ended is marked `complete: false` and fetched again), Binance BTCUSDC from the database
(read only). The mean / outlier rules are collectors/minute_reference.py::reference_minute.
"""
from __future__ import annotations

import json
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

from collectors import minute_reference as mr
from collectors.minute_sources import DAY_S, VENUES, day_path, load_day, save_day

API_VENUES = ("bitstamp", "coinbase", "okx")
COMPLETE_MARGIN_S = 1200  # a day counts as complete when fetched 20 min after it ended
CLOSED_MARGIN_S = 120     # candles of a partial day are trusted up to fetched_at - 2 min
THIN_DAY_MINUTES = 1300   # a complete day with fewer observed minutes is reported (thin_days)


def _day_start(d: date) -> int:
    return int(datetime(d.year, d.month, d.day, tzinfo=UTC).timestamp())


def observed(payload: dict) -> int:
    return sum(1 for r in payload["rows"] if Decimal(r[5]) > 0)


def refresh_venue(venue: str, out: Path, first: date, now: int, *, client, sleep,
                  log: Callable[[str], None], thin: list | None = None) -> int:
    """Fetch the missing / incomplete day files from `first` to today; return known_until.

    known_until = the epoch up to which this venue's candles on disk can be trusted: the end of
    the last contiguous complete day, or `fetched_at - 2 min` inside a partial day. A failed
    request keeps what is on disk (the horizon simply does not move).
    """
    fn, symbol, url = VENUES[venue]
    known = _day_start(first)
    d = first
    last = datetime.fromtimestamp(now, UTC).date()
    while d <= last:
        path = day_path(out, d)
        payload = load_day(path) if path.exists() else None
        if payload is None or not payload.get("complete", True):
            try:
                rows, req = fn(client, d, symbol=symbol, sleep=sleep, now=now)
                fetched = now
                payload = {"venue": venue, "symbol": symbol, "day": d.isoformat(), "url": url,
                           "fetched_at": datetime.fromtimestamp(fetched, UTC).isoformat(
                               timespec="seconds"),
                           "requests": req, "rows": rows,
                           "complete": fetched >= _day_start(d) + DAY_S + COMPLETE_MARGIN_S}
                save_day(out, d, payload)
            except Exception as exc:  # keep the older file, report, stop extending the horizon
                log(f"{venue} {d}: fetch FAILED {type(exc).__name__}: {str(exc)[:160]}")
                if payload is None:
                    return known
        if payload.get("complete", True):
            known = _day_start(d) + DAY_S
            n = observed(payload)
            if n < THIN_DAY_MINUTES:  # reported, not fatal: a truncated download looks like this
                log(f"{venue} {d}: only {n} observed minutes in a complete day")
                if thin is not None:
                    thin.append([venue, d.isoformat(), n])
        else:
            fetched = int(datetime.fromisoformat(payload["fetched_at"]).timestamp())
            return max(known, min(fetched - CLOSED_MARGIN_S, _day_start(d) + DAY_S))
        d += timedelta(days=1)
    return known


def load_venue(out: Path, start: int, end: int) -> dict[int, mr.Obs]:
    """Observed minutes (volume > 0) in [start, end) from the day files."""
    obs: dict[int, mr.Obs] = {}
    d = datetime.fromtimestamp(start, UTC).date()
    while _day_start(d) < end:
        path = day_path(out, d)
        if path.exists():
            payload = load_day(path)
            closed = end  # a day fetched before it ended may hold a still-open last candle
            if not payload.get("complete", True):
                closed = int(datetime.fromisoformat(payload["fetched_at"]).timestamp()) \
                    - CLOSED_MARGIN_S
            for t, _o, _h, _lo, c, v in payload["rows"]:
                if start <= int(t) < end and int(t) + 60 <= closed and Decimal(v) > 0:
                    obs[int(t)] = mr.Obs(Decimal(c))
        d += timedelta(days=1)
    return obs


BINANCE_SQL = """
    SELECT extract(epoch FROM c.period_start)::bigint, c.close_price, c.base_volume,
           c.trade_count, c.substituted_from
    FROM market.spot_candles_1m c
    JOIN registry.sources s ON s.source_id = c.source_id
    JOIN registry.instrument_symbols m
      ON m.source_id = c.source_id AND m.instrument_id = c.instrument_id AND m.valid_to IS NULL
    WHERE s.source_code = 'binance' AND m.native_symbol = 'BTCUSDC'
      AND c.period_start >= to_timestamp(%s) AND c.period_start < to_timestamp(%s)
    ORDER BY 1"""


def binance_from_rows(rows) -> tuple[dict[int, mr.Obs], int | None]:
    """DB rows -> observed minutes (same rule as the batch build) and the newest stored minute."""
    obs: dict[int, mr.Obs] = {}
    newest = None
    for epoch, close, volume, trades, substituted in rows:
        newest = int(epoch) if newest is None else max(newest, int(epoch))
        if (trades or 0) > 0 or (trades is None and Decimal(volume) > 0):
            obs[int(epoch)] = mr.Obs(Decimal(close), substituted=substituted == "USDT")
    return obs, newest


def read_month(path: Path) -> list[mr.RefMinute]:
    import pyarrow.parquet as pq

    out = []
    for r in pq.read_table(path).to_pylist():
        if r["method_version"] != mr.METHOD_VERSION:
            raise ValueError(f"{path}: method {r['method_version']} != {mr.METHOD_VERSION}")
        out.append(mr.RefMinute(int(r["minute"].timestamp()), r["price"],
                                {k: Decimal(v) for k, v in json.loads(r["sources"]).items()},
                                r["spread"], tuple(r["flags"])))
    return out


def last_minute(root: Path) -> int | None:
    files = sorted((root / "btc_usd_1m").glob("[0-9][0-9][0-9][0-9]/[0-9][0-9]/reference.parquet"))
    for f in reversed(files):
        rows = read_month(f)
        if rows:
            return rows[-1].minute
    return None


def final_end(now: int, known_until: dict[str, int], waiting_since: dict[str, int], *,
              lag_s: int, max_wait_s: int) -> tuple[int, dict[str, int]]:
    """Exclusive end of the minutes that may be finalized now, and the updated waiting clock.

    target = now - lag. A venue whose data does not reach the target is "waited for": the clock
    starts at the first run that sees it lagging (kept in live_state.json) and the venue holds
    the end back until it has lagged for max_wait_s of wall time; only then are minutes
    finalized without it. So a transient failure – also during a long catch-up – never drops a
    venue; a real outage costs at most max_wait_s of delay.
    """
    target = (now - lag_s) // 60 * 60
    waiting = {v: waiting_since.get(v, now) for v, k in known_until.items() if k < target}
    holding = [k for v, k in known_until.items()
               if v in waiting and now - waiting[v] < max_wait_s]
    end = min([target, *holding]) // 60 * 60
    return end, waiting


def append_minutes(root: Path, series: dict[str, dict[int, mr.Obs]], start: int, end: int
                   ) -> tuple[int, mr.Summary]:
    """Compute the reference for [start, end) and append it to the month files (atomic)."""
    from scripts.minute_reference import write_month

    summary = mr.Summary()
    new: dict[tuple[int, int], list[mr.RefMinute]] = {}
    for t in sorted({t for s in series.values() for t in s if start <= t < end}):
        obs = {v: s[t] for v, s in series.items() if t in s}
        r = mr.reference_minute(t, obs)
        d = datetime.fromtimestamp(t, UTC)
        new.setdefault((d.year, d.month), []).append(r)
        summary.add(r, len(obs), sorted(obs))
    for (y, m), rows in sorted(new.items()):
        path = root / "btc_usd_1m" / f"{y:04d}" / f"{m:02d}" / "reference.parquet"
        old = read_month(path) if path.exists() else []
        if old and old[-1].minute >= rows[0].minute:
            raise RuntimeError(f"{path}: minute {rows[0].minute} is not after the stored "
                               f"{old[-1].minute} – final minutes are never rewritten")
        write_month(root, y, m, old + rows)
    return summary.minutes, summary
