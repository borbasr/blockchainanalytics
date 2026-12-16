"""Read-only planning of Binance/USDC 1m candles against canonical M3/M4 tables.

This module performs SELECT-only PostgreSQL inspection. An optional --fetch
explicitly permits one public metadata GET and one small klines GET.
It NEVER writes market candles, ingestion jobs, coverage or checkpoints.
"""
from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx
import psycopg

from collectors.binance_spot_public import (
    MINUTE_MS,
    fetch_exchange_symbol,
    fetch_native_klines,
    sample_closed_window,
    validate_symbol,
)
from scripts.market_gap_plan import plan_missing_minutes
from shared.market_policy import PRIMARY_SPOT_QUOTE_ASSET


@dataclass(frozen=True)
class SpotIdentity:
    source_id: int
    instrument_id: int
    native_symbol: str
    base_asset: str
    quote_asset: str


def validate_spot_identity(rows: list[tuple], symbol: str) -> SpotIdentity:
    """Require one inactive, explicit, source-native Binance/USDC spot mapping."""
    symbol = validate_symbol(symbol)
    if len(rows) != 1:
        raise ValueError(
            f"Expected one current Binance registry mapping for {symbol}; got {len(rows)}"
        )
    (
        source_id, instrument_id, provider_key, native_symbol, base_asset,
        quote_asset, kind, source_enabled, instrument_enabled,
    ) = rows[0]
    if (provider_key != symbol or native_symbol != symbol or kind != "spot"
            or quote_asset != PRIMARY_SPOT_QUOTE_ASSET
            or not isinstance(base_asset, str)
            or f"{base_asset}{quote_asset}" != symbol):
        raise ValueError(f"Registry instrument identity inconsistent for {symbol}")
    if source_enabled is not False or instrument_enabled is not False:
        raise ValueError("This preactivation dry-run requires source and instrument disabled")
    if not isinstance(source_id, int) or not isinstance(instrument_id, int):
        raise ValueError("Invalid registry identifiers")
    return SpotIdentity(source_id, instrument_id, symbol, base_asset, quote_asset)


def read_spot_identity(conn: psycopg.Connection, symbol: str) -> SpotIdentity:
    """Must be invoked inside a PostgreSQL read-only transaction."""
    symbol = validate_symbol(symbol)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT s.source_id, i.instrument_id, i.provider_instrument_key,
                   m.native_symbol, b.asset_code, q.asset_code,
                   i.instrument_kind, s.enabled, i.enabled
            FROM registry.sources s
            JOIN registry.instruments i ON i.source_id = s.source_id
            JOIN registry.instrument_symbols m
              ON m.source_id = i.source_id
             AND m.instrument_id = i.instrument_id
             AND m.valid_to IS NULL
             AND m.valid_from <= now()
            JOIN registry.assets b ON b.asset_id = i.base_asset_id
            JOIN registry.assets q ON q.asset_id = i.quote_asset_id
            WHERE s.source_code = 'binance'
              AND i.provider_instrument_key = %s
              AND m.native_symbol = %s
            """,
            (symbol, symbol),
        )
        return validate_spot_identity(cur.fetchall(), symbol)


def datetime_to_minute_ms(value: datetime) -> int:
    """Reject malformed/non-minute-aligned PostgreSQL verified coverage."""
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Coverage timestamps must be timezone-aware datetimes")
    utc_value = value.astimezone(UTC)
    if utc_value.second or utc_value.microsecond or utc_value.minute < 0:
        raise ValueError("Verified coverage timestamp is not a whole minute")
    return int(utc_value.timestamp()) * 1000


def load_verified_coverage(
    conn: psycopg.Connection,
    identity: SpotIdentity,
    start_ms: int,
    end_ms: int,
) -> list[tuple[int, int]]:
    """Only M3 completed/persisted/passed time coverage for this venue instrument.

    Other instruments, sources, datasets, arbitrary resolution jobs and raw
    market-table rows are deliberately NOT treated as verified coverage.
    """
    start = datetime.fromtimestamp(start_ms / 1000, UTC)
    end = datetime.fromtimestamp(end_ms / 1000, UTC)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.start_at, c.end_at
            FROM ingestion.coverage c
            JOIN ingestion.jobs j ON j.job_id = c.job_id
            JOIN registry.datasets d ON d.dataset_id = j.dataset_id
            JOIN ingestion.runs r ON r.job_id = c.job_id AND r.run_id = c.run_id
            WHERE j.source_id = %s AND j.instrument_id = %s
              AND d.dataset_code = 'spot_candles'
              AND j.range_kind = 'time' AND j.native_resolution_ms = 60000
              AND c.range_kind = 'time'
              AND r.run_state = 'completed' AND r.quality_state = 'passed'
              AND r.persistence_verified_at IS NOT NULL
              AND c.start_at < %s AND c.end_at > %s
            ORDER BY c.start_at, c.end_at
            """,
            (identity.source_id, identity.instrument_id, end, start),
        )
        return [
            (datetime_to_minute_ms(a), datetime_to_minute_ms(b))
            for a, b in cur.fetchall()
        ]


def read_dryrun_plan(
    conn: psycopg.Connection, symbol: str, start_ms: int, end_ms: int
) -> tuple[SpotIdentity, list[tuple[int, int]], list[tuple[int, int]]]:
    identity = read_spot_identity(conn, symbol)
    verified = load_verified_coverage(conn, identity, start_ms, end_ms)
    missing = plan_missing_minutes(start_ms, end_ms, verified, max_minutes=10)
    return identity, verified, missing


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--symbol", type=validate_symbol, default="BTCUSDC",
                   help="USDC-quoted native Binance spot instrument")
    p.add_argument("--minutes", type=int, default=5,
                   help="Bounded closed-minute lookback, 1..10 (default 5)")
    p.add_argument("--fetch", action="store_true",
                   help="Explicitly allow ONE exchangeInfo GET plus ONE <=10m klines GET")
    p.add_argument("--dsn-env", default="NODE1_DATABASE_URL",
                   help="Name of PostgreSQL DSN environment variable (never printed)")
    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not 1 <= args.minutes <= 10:
        parser.error("--minutes must be between 1 and 10")
    dsn = os.environ.get(args.dsn_env)
    if not dsn:
        parser.error(f"Set {args.dsn_env} (do not reveal credentials)")

    start_ms, end_ms = sample_closed_window(datetime.now(UTC), args.minutes)
    with psycopg.connect(dsn) as conn:
        with conn.transaction():
            conn.execute("SET TRANSACTION READ ONLY")
            identity, verified, missing = read_dryrun_plan(
                conn, args.symbol, start_ms, end_ms,
            )

    print("===== NODE1 BINANCE/USDC CANDLE DRY-RUN =====")
    print(f"Canonical mapping: source_id={identity.source_id}, "
          f"instrument_id={identity.instrument_id}, symbol={identity.native_symbol}")
    print(f"Native pair: {identity.base_asset}/{identity.quote_asset}; "
          "source and instrument still disabled")
    print(f"UTC window: [{datetime.fromtimestamp(start_ms / 1000, UTC).isoformat()}, "
          f"{datetime.fromtimestamp(end_ms / 1000, UTC).isoformat()})")
    print(f"M3 verified coverage ranges: {len(verified)}")
    print(f"Missing request windows: {len(missing)}")
    for a, b in missing:
        left = datetime.fromtimestamp(a / 1000, UTC).isoformat()
        right = datetime.fromtimestamp(b / 1000, UTC).isoformat()
        print(f"  gap [{left}, {right}) = {(b - a) // MINUTE_MS} minute(s)")

    if not args.fetch:
        print("DEFAULT READ ONLY: zero exchange requests, zero database changes.")
        return 0

    if not missing:
        print("Already covered by verified ingestion records; no Binance API request.")
        return 0

    print("===== EXPLICIT PUBLIC API PROBE (NO DB WRITES) =====")
    # To keep this preflight bounded, inspect ONLY the first missing window.
    a, b = missing[0]
    with httpx.Client(timeout=httpx.Timeout(15.0)) as client:
        info = fetch_exchange_symbol(client, identity.native_symbol)
        if not info.confirmed_trading:
            print(f"ABORT: Binance returned status={info.status}, "
                  f"spot_allowed={info.spot_allowed}")
            return 2
        if (info.base_asset != identity.base_asset
                or info.quote_asset != identity.quote_asset):
            raise ValueError("Binance API native base/quote differs from PostgreSQL registry")
        candles = fetch_native_klines(client, identity.native_symbol, a, b)

    observed = {int(c.period_start.timestamp() * 1000) for c in candles}
    expected = set(range(a, b, MINUTE_MS))
    missing_native = sorted(expected - observed)
    print(f"Fetched {len(candles)}/{len(expected)} valid native candles "
          f"for {identity.native_symbol} (no rows written).")
    for candle in candles:
        print(f"  UTC={candle.period_start.isoformat()} O={candle.open_price} "
              f"H={candle.high_price} L={candle.low_price} C={candle.close_price} "
              f"base_volume={candle.base_volume} quote_volume={candle.quote_volume} "
              f"trades={candle.trade_count}")
    if missing_native:
        print(f"UNVERIFIED: {len(missing_native)} Binance candle minute(s) absent; "
              "no synthetic candles or coverage records created.")
    if len(missing) > 1:
        print("Other uncovered windows were NOT fetched; only first missing window was probed.")
    print("NO market writes, jobs, checkpoints, coverage, or activation performed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
