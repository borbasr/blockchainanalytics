"""Production-capable Binance USDC spot 1m writer (M3 control + M4 candles).

Derived from the sandbox writer whose rollback behaviour was proven on
2026-10-27. Differences: windows of up to 1000 minutes, real provider gaps are
recorded instead of rejected, the target database is chosen explicitly, and
`node1` additionally requires an explicit production confirmation.

One window is one transaction: run, candles, read-back, coverage, gaps and the
monotonic checkpoint are committed together or not at all. The run row is
created inside that transaction, so a killed process leaves no 'running' run.
"""
from __future__ import annotations

import json
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import psycopg

from collectors.binance_spot_public import (
    MAX_KLINES,
    MINUTE_MS,
    NativeMinuteCandle,
    RejectedKline,
    validate_symbol,
)
from collectors.binance_usdc_test_writer import TEST_DATABASE
from collectors.spot_candle_store import (
    read_candle_rows,
    row_matches_candle,
    validate_native_candle,
)
from scripts.binance_usdc_candle_dryrun import SpotIdentity, load_verified_coverage
from scripts.ingestion_ranges import missing_ranges
from shared.market_policy import FALLBACK_SPOT_QUOTE_ASSET, PRIMARY_SPOT_QUOTE_ASSET

PRODUCTION_DATABASE = "node1"
ALLOWED_TARGET_DATABASES = frozenset({PRODUCTION_DATABASE, TEST_DATABASE})
CODE_VERSION = "binance-usdc-spot-writer-v1"
LOCK_NAMESPACE = 71012027  # pg advisory lock class for collector jobs
SOURCE_LOCK_NAMESPACE = 71012028  # pg advisory lock class: one long backfill per source
GAP_UNAVAILABLE_AFTER = 3  # identical empty answers before a gap is 'unavailable'
RECENT_GRACE_MS = 10 * MINUTE_MS  # trailing holes this close to now are not gaps yet


def job_key(symbol: str, *, fill: bool = False) -> str:
    """Primary USDC job, or the separate job that fills confirmed-unavailable USDC minutes
    with marked USDT candles (same instrument, own runs/coverage/gaps)."""
    key = f"binance:spot_candles:{validate_symbol(symbol).lower()}:1m"
    return f"{key}:{FALLBACK_SPOT_QUOTE_ASSET.lower()}-fill" if fill else key


def ms_to_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, UTC)


def safe_end_ms(now: datetime) -> int:
    """Exclude the ongoing minute AND the just-closed minute."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("Clock must be timezone-aware")
    return (int(now.astimezone(UTC).timestamp() * 1000) // MINUTE_MS - 1) * MINUTE_MS


@dataclass(frozen=True)
class JobRef:
    job_id: int
    job_key: str
    job_state: str


@dataclass(frozen=True)
class WindowResult:
    run_id: int
    rows: int
    segments: tuple[tuple[int, int], ...]
    missing: tuple[tuple[int, int], ...]
    recorded_gaps: tuple[tuple[int, int], ...]
    rejected: int = 0


def require_target_database(
    conn: psycopg.Connection, target_db: str, *, confirm_production: bool,
) -> None:
    """Refuse unless the server-side database name is the explicitly chosen target."""
    if target_db not in ALLOWED_TARGET_DATABASES:
        raise ValueError(f"Target database must be one of {sorted(ALLOWED_TARGET_DATABASES)}")
    if target_db == PRODUCTION_DATABASE and confirm_production is not True:
        raise ValueError("Writing to production node1 requires explicit production confirmation")
    with conn.cursor() as cur:
        cur.execute("SELECT current_database()")
        actual = cur.fetchone()[0]
    if actual != target_db:
        raise RuntimeError(f"REFUSING: connected to {actual!r}, expected {target_db!r}")


def read_identity(
    conn: psycopg.Connection, symbol: str, *, require_enabled: bool,
) -> SpotIdentity:
    """Current Binance/USDC spot mapping; optionally require source+instrument enabled."""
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
        rows = cur.fetchall()
    if len(rows) != 1:
        raise ValueError(f"Expected one current Binance registry mapping for {symbol}")
    (source_id, instrument_id, provider_key, native_symbol, base_asset,
     quote_asset, kind, source_enabled, instrument_enabled) = rows[0]
    if (provider_key != symbol or native_symbol != symbol or kind != "spot"
            or quote_asset != PRIMARY_SPOT_QUOTE_ASSET
            or f"{base_asset}{quote_asset}" != symbol):
        raise ValueError(f"Registry instrument identity inconsistent for {symbol}")
    if require_enabled and (source_enabled is not True or instrument_enabled is not True):
        raise ValueError(f"Binance source and {symbol} instrument must both be enabled")
    return SpotIdentity(source_id, instrument_id, symbol, base_asset, quote_asset)


def spot_candles_dataset_id(cur) -> int:
    cur.execute(
        "SELECT dataset_id FROM registry.datasets "
        "WHERE dataset_code='spot_candles' AND data_domain='spot' AND cadence='time'"
    )
    row = cur.fetchone()
    if row is None:
        raise RuntimeError("Missing canonical spot_candles dataset")
    return row[0]


def find_job(conn: psycopg.Connection, symbol: str, *, fill: bool = False) -> JobRef | None:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT job_id, job_key, job_state FROM ingestion.jobs WHERE job_key=%s",
            (job_key(symbol, fill=fill),),
        )
        row = cur.fetchone()
    return JobRef(*row) if row else None


def create_paused_job(
    conn: psycopg.Connection, symbol: str, *, target_db: str, confirm_production: bool,
    fill: bool = False,
) -> JobRef:
    """Create the per-symbol 1m job in state 'paused' (activation is a separate step)."""
    if not conn.autocommit:
        raise ValueError("Writer requires autocommit=True for an explicit atomic transaction")
    with conn.transaction():
        require_target_database(conn, target_db, confirm_production=confirm_production)
        identity = read_identity(conn, symbol, require_enabled=False)
        existing = find_job(conn, symbol, fill=fill)
        if existing is not None:
            return existing
        config = {"quote_asset": PRIMARY_SPOT_QUOTE_ASSET, "interval": "1m",
                  "writer": CODE_VERSION}
        if fill:
            config["substitutes_from"] = FALLBACK_SPOT_QUOTE_ASSET
        with conn.cursor() as cur:
            dataset_id = spot_candles_dataset_id(cur)
            cur.execute(
                """
                INSERT INTO ingestion.jobs
                    (job_key, source_id, dataset_id, instrument_id, job_mode,
                     range_kind, job_state, native_resolution_ms, configuration)
                VALUES (%s,%s,%s,%s,'backfill','time','paused',%s,%s::jsonb)
                RETURNING job_id, job_key, job_state
                """,
                (job_key(symbol, fill=fill), identity.source_id, dataset_id,
                 identity.instrument_id, MINUTE_MS, json.dumps(config)),
            )
            return JobRef(*cur.fetchone())


def validate_closed_candles(
    candles: list[NativeMinuteCandle], start_ms: int, end_ms: int, *, now: datetime,
) -> None:
    """Candles may have holes, but must be ordered, unique, in-window and final."""
    if any(isinstance(x, bool) or not isinstance(x, int) for x in (start_ms, end_ms)):
        raise ValueError("Window coordinates must be integer epoch milliseconds")
    if (start_ms < 0 or start_ms >= end_ms or start_ms % MINUTE_MS or end_ms % MINUTE_MS
            or end_ms - start_ms > MAX_KLINES * MINUTE_MS):
        raise ValueError("Expected aligned window of 1..1000 minutes")
    if end_ms > safe_end_ms(now):
        raise ValueError("Window includes an insufficiently finalized candle")
    if not isinstance(candles, list) or len(candles) > (end_ms - start_ms) // MINUTE_MS:
        raise ValueError("Too many candles for window")
    previous = start_ms - MINUTE_MS
    for candle in candles:
        validate_native_candle(candle)
        ms = int(candle.period_start.timestamp() * 1000)
        if candle.period_start.microsecond or ms % MINUTE_MS:
            raise ValueError("Candle is not aligned to a UTC minute")
        if ms <= previous or not start_ms <= ms < end_ms:
            raise ValueError("Out-of-order, repeated or out-of-window candle")
        previous = ms


def split_segments(
    candles: list[NativeMinuteCandle], start_ms: int, end_ms: int,
) -> tuple[list[tuple[int, int]], list[tuple[int, int]]]:
    """Contiguous covered sub-ranges and the missing holes between them."""
    segments: list[tuple[int, int]] = []
    for candle in candles:
        ms = int(candle.period_start.timestamp() * 1000)
        if segments and segments[-1][1] == ms:
            segments[-1] = (segments[-1][0], ms + MINUTE_MS)
        else:
            segments.append((ms, ms + MINUTE_MS))
    missing: list[tuple[int, int]] = []
    cursor = start_ms
    for a, b in segments:
        if a > cursor:
            missing.append((cursor, a))
        cursor = b
    if cursor < end_ms:
        missing.append((cursor, end_ms))
    return segments, missing


GAP_REASON_NO_CANDLES = "provider_returned_no_candles"
GAP_REASON_INVALID = "provider_invalid_candle"


def label_gaps(
    gaps: list[tuple[int, int]], rejected_ms: set[int],
) -> list[tuple[int, int, str]]:
    """Split holes so every rejected (invalid) minute is its own gap with its own reason."""
    out: list[tuple[int, int, str]] = []
    for a, b in gaps:
        cursor = a
        for ms in sorted(m for m in rejected_ms if a <= m < b):
            if ms > cursor:
                out.append((cursor, ms, GAP_REASON_NO_CANDLES))
            out.append((ms, ms + MINUTE_MS, GAP_REASON_INVALID))
            cursor = ms + MINUTE_MS
        if cursor < b:
            out.append((cursor, b, GAP_REASON_NO_CANDLES))
    return out


def gaps_to_record(
    missing: list[tuple[int, int]], end_ms: int, now: datetime,
) -> list[tuple[int, int]]:
    """Skip a trailing hole right behind 'now': the candle is probably just late."""
    recent = safe_end_ms(now) - RECENT_GRACE_MS
    return [(a, b) for a, b in missing if not (b == end_ms and b > recent)]


def write_window(
    conn: psycopg.Connection,
    *,
    target_db: str,
    confirm_production: bool,
    symbol: str,
    candles: list[NativeMinuteCandle],
    start_ms: int,
    end_ms: int,
    now: datetime | None = None,
    rejected: list[RejectedKline] | tuple[RejectedKline, ...] = (),
    substituted_from: str | None = None,
) -> WindowResult:
    """Persist one provider window atomically, or raise without any change.

    `rejected` rows (invalid provider rows of a known minute) are never stored as candles;
    each becomes a 'provider_invalid_candle' gap plus a quality event with the raw row.
    """
    symbol = validate_symbol(symbol)
    if substituted_from not in (None, FALLBACK_SPOT_QUOTE_ASSET):
        raise ValueError(f"Unsupported substitute quote {substituted_from!r}")
    fill = substituted_from is not None
    key = job_key(symbol, fill=fill)
    clock = now or datetime.now(UTC)
    validate_closed_candles(candles, start_ms, end_ms, now=clock)
    if not conn.autocommit:
        raise ValueError("Writer requires autocommit=True for an explicit atomic transaction")
    segments, missing = split_segments(candles, start_ms, end_ms)
    candle_ms = {int(c.period_start.timestamp() * 1000) for c in candles}
    rejected_ms = {r.open_ms for r in rejected}
    if (len(rejected_ms) != len(rejected) or rejected_ms & candle_ms
            or any(ms % MINUTE_MS or not start_ms <= ms < end_ms for ms in rejected_ms)):
        raise ValueError("Rejected rows must be unique in-window minutes without a candle")
    gaps = label_gaps(gaps_to_record(missing, end_ms, clock), rejected_ms)
    start, end = ms_to_dt(start_ms), ms_to_dt(end_ms)

    with conn.transaction():
        require_target_database(conn, target_db, confirm_production=confirm_production)
        identity = read_identity(conn, symbol, require_enabled=True)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT job_id, source_id, instrument_id, job_mode, range_kind,
                       job_state, native_resolution_ms
                FROM ingestion.jobs WHERE job_key=%s FOR UPDATE
                """,
                (key,),
            )
            job = cur.fetchone()
            if job is None:
                raise RuntimeError(f"No ingestion job {key}; create it first")
            job_id = job[0]
            if job[1:] != (identity.source_id, identity.instrument_id,
                           "backfill", "time", "ready", MINUTE_MS):
                raise RuntimeError(f"Job {key} is not a ready 1m time job: {job}")

            # Any verified coverage for this instrument (any job) means the
            # planner and the database disagree: stop instead of guessing.
            if load_verified_coverage(conn, identity, start_ms, end_ms):
                raise RuntimeError("Window overlaps verified coverage; re-plan required")
            if read_candle_rows(cur, identity.source_id, identity.instrument_id, start, end):
                raise RuntimeError(
                    "Candles exist in window without verified coverage; "
                    "manual reconciliation required"
                )

            cur.execute(
                "SELECT coalesce(max(attempt_number),0)+1 FROM ingestion.runs WHERE job_id=%s",
                (job_id,),
            )
            attempt = cur.fetchone()[0]
            cur.execute(
                """
                INSERT INTO ingestion.runs
                    (job_id, attempt_number, fetched_rows, code_version, metadata)
                VALUES (%s,%s,%s,%s,%s::jsonb)
                RETURNING run_id
                """,
                (job_id, attempt, len(candles), CODE_VERSION,
                 json.dumps({"window_start_ms": start_ms, "window_end_ms": end_ms,
                             "symbol": symbol, "missing_ranges_ms": missing,
                             "rejected_minutes_ms": sorted(rejected_ms)})),
            )
            run_id = cur.fetchone()[0]

            cur.executemany(
                """
                INSERT INTO market.spot_candles_1m
                    (source_id, instrument_id, period_start, open_price,
                     high_price, low_price, close_price, base_volume,
                     quote_volume, trade_count, taker_buy_base_volume,
                     taker_buy_quote_volume, is_final, quality_state,
                     source_run_id)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,TRUE,'validated',%s)
                """,
                [
                    (identity.source_id, identity.instrument_id,
                     c.period_start, c.open_price, c.high_price, c.low_price,
                     c.close_price, c.base_volume, c.quote_volume, c.trade_count,
                     c.taker_buy_base_volume, c.taker_buy_quote_volume, run_id)
                    for c in candles
                ],
            )

            persisted = read_candle_rows(
                cur, identity.source_id, identity.instrument_id, start, end,
            )
            if len(persisted) != len(candles) or not all(
                row_matches_candle(row, c) and row[12] == run_id
                for row, c in zip(persisted, candles, strict=True)
            ):
                raise RuntimeError("Persisted market rows failed full-value read-back verification")
            if fill:
                # Only marked fills use the new column, so plain USDC writes keep working
                # on a database where migration 0009 has not been applied yet.
                cur.execute(
                    """
                    UPDATE market.spot_candles_1m SET substituted_from=%s
                    WHERE source_id=%s AND instrument_id=%s AND source_run_id=%s
                      AND period_start >= %s AND period_start < %s
                    """,
                    (substituted_from, identity.source_id, identity.instrument_id, run_id,
                     start, end),
                )
                if cur.rowcount != len(candles):
                    raise RuntimeError("Could not mark every substituted candle")

            cur.execute(
                """
                UPDATE ingestion.runs
                SET run_state='completed', quality_state='passed',
                    persistence_verified_at=clock_timestamp(),
                    finished_at=clock_timestamp(),
                    persisted_rows=%s, verified_rows=%s
                WHERE run_id=%s AND job_id=%s AND run_state='running'
                """,
                (len(candles), len(candles), run_id, job_id),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Failed to complete exact expected ingestion run")

            for a, b in segments:
                rows = (b - a) // MINUTE_MS
                cur.execute(
                    """
                    INSERT INTO ingestion.coverage
                        (job_id, run_id, range_kind, start_at, end_at,
                         persisted_rows, verification_note)
                    VALUES (%s,%s,'time',%s,%s,%s,%s)
                    """,
                    (job_id, run_id, ms_to_dt(a), ms_to_dt(b), rows,
                     "Contiguous closed native 1m USDC candles; full-value SQL read-back"),
                )
                cur.execute(
                    """
                    UPDATE ingestion.gaps
                    SET gap_state='resolved', last_checked_at=clock_timestamp()
                    WHERE job_id=%s AND range_kind='time' AND gap_state IN ('open','queued')
                      AND start_at >= %s AND end_at <= %s
                    """,
                    (job_id, ms_to_dt(a), ms_to_dt(b)),
                )

            for r in rejected:
                cur.execute(
                    """
                    INSERT INTO ingestion.quality_events
                        (job_id, run_id, event_code, severity, details)
                    VALUES (%s,%s,'provider_invalid_candle','warning',%s::jsonb)
                    """,
                    (job_id, run_id, json.dumps({
                        "symbol": symbol, "open_at": ms_to_dt(r.open_ms).isoformat(),
                        "reason": r.reason, "raw": r.raw}, default=str)),
                )

            for a, b, reason in gaps:
                cur.execute(
                    """
                    INSERT INTO ingestion.gaps AS g
                        (job_id, range_kind, start_at, end_at, gap_state, gap_reason,
                         attempt_count, last_checked_at)
                    VALUES (%s,'time',%s,%s,'open',%s,1,clock_timestamp())
                    ON CONFLICT (job_id, range_kind, start_at, end_at,
                                 start_height, end_height)
                    DO UPDATE SET
                        attempt_count = g.attempt_count + 1,
                        last_checked_at = clock_timestamp(),
                        gap_state = CASE
                            WHEN g.gap_state IN ('open','queued')
                             AND g.attempt_count + 1 >= %s THEN 'unavailable'
                            ELSE g.gap_state END
                    """,
                    (job_id, ms_to_dt(a), ms_to_dt(b), reason, GAP_UNAVAILABLE_AFTER),
                )

            if segments:
                cur.execute(
                    """
                    INSERT INTO ingestion.checkpoints AS existing_cp
                        (job_id, last_successful_run_id, checkpoint_at)
                    VALUES (%s,%s,%s)
                    ON CONFLICT (job_id) DO UPDATE SET
                        last_successful_run_id=CASE
                            WHEN existing_cp.checkpoint_at IS NULL
                              OR existing_cp.checkpoint_at <= EXCLUDED.checkpoint_at
                            THEN EXCLUDED.last_successful_run_id
                            ELSE existing_cp.last_successful_run_id END,
                        checkpoint_at=GREATEST(
                            existing_cp.checkpoint_at, EXCLUDED.checkpoint_at
                        ),
                        state_version=existing_cp.state_version+1,
                        updated_at=clock_timestamp()
                    """,
                    (job_id, run_id, ms_to_dt(segments[-1][1])),
                )
    return WindowResult(run_id, len(candles), tuple(segments), tuple(missing),
                        tuple((a, b) for a, b, _ in gaps), len(rejected))


def load_unavailable_gaps(
    conn: psycopg.Connection, job_id: int, start_ms: int, end_ms: int,
) -> list[tuple[int, int]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT start_at, end_at FROM ingestion.gaps
            WHERE job_id=%s AND range_kind='time' AND gap_state='unavailable'
              AND start_at < %s AND end_at > %s
            ORDER BY start_at
            """,
            (job_id, ms_to_dt(end_ms), ms_to_dt(start_ms)),
        )
        return [(int(a.timestamp() * 1000), int(b.timestamp() * 1000)) for a, b in cur]


def plan_windows(
    conn: psycopg.Connection, identity: SpotIdentity, job_id: int, start_ms: int, end_ms: int,
) -> list[tuple[int, int]]:
    """API-sized windows not yet verified and not confirmed unavailable at Binance."""
    if start_ms >= end_ms:
        return []
    skip = load_verified_coverage(conn, identity, start_ms, end_ms)
    skip += load_unavailable_gaps(conn, job_id, start_ms, end_ms)
    return grid_windows(missing_ranges(start_ms, end_ms, skip))


def plan_fill_windows(
    conn: psycopg.Connection, identity: SpotIdentity, primary_job_id: int, fill_job_id: int,
    start_ms: int, end_ms: int,
) -> list[tuple[int, int]]:
    """Grid windows over USDC minutes confirmed unavailable (primary job gaps) that are not
    yet covered by any verified run and not confirmed unavailable for the fallback either."""
    if start_ms >= end_ms:
        return []
    skip = load_verified_coverage(conn, identity, start_ms, end_ms)
    skip += load_unavailable_gaps(conn, fill_job_id, start_ms, end_ms)
    out: list[tuple[int, int]] = []
    for a, b in load_unavailable_gaps(conn, primary_job_id, start_ms, end_ms):
        a, b = max(a, start_ms), min(b, end_ms)
        if a < b:
            out += grid_windows(missing_ranges(a, b, skip))
    return out


GRID_MS = MAX_KLINES * MINUTE_MS  # fixed 1000-minute grid anchored at the Unix epoch


def grid_windows(ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Cut missing ranges at fixed grid points, never at "wherever the run started".

    A provider hole is then always recorded with the same boundaries, so repeated identical
    answers hit the same ingestion.gaps row and can reach 'unavailable'.
    """
    out: list[tuple[int, int]] = []
    for a, b in ranges:
        if a % MINUTE_MS or b % MINUTE_MS:
            raise ValueError("Missing ranges must align to full minutes")
        cursor = a
        while cursor < b:
            nxt = min(b, (cursor // GRID_MS + 1) * GRID_MS)
            out.append((cursor, nxt))
            cursor = nxt
    return out


def try_lock_job(conn: psycopg.Connection, job_id: int) -> bool:
    """Session-level single-writer lock; released by unlock_job or when the connection closes."""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s, %s)", (LOCK_NAMESPACE, job_id))
        return cur.fetchone()[0] is True


def unlock_job(conn: psycopg.Connection, job_id: int) -> None:
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_unlock(%s, %s)", (LOCK_NAMESPACE, job_id))


def wait_lock_job(
    conn: psycopg.Connection,
    job_id: int,
    *,
    wait_s: float = 20.0,
    poll_s: float = 0.25,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """Take the job lock for ONE window. Holders only keep it for about a second per
    window, so a short wait lets a forward run and a long backfill interleave."""
    waited = 0.0
    while True:
        if try_lock_job(conn, job_id):
            return True
        if waited >= wait_s:
            return False
        sleep(poll_s)
        waited += poll_s


def try_lock_source(conn: psycopg.Connection, source_id: int) -> bool:
    """At most one long backfill per source (shared provider rate limit); held for the session."""
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s, %s)", (SOURCE_LOCK_NAMESPACE, source_id))
        return cur.fetchone()[0] is True


def window_already_covered(
    conn: psycopg.Connection, identity: SpotIdentity, start_ms: int, end_ms: int,
) -> bool:
    """True if another process verified any part of the window since it was planned."""
    return bool(load_verified_coverage(conn, identity, start_ms, end_ms))


def record_quality_event(
    conn: psycopg.Connection, job_id: int, code: str, severity: str, details: dict,
) -> None:
    with conn.transaction(), conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO ingestion.quality_events (job_id, event_code, severity, details)
            VALUES (%s,%s,%s,%s::jsonb)
            """,
            (job_id, code, severity, json.dumps(details, default=str)),
        )
