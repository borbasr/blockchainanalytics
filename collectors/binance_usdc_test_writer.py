"""Transactional TEST-DATABASE-ONLY Binance USDC 1m candle writer.

This is intentionally NOT a production collector. Server-side database-name
guard refuses 'node1' and every DB except the designated disposable integration
DB. Every change to paused M3 job, run, validated M4 candles, verified coverage
and checkpoint is committed atomically or rolled back. No automatic scheduling.
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime

import psycopg

from collectors.binance_spot_public import MINUTE_MS, NativeMinuteCandle, validate_symbol
from collectors.spot_candle_store import (
    read_candle_rows,
    row_matches_candle,
    validate_native_candle,
)
from scripts.binance_usdc_candle_dryrun import read_spot_identity

TEST_DATABASE = "node1_restore_check_20261026"
MAX_SAMPLE_MINUTES = 10


class SimulatedCollectorInterruption(RuntimeError):
    """Intentional sandbox-only exception to test PostgreSQL atomic rollback."""


RECOVERY_FAILURE_STAGES = frozenset({
    "after_first_candle",
    "after_run_completed",
    "after_coverage",
    "after_checkpoint",
})


def _inject_test_interruption(stage: str, requested: str | None) -> None:
    if requested == stage:
        raise SimulatedCollectorInterruption(
            f"Simulated sandbox collector interruption: {stage}"
        )


@dataclass(frozen=True)
class WriteResult:
    result: str  # 'inserted' or 'already_verified'
    source_id: int
    instrument_id: int
    run_id: int | None
    rows: int


def validate_complete_closed_batch(
    candles: list[NativeMinuteCandle],
    start_ms: int,
    end_ms: int,
    *,
    now: datetime | None = None,
) -> None:
    """Require exactly N ordered contiguous already-final one-minute candles."""
    if any(isinstance(x, bool) or not isinstance(x, int) for x in (start_ms, end_ms)):
        raise ValueError("Window coordinates must be integer epoch milliseconds")
    if (start_ms < 0 or start_ms >= end_ms
            or start_ms % MINUTE_MS or end_ms % MINUTE_MS
            or end_ms - start_ms > MAX_SAMPLE_MINUTES * MINUTE_MS):
        raise ValueError("Expected positive aligned sample window of at most 10 minutes")
    clock = now or datetime.now(UTC)
    if clock.tzinfo is None or clock.utcoffset() is None:
        raise ValueError("Clock must be timezone-aware")
    # Exclude the ongoing minute AND the just-closed minute.
    safety_end = (int(clock.astimezone(UTC).timestamp() * 1000)
                  // MINUTE_MS - 1) * MINUTE_MS
    if end_ms > safety_end:
        raise ValueError("Sample includes an insufficiently finalized candle")

    expected = (end_ms - start_ms) // MINUTE_MS
    if not isinstance(candles, list) or len(candles) != expected:
        raise ValueError(f"Incomplete provider batch: expected {expected} candles")

    for index, candle in enumerate(candles):
        validate_native_candle(candle)
        current_ms = int(candle.period_start.timestamp() * 1000)
        if candle.period_start.microsecond or current_ms != start_ms + index * MINUTE_MS:
            raise ValueError("Candles must exactly cover ordered contiguous UTC minutes")


def insert_verified_sample_in_test_db(
    conn: psycopg.Connection,
    symbol: str,
    candles: list[NativeMinuteCandle],
    start_ms: int,
    end_ms: int,
    *,
    _test_failure_stage: str | None = None,
) -> WriteResult:
    """Store an *entire complete* candle window or fail without partial writes.

    Must be called on a fresh psycopg connection with autocommit=True, so this
    transaction boundary is not nested in a broader caller transaction.
    """
    if _test_failure_stage is not None and _test_failure_stage not in RECOVERY_FAILURE_STAGES:
        raise ValueError("Unknown test-only recovery failure stage")
    symbol = validate_symbol(symbol)
    validate_complete_closed_batch(candles, start_ms, end_ms)
    if not conn.autocommit:
        raise ValueError("Writer requires autocommit=True for an explicit atomic transaction")
    start = datetime.fromtimestamp(start_ms / 1000, UTC)
    end = datetime.fromtimestamp(end_ms / 1000, UTC)

    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute("SELECT current_database()")
            actual_db = cur.fetchone()[0]
            if actual_db != TEST_DATABASE:
                raise RuntimeError(
                    f"REFUSING WRITE: expected disposable {TEST_DATABASE}, got {actual_db}"
                )

            identity = read_spot_identity(conn, symbol)
            # Serialize manual writes to this exact venue instrument in our
            # sandbox; concurrent jobs cannot both pass the empty-range check.
            cur.execute(
                "SELECT instrument_id FROM registry.instruments "
                "WHERE source_id=%s AND instrument_id=%s FOR UPDATE",
                (identity.source_id, identity.instrument_id),
            )
            if cur.fetchone() != (identity.instrument_id,):
                raise RuntimeError("Instrument changed during write")
            # Keep source configuration stable during this test transaction.
            cur.execute(
                "SELECT source_id FROM registry.sources "
                "WHERE source_id=%s AND enabled=FALSE FOR SHARE",
                (identity.source_id,),
            )
            if cur.fetchone() != (identity.source_id,):
                raise RuntimeError("Binance source unexpectedly enabled or missing")
            # Recheck source/instrument mapping after acquiring the locks.
            if read_spot_identity(conn, symbol) != identity:
                raise RuntimeError("Registry identity changed during write")

            cur.execute(
                "SELECT dataset_id FROM registry.datasets "
                "WHERE dataset_code='spot_candles' AND data_domain='spot' "
                "AND cadence='time'"
            )
            dataset = cur.fetchone()
            if dataset is None:
                raise RuntimeError("Missing canonical spot_candles dataset")
            dataset_id = dataset[0]
            key = f"binance:spot_candles:{symbol.lower()}:manual_test"
            cur.execute(
                """
                SELECT job_id, job_key, source_id, dataset_id, instrument_id,
                       job_mode, range_kind, job_state, native_resolution_ms
                FROM ingestion.jobs
                WHERE source_id=%s AND instrument_id=%s AND dataset_id=%s
                FOR UPDATE
                """,
                (identity.source_id, identity.instrument_id, dataset_id),
            )
            jobs = cur.fetchall()
            if len(jobs) > 1 or (jobs and (
                    jobs[0][1:] != (
                        key, identity.source_id, dataset_id, identity.instrument_id,
                        "backfill", "time", "paused", MINUTE_MS,
                    ))):
                raise RuntimeError("Existing ingestion job is not the paused manual-test job")

            existing = read_candle_rows(
                cur, identity.source_id, identity.instrument_id, start, end,
            )
            if existing:
                if (len(existing) != len(candles)
                        or not all(row_matches_candle(row, c)
                                   for row, c in zip(existing, candles, strict=True))):
                    raise ValueError("Native OHLCV conflicts with stored candle; refusing rewrite")
                if not jobs:
                    raise RuntimeError("Identical stored rows lack a matching M3 ingestion job")
                job_id = jobs[0][0]
                cur.execute(
                    """
                    SELECT c.run_id
                    FROM ingestion.coverage c
                    JOIN ingestion.runs r ON r.run_id=c.run_id AND r.job_id=c.job_id
                    WHERE c.job_id=%s AND c.range_kind='time'
                      AND c.start_at<=%s AND c.end_at>=%s
                      AND r.run_state='completed' AND r.quality_state='passed'
                      AND r.persistence_verified_at IS NOT NULL
                      AND NOT EXISTS (
                          SELECT 1 FROM market.spot_candles_1m m
                          WHERE m.source_id=%s AND m.instrument_id=%s
                            AND m.period_start>=%s AND m.period_start<%s
                            AND m.source_run_id IS DISTINCT FROM c.run_id
                      )
                    ORDER BY c.coverage_id
                    LIMIT 1
                    """,
                    (job_id, start, end, identity.source_id,
                     identity.instrument_id, start, end),
                )
                row = cur.fetchone()
                if row is None:
                    raise RuntimeError(
                        "Stored identical candles have no full verified M3 coverage; "
                        "manual reconciliation required"
                    )
                return WriteResult(
                    "already_verified", identity.source_id,
                    identity.instrument_id, row[0], len(existing),
                )

            # Never silently insert over a range previously declared covered.
            if jobs:
                cur.execute(
                    """
                    SELECT 1 FROM ingestion.coverage
                    WHERE job_id=%s AND range_kind='time'
                      AND start_at < %s AND end_at > %s
                    LIMIT 1
                    """,
                    (jobs[0][0], end, start),
                )
                if cur.fetchone() is not None:
                    raise RuntimeError(
                        "Verified coverage exists but expected candle rows are absent"
                    )
                job_id = jobs[0][0]
            else:
                cur.execute(
                    """
                    INSERT INTO ingestion.jobs
                        (job_key, source_id, dataset_id, instrument_id,
                         job_mode, range_kind, job_state, native_resolution_ms,
                         configuration)
                    VALUES (%s,%s,%s,%s,'backfill','time','paused',60000,%s::jsonb)
                    RETURNING job_id
                    """,
                    (key, identity.source_id, dataset_id, identity.instrument_id,
                     json.dumps({"manual_test_only": True, "quote_asset": "USDC"})),
                )
                job_id = cur.fetchone()[0]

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
                (job_id, attempt, len(candles), "binance-usdc-sandbox-v1",
                 json.dumps({"window_start_ms": start_ms, "window_end_ms": end_ms,
                             "symbol": symbol, "test_only": True})),
            )
            run_id = cur.fetchone()[0]

            for candle in candles:
                cur.execute(
                    """
                    INSERT INTO market.spot_candles_1m
                        (source_id, instrument_id, period_start, open_price,
                         high_price, low_price, close_price, base_volume,
                         quote_volume, trade_count, taker_buy_base_volume,
                         taker_buy_quote_volume, is_final, quality_state,
                         source_run_id)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,TRUE,'validated',%s)
                    """,
                    (
                        identity.source_id, identity.instrument_id,
                        candle.period_start, candle.open_price, candle.high_price,
                        candle.low_price, candle.close_price, candle.base_volume,
                        candle.quote_volume, candle.trade_count,
                        candle.taker_buy_base_volume, candle.taker_buy_quote_volume,
                        run_id,
                    ),
                )
                if candle is candles[0]:
                    _inject_test_interruption("after_first_candle", _test_failure_stage)

            persisted = read_candle_rows(
                cur, identity.source_id, identity.instrument_id, start, end,
            )
            if len(persisted) != len(candles) or not all(
                row_matches_candle(row, c)
                and row[12] == run_id
                for row, c in zip(persisted, candles, strict=True)
            ):
                raise RuntimeError("Persisted market rows failed full-value read-back verification")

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
            _inject_test_interruption("after_run_completed", _test_failure_stage)

            # M3 trigger ensures coverage can be written only for a completed,
            # quality-passed run with confirmed persistence.
            cur.execute(
                """
                INSERT INTO ingestion.coverage
                    (job_id, run_id, range_kind, start_at, end_at,
                     persisted_rows, verification_note)
                VALUES (%s,%s,'time',%s,%s,%s,%s)
                """,
                (job_id, run_id, start, end, len(candles),
                 "Complete contiguous closed native 1m USDC candles; full-value SQL read-back"),
            )
            _inject_test_interruption("after_coverage", _test_failure_stage)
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
                (job_id, run_id, end),
            )
            _inject_test_interruption("after_checkpoint", _test_failure_stage)
            return WriteResult(
                "inserted", identity.source_id, identity.instrument_id,
                run_id, len(candles),
            )
