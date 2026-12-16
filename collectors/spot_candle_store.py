"""Shared checks and read-back helpers for native Binance 1m candles in M4.

Used by both the sandbox writer and the production writer so the two cannot
drift apart in what they consider a valid or identical candle.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from collectors.binance_spot_public import NativeMinuteCandle

DECIMAL_FIELDS = (
    "open_price", "high_price", "low_price", "close_price",
    "base_volume", "quote_volume",
    "taker_buy_base_volume", "taker_buy_quote_volume",
)


def validate_native_candle(candle: NativeMinuteCandle) -> None:
    """Reject a single candle that is not a sane, UTC, finite native 1m bar."""
    if not isinstance(candle, NativeMinuteCandle):
        raise ValueError("Expected native Binance validated candle object")
    if candle.period_start.tzinfo is None or candle.period_start.utcoffset() is None:
        raise ValueError("Candle timestamp must be UTC-aware")
    if candle.period_start.utcoffset().total_seconds() != 0:
        raise ValueError("Binance native candle timestamp must be UTC")
    for field in DECIMAL_FIELDS:
        x = getattr(candle, field)
        if not isinstance(x, Decimal) or not x.is_finite():
            raise ValueError(f"Nonfinite/nondecimal native field: {field}")
    if any(getattr(candle, field) <= 0 for field in
           ("open_price", "high_price", "low_price", "close_price")):
        raise ValueError("Native prices must be positive")
    if any(getattr(candle, field) < 0 for field in
           ("base_volume", "quote_volume", "taker_buy_base_volume",
            "taker_buy_quote_volume")):
        raise ValueError("Native volumes must be nonnegative")
    if (candle.high_price < max(candle.open_price, candle.close_price, candle.low_price)
            or candle.low_price > min(candle.open_price, candle.close_price,
                                      candle.high_price)
            or candle.taker_buy_base_volume > candle.base_volume
            or candle.taker_buy_quote_volume > candle.quote_volume
            or isinstance(candle.trade_count, bool)
            or not isinstance(candle.trade_count, int)
            or candle.trade_count < 0):
        raise ValueError("Inconsistent native candle OHLCV or trade count")


def row_matches_candle(row: tuple, candle: NativeMinuteCandle) -> bool:
    """Compare ALL economically relevant native fields, not just close price."""
    return (
        row[0] == candle.period_start
        and tuple(row[1:9]) == (
            candle.open_price, candle.high_price, candle.low_price,
            candle.close_price, candle.base_volume, candle.quote_volume,
            candle.trade_count, candle.taker_buy_base_volume,
        )
        and row[9] == candle.taker_buy_quote_volume
        and row[10] is True
        and row[11] == "validated"
        and row[12] is not None
    )


def read_candle_rows(cur, source_id: int, instrument_id: int,
                     start: datetime, end: datetime) -> list[tuple]:
    cur.execute(
        """
        SELECT period_start, open_price, high_price, low_price, close_price,
               base_volume, quote_volume, trade_count, taker_buy_base_volume,
               taker_buy_quote_volume, is_final, quality_state, source_run_id
        FROM market.spot_candles_1m
        WHERE source_id = %s AND instrument_id = %s
          AND period_start >= %s AND period_start < %s
        ORDER BY period_start
        """,
        (source_id, instrument_id, start, end),
    )
    return cur.fetchall()
