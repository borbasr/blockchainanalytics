"""Binance Spot public read-only metadata and native one-minute candle adapter.

Uses ONLY Binance's public market-data hostname. Nothing is imported to Node1
PostgreSQL by this module. No keys, orders, account endpoints or scheduler.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

import httpx

from shared.market_policy import (
    PRIMARY_SPOT_QUOTE_ASSET,
    fallback_symbol,
    require_primary_quote,
)

BASE_URL = "https://data-api.binance.vision"
MINUTE_MS = 60_000
MAX_KLINES = 1000


@dataclass(frozen=True)
class SpotSymbolInfo:
    symbol: str
    base_asset: str
    quote_asset: str
    status: str
    spot_allowed: bool | None

    @property
    def confirmed_trading(self) -> bool:
        # A missing provider field is NOT evidence of active spot trading.
        return self.status == "TRADING" and self.spot_allowed is True


@dataclass(frozen=True)
class NativeMinuteCandle:
    period_start: datetime
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    base_volume: Decimal
    quote_volume: Decimal
    trade_count: int
    taker_buy_base_volume: Decimal
    taker_buy_quote_volume: Decimal


def validate_symbol(symbol: str) -> str:
    """Accept only USDC-quoted ASCII alphanumeric Binance Spot symbols."""
    if (not isinstance(symbol, str) or not 2 <= len(symbol) <= 32
            or not symbol.isascii() or not symbol.isalnum()):
        raise ValueError("Symbol must be 2..32 ASCII alphanumeric characters")
    normalized = symbol.upper()
    if (not normalized.endswith(PRIMARY_SPOT_QUOTE_ASSET)
            or len(normalized) <= len(PRIMARY_SPOT_QUOTE_ASSET)):
        raise ValueError(
            f"Binance spot symbol {normalized!r} is not {PRIMARY_SPOT_QUOTE_ASSET}-quoted; "
            "no other stablecoin fallback is allowed"
        )
    return normalized


def parse_exchange_symbol(payload: object, requested: str) -> SpotSymbolInfo:
    """Validate the exchangeInfo response for one, explicitly requested symbol."""
    requested = validate_symbol(requested)
    if not isinstance(payload, dict):
        raise ValueError("Binance exchangeInfo response must be an object")
    symbols = payload.get("symbols")
    if not isinstance(symbols, list) or len(symbols) != 1:
        raise ValueError("Expected exactly one Binance exchangeInfo symbol")
    item = symbols[0]
    if not isinstance(item, dict) or item.get("symbol") != requested:
        raise ValueError("Exchange symbol did not match the requested symbol")
    base = item.get("baseAsset")
    quote = item.get("quoteAsset")
    status = item.get("status")
    if not all(isinstance(x, str) and x for x in (base, quote, status)):
        raise ValueError("Missing Binance baseAsset/quoteAsset/status")
    require_primary_quote(quote)
    if f"{base}{quote}" != requested:
        raise ValueError("Binance reported base/quote does not match requested symbol")
    spot_allowed = item.get("isSpotTradingAllowed")
    if not isinstance(spot_allowed, bool):
        # Binance may change API fields; avoid assuming tradability.
        spot_allowed = None
    return SpotSymbolInfo(
        symbol=requested,
        base_asset=base,
        quote_asset=quote,
        status=status,
        spot_allowed=spot_allowed,
    )


def fetch_exchange_symbol(client: httpx.Client, symbol: str) -> SpotSymbolInfo:
    symbol = validate_symbol(symbol)
    response = client.get(f"{BASE_URL}/api/v3/exchangeInfo", params={"symbol": symbol})
    response.raise_for_status()
    return parse_exchange_symbol(response.json(), symbol)


def _positive_decimal(row: list, index: int, *, positive: bool) -> Decimal:
    try:
        value = Decimal(str(row[index]))
    except (ValueError, InvalidOperation, IndexError) as exc:
        raise ValueError(f"Invalid numeric kline field {index}") from exc
    if not value.is_finite() or (value <= 0 if positive else value < 0):
        raise ValueError(f"Out-of-range kline field {index}")
    return value


def parse_native_kline(row: object) -> NativeMinuteCandle:
    """Interpret Binance's native kline array, including volume and taker fields."""
    if not isinstance(row, list) or len(row) < 11:
        raise ValueError("Expected Binance kline array with >=11 fields")
    try:
        start_ms = int(row[0])
        close_ms = int(row[6])
        trade_count = int(row[8])
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("Invalid native kline timestamps or trade count") from exc
    if (start_ms < 0 or start_ms % MINUTE_MS != 0
            or close_ms != start_ms + MINUTE_MS - 1
            or trade_count < 0):
        raise ValueError("Invalid native minute interval or trade count")

    o = _positive_decimal(row, 1, positive=True)
    h = _positive_decimal(row, 2, positive=True)
    low = _positive_decimal(row, 3, positive=True)
    close = _positive_decimal(row, 4, positive=True)
    base = _positive_decimal(row, 5, positive=False)
    quote = _positive_decimal(row, 7, positive=False)
    taker_base = _positive_decimal(row, 9, positive=False)
    taker_quote = _positive_decimal(row, 10, positive=False)
    if (h < max(o, close, low) or low > min(o, close, h)
            or taker_base > base or taker_quote > quote):
        raise ValueError("Inconsistent native candle prices or volumes")
    return NativeMinuteCandle(
        period_start=datetime.fromtimestamp(start_ms / 1000, UTC),
        open_price=o,
        high_price=h,
        low_price=low,
        close_price=close,
        base_volume=base,
        quote_volume=quote,
        trade_count=trade_count,
        taker_buy_base_volume=taker_base,
        taker_buy_quote_volume=taker_quote,
    )


@dataclass(frozen=True)
class RejectedKline:
    """A provider row for a known minute that failed validation; never stored as a candle."""
    open_ms: int
    reason: str
    raw: list


MAX_REJECTED_PER_WINDOW = 5  # more than this points to a systematic problem: stop instead


def _aligned_open_ms(row: object) -> int | None:
    if not isinstance(row, list) or not row:
        return None
    try:
        value = int(row[0])
    except (TypeError, ValueError, OverflowError):
        return None
    return value if value >= 0 and value % MINUTE_MS == 0 else None


def fetch_native_klines_with_rejects(
    client: httpx.Client,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> tuple[list[NativeMinuteCandle], list[RejectedKline]]:
    """One bounded request for [start_ms,end_ms); invalid rows of a known minute are returned
    separately (e.g. a partial minute cut off by a Binance maintenance halt)."""
    return _fetch_klines(client, validate_symbol(symbol), start_ms, end_ms)


def fetch_fallback_klines_with_rejects(
    client: httpx.Client,
    primary_symbol: str,
    start_ms: int,
    end_ms: int,
) -> tuple[list[NativeMinuteCandle], list[RejectedKline]]:
    """USDT candles of the same base asset, ONLY to fill confirmed-unavailable USDC minutes.

    The caller must store them marked `substituted_from='USDT'` (see shared.market_policy).
    """
    return _fetch_klines(client, fallback_symbol(validate_symbol(primary_symbol)),
                         start_ms, end_ms)


def _fetch_klines(
    client: httpx.Client,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> tuple[list[NativeMinuteCandle], list[RejectedKline]]:
    if any(isinstance(x, bool) or not isinstance(x, int) for x in (start_ms, end_ms)):
        raise TypeError("Kline coordinates must be integer UTC milliseconds")
    if (start_ms < 0 or start_ms >= end_ms
            or start_ms % MINUTE_MS or end_ms % MINUTE_MS
            or end_ms - start_ms > MAX_KLINES * MINUTE_MS):
        raise ValueError("Kline request must be minute aligned, nonempty and <=1000 minutes")
    response = client.get(
        f"{BASE_URL}/api/v3/klines",
        params={
            "symbol": symbol,
            "interval": "1m",
            "startTime": start_ms,
            "endTime": end_ms - 1,
            "limit": (end_ms - start_ms) // MINUTE_MS,
        },
    )
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, list) or len(payload) > MAX_KLINES:
        raise ValueError("Unexpected Binance klines JSON response")
    candles: list[NativeMinuteCandle] = []
    rejected: list[RejectedKline] = []
    previous_ms = start_ms - MINUTE_MS
    for item in payload:
        try:
            candle = parse_native_kline(item)
            ms = int(candle.period_start.timestamp() * 1000)
        except ValueError as exc:
            ms = _aligned_open_ms(item)
            if ms is None:
                raise
            candle = None
            reason = str(exc)
        if ms <= previous_ms or not start_ms <= ms < end_ms:
            raise ValueError("Out-of-order, repeated or out-of-window candle")
        previous_ms = ms
        if candle is None:
            rejected.append(RejectedKline(ms, reason, list(item)))
        else:
            candles.append(candle)
    if len(rejected) > MAX_REJECTED_PER_WINDOW:
        raise ValueError(f"Too many invalid Binance candles in one window: {len(rejected)}")
    # Gaps in Binance response remain gaps; caller must not mark coverage complete.
    return candles, rejected


def fetch_native_klines(
    client: httpx.Client,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> list[NativeMinuteCandle]:
    """Strict variant: any invalid row fails the whole request (sandbox/recovery tools)."""
    candles, rejected = fetch_native_klines_with_rejects(client, symbol, start_ms, end_ms)
    if rejected:
        raise ValueError(rejected[0].reason)
    return candles


def sample_closed_window(now: datetime, minutes: int = 2) -> tuple[int, int]:
    """Avoid the live and just-closed minute to inspect older finalized candles."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must include timezone")
    if isinstance(minutes, bool) or not isinstance(minutes, int) or minutes < 1 or minutes > 10:
        raise ValueError("Sample minutes must be in [1,10]")
    now_ms = int(now.astimezone(UTC).timestamp() * 1000)
    end_ms = (now_ms // MINUTE_MS - 1) * MINUTE_MS
    if end_ms < minutes * MINUTE_MS:
        raise ValueError("Sample window precedes Unix epoch")
    return end_ms - minutes * MINUTE_MS, end_ms
