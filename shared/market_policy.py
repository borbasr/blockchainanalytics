"""Node1 default spot quote-asset policy.

USDC is the primary USD-stablecoin spot quote. Source-native quote identities remain
distinct: an API USDT series is never presented as native USDC.

Design decision 2026-10-28: where the USDC market of a base asset is *confirmed unavailable*
(a gap marked 'unavailable' after repeated identical provider answers), the minute may be
filled with the same base asset's USDT candle. Such rows are stored under the USDC instrument
(one pair for all consumers) and are always marked `substituted_from = 'USDT'`; native USDC
rows are never overwritten. Minutes with neither USDC nor USDT stay explicit gaps (never 0).
"""

PRIMARY_SPOT_QUOTE_ASSET = "USDC"
FALLBACK_SPOT_QUOTE_ASSET = "USDT"  # only for marked fills of confirmed-unavailable USDC minutes

# Candidates for verification; presence/status is NOT assumed or seeded.
DEFAULT_BINANCE_SPOT_SYMBOLS = (
    "BTCUSDC",
    "ETHUSDC",
    "SOLUSDC",
    "RAYUSDC",
)


def require_primary_quote(quote_asset: str) -> str:
    """Fail closed when exchange metadata declares any unexpected quote asset."""
    if quote_asset != PRIMARY_SPOT_QUOTE_ASSET:
        raise ValueError(
            f"Unexpected spot quote asset {quote_asset!r}; "
            f"Node1 primary quote is {PRIMARY_SPOT_QUOTE_ASSET} (no fallback)"
        )
    return quote_asset


def fallback_symbol(primary_symbol: str) -> str:
    """BTCUSDC -> BTCUSDT: the only allowed substitute series for a primary USDC symbol."""
    if (not isinstance(primary_symbol, str)
            or not primary_symbol.endswith(PRIMARY_SPOT_QUOTE_ASSET)
            or len(primary_symbol) <= len(PRIMARY_SPOT_QUOTE_ASSET)):
        raise ValueError(f"{primary_symbol!r} is not a primary {PRIMARY_SPOT_QUOTE_ASSET} symbol")
    return primary_symbol[: -len(PRIMARY_SPOT_QUOTE_ASSET)] + FALLBACK_SPOT_QUOTE_ASSET
