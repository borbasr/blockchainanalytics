-- Node1: mark 1m candles that fill a confirmed-unavailable USDC minute with the USDT candle.
-- Design decision 2026-10-28 (see shared/market_policy.py). Requires 0001-0008.
-- Additive: one nullable column (NULL = native candle of the instrument's own quote) and a
-- CHECK constraint. No data is changed; existing rows stay NULL (native USDC).
ALTER TABLE market.spot_candles_1m ADD COLUMN substituted_from TEXT;

ALTER TABLE market.spot_candles_1m
    ADD CONSTRAINT spot_candles_1m_substituted_from_check
    CHECK (substituted_from IS NULL OR substituted_from = 'USDT');

COMMENT ON COLUMN market.spot_candles_1m.substituted_from IS
    'NULL = native candle of this instrument. ''USDT'' = USDC minute confirmed unavailable at the '
    'provider, filled with the same base asset''s USDT candle (1 USDT treated as 1 USD).';
