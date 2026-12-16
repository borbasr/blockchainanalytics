-- Node1: hourly and daily OHLCV of the 1m spot candles for dashboards (Grafana) and analysis.
-- Requires 0001-0009 and TimescaleDB. Additive and read-only for existing data: two continuous
-- aggregates (created WITH NO DATA, filled by their refresh policies / a manual refresh) and three
-- convenience views with the symbol. No existing table or row is changed.
--
-- OHLCV rules: open = first minute's open, close = last minute's close, high = max, low = min,
-- volumes and trade counts = sum. Every bucket also says how many minutes it contains
-- ("minutes", 60 or 1440 when complete) and how many of them are USDT-filled
-- ("substituted_minutes"), so incomplete or substituted periods stay visible.
-- Buckets are UTC; weeks start on Monday 00:00 UTC.
DO $m10_guard$
BEGIN
    IF (SELECT extversion FROM pg_extension WHERE extname = 'timescaledb') IS NULL THEN
        RAISE EXCEPTION 'TimescaleDB extension must already exist';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                   WHERE table_schema = 'market' AND table_name = 'spot_candles_1m'
                     AND column_name = 'substituted_from') THEN
        RAISE EXCEPTION 'Migration 0009 (substituted_from) must be applied first';
    END IF;
END
$m10_guard$;

CREATE MATERIALIZED VIEW reporting.spot_candles_1h_agg
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT source_id,
       instrument_id,
       time_bucket(INTERVAL '1 hour', period_start) AS bucket_start,
       first(open_price, period_start) AS open_price,
       max(high_price) AS high_price,
       min(low_price) AS low_price,
       last(close_price, period_start) AS close_price,
       sum(base_volume) AS base_volume,
       sum(quote_volume) AS quote_volume,
       sum(trade_count) AS trade_count,
       sum(taker_buy_base_volume) AS taker_buy_base_volume,
       sum(taker_buy_quote_volume) AS taker_buy_quote_volume,
       count(*) AS minutes,
       count(*) FILTER (WHERE substituted_from IS NOT NULL) AS substituted_minutes
FROM market.spot_candles_1m
GROUP BY source_id, instrument_id, time_bucket(INTERVAL '1 hour', period_start)
WITH NO DATA;

CREATE MATERIALIZED VIEW reporting.spot_candles_1d_agg
WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT source_id,
       instrument_id,
       time_bucket(INTERVAL '1 day', period_start) AS bucket_start,
       first(open_price, period_start) AS open_price,
       max(high_price) AS high_price,
       min(low_price) AS low_price,
       last(close_price, period_start) AS close_price,
       sum(base_volume) AS base_volume,
       sum(quote_volume) AS quote_volume,
       sum(trade_count) AS trade_count,
       sum(taker_buy_base_volume) AS taker_buy_base_volume,
       sum(taker_buy_quote_volume) AS taker_buy_quote_volume,
       count(*) AS minutes,
       count(*) FILTER (WHERE substituted_from IS NOT NULL) AS substituted_minutes
FROM market.spot_candles_1m
GROUP BY source_id, instrument_id, time_bucket(INTERVAL '1 day', period_start)
WITH NO DATA;

-- start_offset NULL: the policy covers the whole history, but a refresh only recomputes buckets
-- whose minutes changed (invalidation log), so late backfills / USDT fills are picked up too.
-- The newest, still-open buckets come from the raw minutes in real time (materialized_only=false).
SELECT add_continuous_aggregate_policy('reporting.spot_candles_1h_agg',
    start_offset => NULL, end_offset => INTERVAL '1 hour',
    schedule_interval => INTERVAL '10 minutes');
SELECT add_continuous_aggregate_policy('reporting.spot_candles_1d_agg',
    start_offset => NULL, end_offset => INTERVAL '1 day',
    schedule_interval => INTERVAL '1 hour');

-- Convenience views: the same rows with the venue symbol and quote asset.
CREATE VIEW reporting.spot_candles_1h AS
SELECT m.native_symbol AS symbol, s.source_code AS source, a.*
FROM reporting.spot_candles_1h_agg a
JOIN registry.sources s ON s.source_id = a.source_id
JOIN registry.instrument_symbols m
  ON m.source_id = a.source_id AND m.instrument_id = a.instrument_id AND m.valid_to IS NULL;

CREATE VIEW reporting.spot_candles_1d AS
SELECT m.native_symbol AS symbol, s.source_code AS source, a.*
FROM reporting.spot_candles_1d_agg a
JOIN registry.sources s ON s.source_id = a.source_id
JOIN registry.instrument_symbols m
  ON m.source_id = a.source_id AND m.instrument_id = a.instrument_id AND m.valid_to IS NULL;

-- Weekly candles computed on the fly from the daily ones (at most 7 rows per bucket).
CREATE VIEW reporting.spot_candles_1w AS
SELECT symbol, source, source_id, instrument_id,
       time_bucket(INTERVAL '1 week', bucket_start) AS bucket_start,
       first(open_price, bucket_start) AS open_price,
       max(high_price) AS high_price,
       min(low_price) AS low_price,
       last(close_price, bucket_start) AS close_price,
       sum(base_volume) AS base_volume,
       sum(quote_volume) AS quote_volume,
       sum(trade_count) AS trade_count,
       sum(taker_buy_base_volume) AS taker_buy_base_volume,
       sum(taker_buy_quote_volume) AS taker_buy_quote_volume,
       sum(minutes) AS minutes,
       sum(substituted_minutes) AS substituted_minutes
FROM reporting.spot_candles_1d
GROUP BY symbol, source, source_id, instrument_id, time_bucket(INTERVAL '1 week', bucket_start);

GRANT SELECT ON reporting.spot_candles_1h_agg, reporting.spot_candles_1d_agg,
    reporting.spot_candles_1h, reporting.spot_candles_1d, reporting.spot_candles_1w
    TO node1_reporter, node1_processor;

COMMENT ON VIEW reporting.spot_candles_1h IS
    'Hourly OHLCV per symbol (UTC). minutes < 60 = incomplete hour; substituted_minutes = '
    'USDT-filled minutes inside it.';
COMMENT ON VIEW reporting.spot_candles_1d IS
    'Daily OHLCV per symbol (UTC day). minutes < 1440 = incomplete day.';
COMMENT ON VIEW reporting.spot_candles_1w IS
    'Weekly OHLCV per symbol (Monday 00:00 UTC), computed from the daily aggregate.';
