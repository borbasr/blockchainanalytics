-- Node1 M4.1: canonical, venue-aware spot OHLCV and trade hypertables.
-- Requires migrations 0001-0004 and TimescaleDB 2.28.3.
-- This is a schema-only step: no collectors, backfill, compression or retention.
-- Existing Binance-only prototype tables are deliberately not migrated.
DO $m4_guard$
BEGIN
    IF (SELECT extversion FROM pg_extension WHERE extname = 'timescaledb') IS NULL THEN
        RAISE EXCEPTION 'TimescaleDB extension must already exist';
    END IF;
    IF to_regclass('market.binance_spot_1m') IS NOT NULL THEN
        RAISE EXCEPTION 'Legacy Binance-only table exists: review/manual migration required before M4';
    END IF;
END
$m4_guard$;

-- Native one-minute candle from a particular venue's SPOT instrument.
-- One timestamp is the UTC-aligned start of the half-open minute.
-- Rows in distinct venues are never silently mixed or deduplicated together.
CREATE TABLE market.spot_candles_1m (
    source_id BIGINT NOT NULL,
    instrument_id BIGINT NOT NULL,
    period_start TIMESTAMPTZ NOT NULL,
    open_price NUMERIC NOT NULL,
    high_price NUMERIC NOT NULL,
    low_price NUMERIC NOT NULL,
    close_price NUMERIC NOT NULL,
    base_volume NUMERIC NOT NULL,
    quote_volume NUMERIC,
    trade_count BIGINT,
    taker_buy_base_volume NUMERIC,
    taker_buy_quote_volume NUMERIC,
    is_final BOOLEAN NOT NULL DEFAULT TRUE,
    quality_state TEXT NOT NULL DEFAULT 'raw'
        CHECK (quality_state IN ('raw', 'validated', 'rejected')),
    source_run_id BIGINT REFERENCES ingestion.runs(run_id),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, instrument_id, period_start),
    FOREIGN KEY (source_id, instrument_id)
        REFERENCES registry.instruments(source_id, instrument_id),
    CHECK (period_start = date_bin('1 minute', period_start,
                                  TIMESTAMPTZ '1970-01-01 00:00:00+00')),
    CHECK (open_price > 0 AND high_price > 0 AND low_price > 0 AND close_price > 0),
    CHECK (high_price >= GREATEST(open_price, close_price, low_price)),
    CHECK (low_price <= LEAST(open_price, close_price, high_price)),
    CHECK (high_price < 'Infinity'::numeric),
    CHECK (base_volume >= 0 AND base_volume < 'Infinity'::numeric),
    CHECK (quote_volume IS NULL OR (quote_volume >= 0 AND quote_volume < 'Infinity'::numeric)),
    CHECK (trade_count IS NULL OR trade_count >= 0),
    CHECK (taker_buy_base_volume IS NULL OR
           (taker_buy_base_volume >= 0 AND taker_buy_base_volume < 'Infinity'::numeric)),
    CHECK (taker_buy_quote_volume IS NULL OR
           (taker_buy_quote_volume >= 0 AND taker_buy_quote_volume < 'Infinity'::numeric)),
    CHECK (taker_buy_base_volume IS NULL OR taker_buy_base_volume <= base_volume),
    CHECK (quote_volume IS NULL OR taker_buy_quote_volume IS NULL OR
           taker_buy_quote_volume <= quote_volume),
    CHECK (quality_state <> 'validated' OR is_final)
);

-- The partitioning time column appears in every UNIQUE/PRIMARY constraint.
-- migrate_data FALSE prevents silent conversion of existing production data.
SELECT create_hypertable(
    'market.spot_candles_1m'::regclass, 'period_start',
    chunk_time_interval => INTERVAL '7 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);
CREATE INDEX spot_candles_1m_instrument_time_idx
    ON market.spot_candles_1m (source_id, instrument_id, period_start DESC);
CREATE INDEX spot_candles_1m_quality_time_idx
    ON market.spot_candles_1m (quality_state, period_start DESC);

-- Native trade events. Never merge or synthesize these from 10-second bars.
-- A provider-supplied unique trade ID (or separately justified durable
-- synthetic event key) is required for idempotent replays.
CREATE TABLE market.spot_trades (
    source_id BIGINT NOT NULL,
    instrument_id BIGINT NOT NULL,
    trade_at TIMESTAMPTZ NOT NULL,
    native_trade_id TEXT NOT NULL,
    price NUMERIC NOT NULL,
    base_quantity NUMERIC NOT NULL,
    quote_quantity NUMERIC,
    aggressor_side TEXT CHECK (aggressor_side IN ('buy', 'sell', 'unknown')),
    quality_state TEXT NOT NULL DEFAULT 'raw'
        CHECK (quality_state IN ('raw', 'validated', 'rejected')),
    source_run_id BIGINT REFERENCES ingestion.runs(run_id),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, instrument_id, trade_at, native_trade_id),
    FOREIGN KEY (source_id, instrument_id)
        REFERENCES registry.instruments(source_id, instrument_id),
    CHECK (native_trade_id <> ''),
    CHECK (price > 0 AND price < 'Infinity'::numeric),
    CHECK (base_quantity > 0 AND base_quantity < 'Infinity'::numeric),
    CHECK (quote_quantity IS NULL OR (quote_quantity >= 0 AND quote_quantity < 'Infinity'::numeric))
);
SELECT create_hypertable(
    'market.spot_trades'::regclass, 'trade_at',
    chunk_time_interval => INTERVAL '1 day',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);
CREATE INDEX spot_trades_instrument_time_idx
    ON market.spot_trades(source_id, instrument_id, trade_at DESC);

COMMENT ON TABLE market.spot_candles_1m IS
    'Source/venue-specific finalized or provisional native 1m spot OHLCV; UTC [start,start+1m)';
COMMENT ON TABLE market.spot_trades IS
    'Source/venue-specific native trade events, not synthetic candles or cross-venue prices';
COMMENT ON COLUMN market.spot_trades.aggressor_side IS
    'Actual taker/aggressor buy or sell, normalized only if provider semantics verified';
COMMENT ON COLUMN market.spot_candles_1m.source_run_id IS
    'Optional provenance to ingestion.runs; runtime must verify job source/instrument match';

ALTER TABLE market.spot_candles_1m OWNER TO node1_owner;
ALTER TABLE market.spot_trades OWNER TO node1_owner;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA market TO node1_collector;
GRANT SELECT ON ALL TABLES IN SCHEMA market TO node1_processor;
-- Reporter has no USAGE/SELECT on market; views in reporting arrive in M6.
