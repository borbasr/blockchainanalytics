-- Node1: minute BTC/USD reference price 2018 -> (method minute-mean-closes/1, design decisions
-- 2026-10-29/31/11-01). Requires 0013. Additive: one new hypertable, one
-- reporting view, a wider file_role check on ingestion.source_files. Binance tables untouched.
-- Data is loaded by scripts/import_minute_reference.py (transactional, idempotent).
DO $m14_guard$
BEGIN
    IF to_regclass('analytics.reference_price_daily') IS NULL
       OR to_regclass('ingestion.source_files') IS NULL THEN
        RAISE EXCEPTION 'Migration 0013 must be applied first';
    END IF;
END
$m14_guard$;

-- Monthly reference Parquet files are registered like the daily files.
ALTER TABLE ingestion.source_files DROP CONSTRAINT source_files_file_role_check;
ALTER TABLE ingestion.source_files ADD CONSTRAINT source_files_file_role_check
    CHECK (file_role IN ('venue_daily_bars', 'reference_daily', 'reviews', 'reference_minute'));

-- One row per UTC minute [minute, minute + 1 min) that had at least one venue observation;
-- a minute without any venue has NO row (never interpolated, never 0).
CREATE TABLE analytics.reference_price_1m (
    base_asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    quote_asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    minute TIMESTAMPTZ NOT NULL,
    price NUMERIC NOT NULL CHECK (price > 0),
    n_sources SMALLINT NOT NULL CHECK (n_sources BETWEEN 1 AND 4),
    sources JSONB NOT NULL,  -- venue -> close used in the mean (stablecoins at par)
    spread NUMERIC NOT NULL CHECK (spread >= 0),
    flags TEXT[] NOT NULL DEFAULT '{}',
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (base_asset_id, quote_asset_id, method_version, minute),
    CHECK (minute = date_bin('1 minute', minute, TIMESTAMPTZ '1970-01-01 00:00:00+00')),
    CHECK (jsonb_typeof(sources) = 'object')
);

-- ~44 000 rows per month, read by time range (Grafana, on-chain joins): monthly chunks.
SELECT create_hypertable(
    'analytics.reference_price_1m'::regclass, 'minute',
    chunk_time_interval => INTERVAL '30 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

CREATE VIEW reporting.btc_usd_minute_reference AS
SELECT r.minute, r.price, r.n_sources, r.sources, r.spread, r.flags, r.method_version
FROM analytics.reference_price_1m r
JOIN registry.assets b ON b.asset_id = r.base_asset_id AND b.asset_code = 'BTC'
JOIN registry.assets q ON q.asset_id = r.quote_asset_id AND q.asset_code = 'USD';

GRANT SELECT ON analytics.reference_price_1m TO node1_processor;
GRANT SELECT ON reporting.btc_usd_minute_reference TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.reference_price_1m IS
    'Minute reference price. BTC/USD minute-mean-closes/1: mean of the observed 1m closes of '
    'Binance BTCUSDC, Bitstamp, Coinbase, OKX BTC-USDT (stablecoins at par); outliers > 1 % '
    'dropped (excluded_outlier:<venue>), unresolved minutes flagged divergent; no venue = no row. '
    'See collectors/minute_reference.py.';
