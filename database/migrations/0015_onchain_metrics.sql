-- Node1: Bitcoin on-chain indicators for Grafana (method onchain-core/1, PHASE 3; design decisions
-- 2026-11-06/10: hybrid storage – only aggregates in PostgreSQL; daily for the whole history,
-- hourly from 2018, age bands). Requires 0014. Additive: three new tables, three reporting
-- views, a wider file_role check. Binance and reference tables are not touched.
-- Data is loaded by scripts/import_onchain_metrics.py (transactional, idempotent).
DO $m15_guard$
BEGIN
    IF to_regclass('analytics.reference_price_1m') IS NULL
       OR to_regclass('ingestion.source_files') IS NULL THEN
        RAISE EXCEPTION 'Migration 0014 must be applied first';
    END IF;
END
$m15_guard$;

ALTER TABLE ingestion.source_files DROP CONSTRAINT source_files_file_role_check;
ALTER TABLE ingestion.source_files ADD CONSTRAINT source_files_file_role_check
    CHECK (file_role IN ('venue_daily_bars', 'reference_daily', 'reviews', 'reference_minute',
                         'onchain_indicators'));

-- One row per UTC day [bucket_start, +1 day). USD amounts are exact (NUMERIC), ratios are floats.
-- NULL = not computable (no price); never 0 as a placeholder.
CREATE TABLE analytics.onchain_metrics_1d (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    price_usd NUMERIC CHECK (price_usd IS NULL OR price_usd > 0),
    supply_sats BIGINT NOT NULL CHECK (supply_sats >= 0),
    market_cap_usd NUMERIC CHECK (market_cap_usd IS NULL OR market_cap_usd >= 0),
    realized_cap_usd NUMERIC CHECK (realized_cap_usd IS NULL OR realized_cap_usd >= 0),
    realized_price_usd NUMERIC CHECK (realized_price_usd IS NULL OR realized_price_usd >= 0),
    mvrv DOUBLE PRECISION,
    mvrv_z DOUBLE PRECISION,
    nupl DOUBLE PRECISION,
    sopr DOUBLE PRECISION,
    asopr DOUBLE PRECISION,
    realized_profit_usd NUMERIC CHECK (realized_profit_usd IS NULL OR realized_profit_usd >= 0),
    realized_loss_usd NUMERIC CHECK (realized_loss_usd IS NULL OR realized_loss_usd >= 0),
    cdd_coin_days NUMERIC NOT NULL CHECK (cdd_coin_days >= 0),
    dormancy_days DOUBLE PRECISION,
    created_sats BIGINT NOT NULL CHECK (created_sats >= 0),
    spent_sats BIGINT NOT NULL CHECK (spent_sats >= 0),
    fees_sats BIGINT NOT NULL CHECK (fees_sats >= 0),
    n_tx BIGINT NOT NULL CHECK (n_tx >= 0),
    n_blocks BIGINT NOT NULL CHECK (n_blocks >= 0),
    flags TEXT[] NOT NULL DEFAULT '{}',
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (asset_id, method_version, bucket_start),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
SELECT create_hypertable(
    'analytics.onchain_metrics_1d'::regclass, 'bucket_start',
    chunk_time_interval => INTERVAL '365 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

-- Same columns per UTC hour (no Z-score); filled from 2018-01-01 (minute reference).
CREATE TABLE analytics.onchain_metrics_1h (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    price_usd NUMERIC CHECK (price_usd IS NULL OR price_usd > 0),
    supply_sats BIGINT NOT NULL CHECK (supply_sats >= 0),
    market_cap_usd NUMERIC CHECK (market_cap_usd IS NULL OR market_cap_usd >= 0),
    realized_cap_usd NUMERIC CHECK (realized_cap_usd IS NULL OR realized_cap_usd >= 0),
    realized_price_usd NUMERIC CHECK (realized_price_usd IS NULL OR realized_price_usd >= 0),
    mvrv DOUBLE PRECISION,
    nupl DOUBLE PRECISION,
    sopr DOUBLE PRECISION,
    asopr DOUBLE PRECISION,
    realized_profit_usd NUMERIC CHECK (realized_profit_usd IS NULL OR realized_profit_usd >= 0),
    realized_loss_usd NUMERIC CHECK (realized_loss_usd IS NULL OR realized_loss_usd >= 0),
    cdd_coin_days NUMERIC NOT NULL CHECK (cdd_coin_days >= 0),
    dormancy_days DOUBLE PRECISION,
    created_sats BIGINT NOT NULL CHECK (created_sats >= 0),
    spent_sats BIGINT NOT NULL CHECK (spent_sats >= 0),
    fees_sats BIGINT NOT NULL CHECK (fees_sats >= 0),
    n_tx BIGINT NOT NULL CHECK (n_tx >= 0),
    n_blocks BIGINT NOT NULL CHECK (n_blocks >= 0),
    flags TEXT[] NOT NULL DEFAULT '{}',
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (asset_id, method_version, bucket_start),
    CHECK (bucket_start = date_bin('1 hour', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
SELECT create_hypertable(
    'analytics.onchain_metrics_1h'::regclass, 'bucket_start',
    chunk_time_interval => INTERVAL '30 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

-- Supply and cost basis per age band at the end of each UTC day (12 bands + the 155-day
-- short-term / long-term holder split; the 12 bands and sth + lth each sum to the supply).
CREATE TABLE analytics.onchain_age_bands_1d (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    day TIMESTAMPTZ NOT NULL,
    band TEXT NOT NULL CHECK (band IN ('lt_1d', '1d_1w', '1w_1m', '1m_3m', '3m_6m', '6m_12m',
                                       '1y_2y', '2y_3y', '3y_5y', '5y_7y', '7y_10y', 'gt_10y',
                                       'sth', 'lth')),
    supply_sats BIGINT NOT NULL CHECK (supply_sats >= 0),
    realized_cap_usd NUMERIC CHECK (realized_cap_usd IS NULL OR realized_cap_usd >= 0),
    realized_price_usd NUMERIC CHECK (realized_price_usd IS NULL OR realized_price_usd >= 0),
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (asset_id, method_version, day, band),
    CHECK (day = date_bin('1 day', day, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
SELECT create_hypertable(
    'analytics.onchain_age_bands_1d'::regclass, 'day',
    chunk_time_interval => INTERVAL '365 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

CREATE VIEW reporting.btc_onchain_1d AS
SELECT m.bucket_start, m.price_usd, m.supply_sats, m.supply_sats / 100000000.0 AS supply_btc,
       m.market_cap_usd, m.realized_cap_usd, m.realized_price_usd, m.mvrv, m.mvrv_z, m.nupl,
       m.sopr, m.asopr, m.realized_profit_usd, m.realized_loss_usd,
       m.realized_profit_usd - m.realized_loss_usd AS net_realized_pl_usd, m.cdd_coin_days,
       m.dormancy_days, m.created_sats, m.spent_sats, m.fees_sats, m.n_tx, m.n_blocks, m.flags,
       m.method_version
FROM analytics.onchain_metrics_1d m
JOIN registry.assets a ON a.asset_id = m.asset_id AND a.asset_code = 'BTC';

CREATE VIEW reporting.btc_onchain_1h AS
SELECT m.bucket_start, m.price_usd, m.supply_sats, m.supply_sats / 100000000.0 AS supply_btc,
       m.market_cap_usd, m.realized_cap_usd, m.realized_price_usd, m.mvrv,
       NULL::DOUBLE PRECISION AS mvrv_z, m.nupl, m.sopr, m.asopr, m.realized_profit_usd,
       m.realized_loss_usd, m.realized_profit_usd - m.realized_loss_usd AS net_realized_pl_usd,
       m.cdd_coin_days, m.dormancy_days, m.created_sats, m.spent_sats, m.fees_sats, m.n_tx,
       m.n_blocks, m.flags, m.method_version
FROM analytics.onchain_metrics_1h m
JOIN registry.assets a ON a.asset_id = m.asset_id AND a.asset_code = 'BTC';

CREATE VIEW reporting.btc_onchain_age_bands_1d AS
SELECT b.day, b.band, b.supply_sats, b.supply_sats / 100000000.0 AS supply_btc,
       b.realized_cap_usd, b.realized_price_usd, b.method_version
FROM analytics.onchain_age_bands_1d b
JOIN registry.assets a ON a.asset_id = b.asset_id AND a.asset_code = 'BTC';

GRANT SELECT ON analytics.onchain_metrics_1d, analytics.onchain_metrics_1h,
    analytics.onchain_age_bands_1d TO node1_processor;
GRANT SELECT ON reporting.btc_onchain_1d, reporting.btc_onchain_1h,
    reporting.btc_onchain_age_bands_1d TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.onchain_metrics_1d IS
    'Bitcoin on-chain indicators per UTC day, method onchain-core/1 (blockchain/bitcoin/onchain.py): '
    'supply, market / realized cap, realized price, MVRV, Z-score, NUPL, SOPR, realized P/L, CDD. '
    'NULL where no price exists; flags explain (pre_market, daily_price, price_missing).';
