-- Node1 0017: Bitcoin advanced on-chain indicators (PHASE 4a, method onchain-advanced/1).
-- Requires 0015 (on-chain tables) and 0016 (insert-only live writer role).
-- Additive: one new table and two views; no existing table, row or grant is changed.
-- Plan and definitions: docs/blockchain/PHASE4_PLAN.md, blockchain/bitcoin/onchain_advanced.py.
DO $guard$
BEGIN
    IF to_regclass('analytics.onchain_age_bands_1d') IS NULL THEN
        RAISE EXCEPTION 'Migration 0015 (on-chain tables) must be applied first';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_live_writer') THEN
        RAISE EXCEPTION 'Migration 0016 (node1_live_writer) must be applied first';
    END IF;
END
$guard$;

-- One row per UTC day [bucket_start, +1 day). USD amounts are exact (NUMERIC), ratios floats.
-- NULL = not computable (no price yet / trailing window not full); never 0 as a placeholder.
CREATE TABLE analytics.onchain_advanced_1d (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    issuance_sats BIGINT NOT NULL,          -- coinbase value - fees (a miner may claim less)
    miner_fees_sats BIGINT NOT NULL CHECK (miner_fees_sats >= 0),
    miner_revenue_sats BIGINT NOT NULL CHECK (miner_revenue_sats >= 0),
    issuance_usd NUMERIC,
    miner_fees_usd NUMERIC CHECK (miner_fees_usd IS NULL OR miner_fees_usd >= 0),
    miner_revenue_usd NUMERIC CHECK (miner_revenue_usd IS NULL OR miner_revenue_usd >= 0),
    thermocap_usd NUMERIC,                  -- cumulative issuance in USD
    miner_revenue_cum_usd NUMERIC,          -- cumulative issuance + fees in USD
    hodl_bank_usd NUMERIC,
    net_realized_pl_usd NUMERIC,
    fee_share DOUBLE PRECISION,
    puell_multiple DOUBLE PRECISION,
    thermocap_ratio DOUBLE PRECISION,
    rhodl_ratio_raw DOUBLE PRECISION,
    rhodl_ratio DOUBLE PRECISION,
    sth_mvrv DOUBLE PRECISION,
    lth_mvrv DOUBLE PRECISION,
    liveliness DOUBLE PRECISION CHECK (liveliness IS NULL OR liveliness BETWEEN 0 AND 1),
    reserve_risk DOUBLE PRECISION,
    realized_pl_ratio DOUBLE PRECISION,
    flags TEXT[] NOT NULL DEFAULT '{}',
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (asset_id, method_version, bucket_start),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
SELECT create_hypertable(
    'analytics.onchain_advanced_1d'::regclass, 'bucket_start',
    chunk_time_interval => INTERVAL '365 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

CREATE VIEW reporting.btc_onchain_advanced_1d AS
SELECT m.bucket_start, m.issuance_sats / 100000000.0 AS issuance_btc,
       m.miner_fees_sats / 100000000.0 AS miner_fees_btc,
       m.miner_revenue_sats / 100000000.0 AS miner_revenue_btc,
       m.issuance_usd, m.miner_fees_usd, m.miner_revenue_usd, m.fee_share, m.puell_multiple,
       m.thermocap_usd, m.miner_revenue_cum_usd, m.thermocap_ratio, m.rhodl_ratio_raw,
       m.rhodl_ratio, m.sth_mvrv, m.lth_mvrv, m.liveliness, m.hodl_bank_usd, m.reserve_risk,
       m.net_realized_pl_usd, m.realized_pl_ratio, m.flags, m.method_version
FROM analytics.onchain_advanced_1d m
JOIN registry.assets a ON a.asset_id = m.asset_id AND a.asset_code = 'BTC';

-- HODL waves: each age band's share of the supply and of the realized cap (12 bands per day).
CREATE VIEW reporting.btc_onchain_hodl_waves_1d AS
SELECT b.day, b.band,
       b.supply_sats::NUMERIC / NULLIF(sum(b.supply_sats) OVER w, 0) AS supply_share,
       b.realized_cap_usd / NULLIF(sum(b.realized_cap_usd) OVER w, 0) AS realized_cap_share,
       b.method_version
FROM analytics.onchain_age_bands_1d b
JOIN registry.assets a ON a.asset_id = b.asset_id AND a.asset_code = 'BTC'
WHERE b.band NOT IN ('sth', 'lth')
WINDOW w AS (PARTITION BY b.asset_id, b.method_version, b.day);

GRANT SELECT ON analytics.onchain_advanced_1d TO node1_processor;
GRANT SELECT, INSERT ON analytics.onchain_advanced_1d TO node1_live_writer;
GRANT SELECT ON reporting.btc_onchain_advanced_1d, reporting.btc_onchain_hodl_waves_1d
    TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.onchain_advanced_1d IS
    'Bitcoin advanced on-chain indicators per UTC day, method onchain-advanced/1 '
    '(blockchain/bitcoin/onchain_advanced.py): miner issuance / fees / revenue, Puell Multiple, '
    'Thermocap, RHODL, STH / LTH MVRV, Liveliness, Reserve Risk, realized P/L ratios. '
    'NULL where no price exists or a trailing window is not full.';
