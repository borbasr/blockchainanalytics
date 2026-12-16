-- Node1 0018: Bitcoin extended on-chain indicators (PHASE 4b, method onchain-extended/1).
-- Requires 0017. Additive: one new table and one view; nothing existing is changed.
-- Definitions: docs/blockchain/PHASE4_PLAN.md, blockchain/bitcoin/onchain_advanced.py.
DO $guard$
BEGIN
    IF to_regclass('analytics.onchain_advanced_1d') IS NULL THEN
        RAISE EXCEPTION 'Migration 0017 (advanced on-chain table) must be applied first';
    END IF;
END
$guard$;

-- One row per UTC day [bucket_start, +1 day). NULL = not computable; never 0 as a placeholder
-- (hashrate_hs is 0 on a day without blocks – that is an observation, not a placeholder).
CREATE TABLE analytics.onchain_extended_1d (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    hashrate_hs NUMERIC NOT NULL CHECK (hashrate_hs >= 0),   -- estimated hashes per second
    investor_cap_usd NUMERIC,           -- realized cap - Thermocap
    true_market_mean_usd NUMERIC,       -- investor cap / (Liveliness x supply)
    average_cap_usd NUMERIC,
    delta_cap_usd NUMERIC,
    delta_price_usd NUMERIC,
    cvdd_usd NUMERIC,
    transfer_price_usd NUMERIC,
    balanced_price_usd NUMERIC,
    sth_sopr DOUBLE PRECISION,
    lth_sopr DOUBLE PRECISION,
    aviv_ratio DOUBLE PRECISION,
    difficulty DOUBLE PRECISION,        -- of the day's last block
    flags TEXT[] NOT NULL DEFAULT '{}',
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (asset_id, method_version, bucket_start),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
SELECT create_hypertable(
    'analytics.onchain_extended_1d'::regclass, 'bucket_start',
    chunk_time_interval => INTERVAL '365 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

CREATE VIEW reporting.btc_onchain_extended_1d AS
SELECT m.bucket_start, m.hashrate_hs, m.hashrate_hs / 1e18 AS hashrate_ehs, m.difficulty,
       m.sth_sopr, m.lth_sopr, m.investor_cap_usd, m.true_market_mean_usd, m.aviv_ratio,
       m.average_cap_usd, m.delta_cap_usd, m.delta_price_usd, m.cvdd_usd, m.transfer_price_usd,
       m.balanced_price_usd, m.flags, m.method_version
FROM analytics.onchain_extended_1d m
JOIN registry.assets a ON a.asset_id = m.asset_id AND a.asset_code = 'BTC';

GRANT SELECT ON analytics.onchain_extended_1d TO node1_processor;
GRANT SELECT, INSERT ON analytics.onchain_extended_1d TO node1_live_writer;
GRANT SELECT ON reporting.btc_onchain_extended_1d TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.onchain_extended_1d IS
    'Bitcoin extended on-chain indicators per UTC day, method onchain-extended/1 '
    '(blockchain/bitcoin/onchain_advanced.py): STH / LTH SOPR, hash-rate estimate, difficulty, '
    'True Market Mean, AVIV, Delta price, CVDD, Balanced price. NULL where not computable.';
