-- Node1 0019: Bitcoin exchange flows and reserves (PHASE 5c, method exchange-flows/1).
-- Requires 0018. Additive: three new tables and four views; nothing existing is changed.
-- Definitions: docs/blockchain/PHASE5_PLAN.md §6, blockchain/bitcoin/exchange_flows.py.
-- The series are LOWER BOUNDS (identified addresses only) and are computed with the entities
-- known at the export tip (restated = true: not free of look-ahead, not for Node3 as is).
DO $guard$
BEGIN
    IF to_regclass('analytics.onchain_extended_1d') IS NULL THEN
        RAISE EXCEPTION 'Migration 0018 (extended on-chain table) must be applied first';
    END IF;
END
$guard$;

-- One row per owner and UTC day / hour [bucket_start, +step). An owner without activity in a
-- bucket has no row. USD is NULL where a contributing block has no price; never 0 instead.
-- label_version: one complete history per label / clustering state; versions never mix and a
-- stored version is never changed (a corrected run is loaded under a new label_version).
CREATE TABLE analytics.exchange_flows_1d (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    label_version TEXT NOT NULL,
    owner TEXT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    category TEXT NOT NULL CHECK (category IN ('exchange', 'custodian', 'etf', 'unknown')),
    confidence TEXT NOT NULL
        CHECK (confidence IN ('derived', 'inferred', 'third_party', 'unknown')),
    public_use BOOLEAN NOT NULL,        -- false: the source labels may not be published
    restated BOOLEAN NOT NULL,          -- true: entities use knowledge later than the bucket
    received_sats BIGINT NOT NULL CHECK (received_sats >= 0),
    sent_sats BIGINT NOT NULL CHECK (sent_sats >= 0),
    inflow_sats BIGINT NOT NULL CHECK (inflow_sats >= 0),
    outflow_sats BIGINT NOT NULL CHECK (outflow_sats >= 0),
    internal_sats BIGINT NOT NULL CHECK (internal_sats >= 0),
    x2x_in_sats BIGINT NOT NULL CHECK (x2x_in_sats >= 0),
    x2x_out_sats BIGINT NOT NULL CHECK (x2x_out_sats >= 0),
    deposits BIGINT NOT NULL CHECK (deposits >= 0),
    withdrawals BIGINT NOT NULL CHECK (withdrawals >= 0),
    inflow_usd NUMERIC,
    outflow_usd NUMERIC,
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (asset_id, method_version, label_version, owner, bucket_start),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
SELECT create_hypertable(
    'analytics.exchange_flows_1d'::regclass, 'bucket_start',
    chunk_time_interval => INTERVAL '365 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

CREATE TABLE analytics.exchange_flows_1h (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    label_version TEXT NOT NULL,
    owner TEXT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    category TEXT NOT NULL CHECK (category IN ('exchange', 'custodian', 'etf', 'unknown')),
    confidence TEXT NOT NULL
        CHECK (confidence IN ('derived', 'inferred', 'third_party', 'unknown')),
    public_use BOOLEAN NOT NULL,
    restated BOOLEAN NOT NULL,
    received_sats BIGINT NOT NULL CHECK (received_sats >= 0),
    sent_sats BIGINT NOT NULL CHECK (sent_sats >= 0),
    inflow_sats BIGINT NOT NULL CHECK (inflow_sats >= 0),
    outflow_sats BIGINT NOT NULL CHECK (outflow_sats >= 0),
    internal_sats BIGINT NOT NULL CHECK (internal_sats >= 0),
    x2x_in_sats BIGINT NOT NULL CHECK (x2x_in_sats >= 0),
    x2x_out_sats BIGINT NOT NULL CHECK (x2x_out_sats >= 0),
    deposits BIGINT NOT NULL CHECK (deposits >= 0),
    withdrawals BIGINT NOT NULL CHECK (withdrawals >= 0),
    inflow_usd NUMERIC,
    outflow_usd NUMERIC,
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (asset_id, method_version, label_version, owner, bucket_start),
    CHECK (bucket_start = date_bin('1 hour', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
SELECT create_hypertable(
    'analytics.exchange_flows_1h'::regclass, 'bucket_start',
    chunk_time_interval => INTERVAL '30 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

-- Unspent value on the analyst's identified scripts at the end of the day (running sum of
-- received - sent); a lower bound of the analyst's holdings.
CREATE TABLE analytics.exchange_reserve_1d (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    label_version TEXT NOT NULL,
    owner TEXT NOT NULL,
    bucket_start TIMESTAMPTZ NOT NULL,
    category TEXT NOT NULL CHECK (category IN ('exchange', 'custodian', 'etf', 'unknown')),
    confidence TEXT NOT NULL
        CHECK (confidence IN ('derived', 'inferred', 'third_party', 'unknown')),
    public_use BOOLEAN NOT NULL,
    restated BOOLEAN NOT NULL,
    reserve_sats BIGINT NOT NULL CHECK (reserve_sats >= 0),
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (asset_id, method_version, label_version, owner, bucket_start),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
SELECT create_hypertable(
    'analytics.exchange_reserve_1d'::regclass, 'bucket_start',
    chunk_time_interval => INTERVAL '365 days',
    migrate_data => FALSE,
    create_default_indexes => FALSE
);

CREATE VIEW reporting.btc_exchange_flows_1d AS
SELECT f.bucket_start, f.label_version, f.owner, f.category, f.confidence, f.public_use,
       f.restated,
       f.inflow_sats / 100000000.0 AS inflow_btc, f.outflow_sats / 100000000.0 AS outflow_btc,
       (f.inflow_sats - f.outflow_sats) / 100000000.0 AS netflow_btc,
       f.internal_sats / 100000000.0 AS internal_btc,
       f.x2x_in_sats / 100000000.0 AS x2x_in_btc, f.x2x_out_sats / 100000000.0 AS x2x_out_btc,
       f.received_sats / 100000000.0 AS received_btc, f.sent_sats / 100000000.0 AS sent_btc,
       f.deposits, f.withdrawals, f.inflow_usd, f.outflow_usd,
       f.inflow_usd - f.outflow_usd AS netflow_usd, f.method_version
FROM analytics.exchange_flows_1d f
JOIN registry.assets a ON a.asset_id = f.asset_id AND a.asset_code = 'BTC';

CREATE VIEW reporting.btc_exchange_flows_1h AS
SELECT f.bucket_start, f.label_version, f.owner, f.category, f.confidence, f.public_use,
       f.restated,
       f.inflow_sats / 100000000.0 AS inflow_btc, f.outflow_sats / 100000000.0 AS outflow_btc,
       (f.inflow_sats - f.outflow_sats) / 100000000.0 AS netflow_btc,
       f.internal_sats / 100000000.0 AS internal_btc,
       f.x2x_in_sats / 100000000.0 AS x2x_in_btc, f.x2x_out_sats / 100000000.0 AS x2x_out_btc,
       f.received_sats / 100000000.0 AS received_btc, f.sent_sats / 100000000.0 AS sent_btc,
       f.deposits, f.withdrawals, f.inflow_usd, f.outflow_usd,
       f.inflow_usd - f.outflow_usd AS netflow_usd, f.method_version
FROM analytics.exchange_flows_1h f
JOIN registry.assets a ON a.asset_id = f.asset_id AND a.asset_code = 'BTC';

CREATE VIEW reporting.btc_exchange_reserve_1d AS
SELECT r.bucket_start, r.label_version, r.owner, r.category, r.confidence, r.public_use,
       r.restated, r.reserve_sats / 100000000.0 AS reserve_btc, r.method_version
FROM analytics.exchange_reserve_1d r
JOIN registry.assets a ON a.asset_id = r.asset_id AND a.asset_code = 'BTC';

-- Loaded label versions, newest first by their last bucket and load order.
CREATE VIEW reporting.btc_exchange_label_versions AS
SELECT f.label_version, f.method_version, count(DISTINCT f.owner) AS owners,
       min(f.bucket_start) AS first_bucket, max(f.bucket_start) AS last_bucket,
       max(f.source_file_id) AS load_order
FROM analytics.exchange_flows_1d f
JOIN registry.assets a ON a.asset_id = f.asset_id AND a.asset_code = 'BTC'
GROUP BY 1, 2;

GRANT SELECT ON analytics.exchange_flows_1d, analytics.exchange_flows_1h,
    analytics.exchange_reserve_1d TO node1_processor;
-- The loader runs as role `node1` through the insert-only role (as for the on-chain tables):
-- stored rows can be added, never changed or deleted.
GRANT SELECT, INSERT ON analytics.exchange_flows_1d, analytics.exchange_flows_1h,
    analytics.exchange_reserve_1d TO node1_live_writer;
GRANT SELECT ON reporting.btc_exchange_flows_1d, reporting.btc_exchange_flows_1h,
    reporting.btc_exchange_reserve_1d, reporting.btc_exchange_label_versions
    TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.exchange_flows_1d IS
    'Bitcoin flows of identified owners (exchanges, custodians, large unnamed entities) per UTC '
    'day, method exchange-flows/1 (blockchain/bitcoin/exchange_flows.py). LOWER BOUND: only '
    'identified addresses; restated rows use entities known at the export tip (look-ahead). '
    'public_use = false rows must not leave Node1.';
COMMENT ON TABLE analytics.exchange_flows_1h IS
    'As analytics.exchange_flows_1d, per UTC hour, from 2018-01-01.';
COMMENT ON TABLE analytics.exchange_reserve_1d IS
    'Unspent value on the identified scripts of an owner at the end of each UTC day with '
    'activity, method exchange-flows/1. Lower bound of the analyst''s holdings.';
