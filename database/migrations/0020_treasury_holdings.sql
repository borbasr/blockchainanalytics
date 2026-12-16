-- Node1 0020: reported bitcoin holdings of companies (off-chain statements).
-- Requires 0019. Additive: one new table and one view; nothing existing is changed.
-- Source: config/treasuries/reported_holdings.csv (blockchain/bitcoin/treasuries.py).
-- These are REPORTED amounts, not on-chain measurements; wallets matched to a company are a
-- separate, later step (label registry), never stored here.
DO $guard$
BEGIN
    IF to_regclass('analytics.exchange_flows_1d') IS NULL THEN
        RAISE EXCEPTION 'Migration 0019 (exchange flows) must be applied first';
    END IF;
END
$guard$;

-- One row per company and statement date. A later statement is a new row; a stored row is
-- never changed (the loader only inserts and refuses a different value for a stored key).
CREATE TABLE analytics.treasury_reported_holdings (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    company TEXT NOT NULL CHECK (company <> '' AND company = btrim(company)),
    as_of DATE NOT NULL,
    reported_sats BIGINT NOT NULL CHECK (reported_sats BETWEEN 0 AND 2100000000000000),
    source TEXT NOT NULL CHECK (source <> ''),
    public_use BOOLEAN NOT NULL,        -- false: the statement may not be published
    file_sha256 TEXT NOT NULL CHECK (file_sha256 ~ '^[0-9a-f]{64}$'),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, company, as_of)
);

CREATE VIEW reporting.btc_treasury_reported AS
SELECT h.company, h.as_of, h.reported_sats / 100000000.0 AS reported_btc, h.source,
       h.public_use, h.ingested_at,
       h.as_of = max(h.as_of) OVER (PARTITION BY h.company) AS is_latest
FROM analytics.treasury_reported_holdings h
JOIN registry.assets a ON a.asset_id = h.asset_id AND a.asset_code = 'BTC';

GRANT SELECT ON analytics.treasury_reported_holdings TO node1_processor;
-- The loader runs as role `node1` through the insert-only role: rows can be added, never
-- changed or deleted.
GRANT SELECT, INSERT ON analytics.treasury_reported_holdings TO node1_live_writer;
GRANT SELECT ON reporting.btc_treasury_reported TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.treasury_reported_holdings IS
    'Bitcoin holdings as REPORTED by / for companies on a date (off-chain statements collected '
    'by the analyst, config/treasuries/reported_holdings.csv). Not an on-chain measurement.';
