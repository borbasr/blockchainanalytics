-- Node1 0022: daily net flows of the spot Bitcoin ETFs from the a curated Google Sheet (USD).
-- Design decision 2026-12-02. Additive: one table and three views. (An earlier 0022 of the
-- withdrawn issuer-based collection was never applied to any database and was deleted.)
-- Source: collectors/etf_flows_sheet.py. Own data, freely usable.
DO $guard$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_live_writer') THEN
        RAISE EXCEPTION 'Migration 0016 (live writer) must be applied first';
    END IF;
END
$guard$;

-- One row per fund, trading day and VERSION of the value. The loader inserts a row only when
-- the sheet's value for (fund, day) differs from the newest stored one; flow_usd NULL = the
-- value was removed from the sheet. Stored rows never change. A day or fund without a value
-- in the sheet has no row – never 0.
CREATE TABLE analytics.etf_flows_reported_1d (
    asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    ticker TEXT NOT NULL CHECK (ticker ~ '^[A-Z]{2,6}$'),
    day DATE NOT NULL CHECK (day >= DATE '2024-01-11'),
    fetched_at TIMESTAMPTZ NOT NULL,
    flow_usd NUMERIC CHECK (abs(flow_usd) < 1000000000000),
    source TEXT NOT NULL CHECK (source <> ''),
    source_sha256 TEXT NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    public_use BOOLEAN NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, ticker, day, fetched_at)
);

-- The value in force per fund and day: the newest version, unless it was removed.
CREATE VIEW reporting.btc_etf_flows_1d AS
SELECT ticker, day, flow_usd, fetched_at, versions, public_use
FROM (
    SELECT DISTINCT ON (f.ticker, f.day)
           f.ticker, f.day, f.flow_usd, f.fetched_at, f.public_use,
           count(*) OVER (PARTITION BY f.ticker, f.day) AS versions
    FROM analytics.etf_flows_reported_1d f
    JOIN registry.assets a ON a.asset_id = f.asset_id AND a.asset_code = 'BTC'
    ORDER BY f.ticker, f.day, f.fetched_at DESC
) newest
WHERE flow_usd IS NOT NULL;

-- All funds together per trading day; funds = how many funds the sum contains.
CREATE VIEW reporting.btc_etf_flows_total_1d AS
SELECT day, sum(flow_usd) AS flow_usd, count(*) AS funds
FROM reporting.btc_etf_flows_1d
GROUP BY day;

-- Rolling sums over the last 3 / 7 / 15 TRADING days (= days with a value) per fund and for
-- all funds (scope 'ALL'). days_3 / days_7 / days_15 = how many days the window really holds.
CREATE VIEW reporting.btc_etf_flows_rolling AS
WITH f AS (
    SELECT ticker AS scope, day, flow_usd, 1::bigint AS funds FROM reporting.btc_etf_flows_1d
    UNION ALL
    SELECT 'ALL', day, flow_usd, funds FROM reporting.btc_etf_flows_total_1d
)
SELECT scope, day, flow_usd, funds,
       sum(flow_usd) OVER w3 AS flow_usd_3d, count(*) OVER w3 AS days_3,
       sum(flow_usd) OVER w7 AS flow_usd_7d, count(*) OVER w7 AS days_7,
       sum(flow_usd) OVER w15 AS flow_usd_15d, count(*) OVER w15 AS days_15
FROM f
WINDOW w3 AS (PARTITION BY scope ORDER BY day ROWS BETWEEN 2 PRECEDING AND CURRENT ROW),
       w7 AS (PARTITION BY scope ORDER BY day ROWS BETWEEN 6 PRECEDING AND CURRENT ROW),
       w15 AS (PARTITION BY scope ORDER BY day ROWS BETWEEN 14 PRECEDING AND CURRENT ROW);

GRANT SELECT ON analytics.etf_flows_reported_1d TO node1_processor;
-- The loader runs as role `node1` through the insert-only role: rows can be added, never
-- changed or deleted.
GRANT SELECT, INSERT ON analytics.etf_flows_reported_1d TO node1_live_writer;
GRANT SELECT ON reporting.btc_etf_flows_1d, reporting.btc_etf_flows_total_1d,
    reporting.btc_etf_flows_rolling TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.etf_flows_reported_1d IS
    'Daily net flow (USD) of the US spot Bitcoin ETFs as kept in the a curated Google Sheet '
    '(collectors/etf_flows_sheet.py). Versions of a value are separate rows; NULL = removed.';
