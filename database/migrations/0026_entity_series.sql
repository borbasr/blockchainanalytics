-- Node1 0026: flows and reserves of the named Bitcoin entities in two views and two label
-- scopes (exchange-flows/2). Redesign step R6a (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.7).
-- Additive: four tables and four views; nothing existing is changed. The exchange-flows/1
-- tables (migration 0019) and their follower are not touched and do not read these tables.
-- Source: blockchain/bitcoin/entity_series.py, loader scripts/import_entity_series.py.
DO $guard$
BEGIN
    IF to_regclass('analytics.btc_group_state_runs') IS NULL THEN
        RAISE EXCEPTION 'Migration 0025 (wallet group state) must be applied first';
    END IF;
END
$guard$;

-- One row per series run of which at least one row was stored.
CREATE TABLE analytics.btc_entity_series_runs (
    computed_at TIMESTAMPTZ PRIMARY KEY,
    content_sha256 TEXT NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    schema_version TEXT NOT NULL CHECK (schema_version <> ''),
    method_version TEXT NOT NULL CHECK (method_version <> ''),
    height INTEGER NOT NULL CHECK (height >= 0),        -- the grouping and names of this block
    tip_time TIMESTAMPTZ NOT NULL,
    naming_version_at TIMESTAMPTZ NOT NULL,
    entities INTEGER NOT NULL CHECK (entities >= 0),
    lag_days INTEGER NOT NULL CHECK (lag_days >= 0),
    today_final_before DATE NOT NULL,                   -- buckets before this day are final
    at_time_final_before DATE NOT NULL,
    unspendable_sats BIGINT NOT NULL CHECK (unspendable_sats >= 0),
    -- 'reconstruction': the whole at_time history of this run was stored and is the one in
    -- force; 'append': only the days after the stored ones were added to it
    at_time_mode TEXT NOT NULL CHECK (at_time_mode IN ('reconstruction', 'append')),
    rows_inserted BIGINT NOT NULL CHECK (rows_inserted > 0),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- view = 'today': the grouping and names of the run applied to the whole past. A new run
--   inserts a row only where the values differ from the newest stored version of the bucket;
--   a bucket the entity no longer has gets a row with removed = true. Read the newest
--   computed_at per key (the reporting views do).
-- view = 'at_time': what could be known on the day (finality lag). The first run stores its
--   whole history (a reconstruction); a later run only appends the days after the stored
--   ones, the stored days never change. A reconstruction can be stored again only on the
--   analyst's explicit order; the rows of the older one stay, the views show the newest.
-- label_scope = 'public' holds only entities named by a public_use anchor.
-- Amounts as in analytics.exchange_flows_1d; joined_sats (at_time only) = the balance of the
-- scripts that count for the entity from this day on – not an inflow.
CREATE TABLE analytics.btc_entity_flows_1d (
    method_version TEXT NOT NULL CHECK (method_version <> ''),
    view TEXT NOT NULL CHECK (view IN ('today', 'at_time')),
    label_scope TEXT NOT NULL CHECK (label_scope IN ('all', 'public')),
    entity TEXT NOT NULL CHECK (entity <> ''),
    bucket_start TIMESTAMPTZ NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_entity_series_runs(computed_at),
    removed BOOLEAN NOT NULL DEFAULT false,
    cluster TEXT NOT NULL CHECK (cluster <> ''),
    received_sats BIGINT NOT NULL CHECK (received_sats >= 0),
    sent_sats BIGINT NOT NULL CHECK (sent_sats >= 0),
    inflow_sats BIGINT NOT NULL CHECK (inflow_sats >= 0),
    outflow_sats BIGINT NOT NULL CHECK (outflow_sats >= 0),
    internal_sats BIGINT NOT NULL CHECK (internal_sats >= 0),
    x2x_in_sats BIGINT NOT NULL CHECK (x2x_in_sats >= 0),
    x2x_out_sats BIGINT NOT NULL CHECK (x2x_out_sats >= 0),
    deposits BIGINT NOT NULL CHECK (deposits >= 0),
    withdrawals BIGINT NOT NULL CHECK (withdrawals >= 0),
    prorated BIGINT NOT NULL CHECK (prorated >= 0),
    joined_sats BIGINT NOT NULL,
    inflow_usd NUMERIC,                 -- NULL: a block with a flow has no price
    outflow_usd NUMERIC,
    PRIMARY KEY (method_version, view, label_scope, entity, bucket_start, computed_at),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00')),
    CHECK (view = 'at_time' OR joined_sats = 0),
    CHECK (view = 'today' OR NOT removed)
);
CREATE INDEX btc_entity_flows_1d_time
    ON analytics.btc_entity_flows_1d (view, label_scope, bucket_start);

CREATE TABLE analytics.btc_entity_flows_1h (
    method_version TEXT NOT NULL CHECK (method_version <> ''),
    view TEXT NOT NULL CHECK (view IN ('today', 'at_time')),
    label_scope TEXT NOT NULL CHECK (label_scope IN ('all', 'public')),
    entity TEXT NOT NULL CHECK (entity <> ''),
    bucket_start TIMESTAMPTZ NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_entity_series_runs(computed_at),
    removed BOOLEAN NOT NULL DEFAULT false,
    cluster TEXT NOT NULL CHECK (cluster <> ''),
    received_sats BIGINT NOT NULL CHECK (received_sats >= 0),
    sent_sats BIGINT NOT NULL CHECK (sent_sats >= 0),
    inflow_sats BIGINT NOT NULL CHECK (inflow_sats >= 0),
    outflow_sats BIGINT NOT NULL CHECK (outflow_sats >= 0),
    internal_sats BIGINT NOT NULL CHECK (internal_sats >= 0),
    x2x_in_sats BIGINT NOT NULL CHECK (x2x_in_sats >= 0),
    x2x_out_sats BIGINT NOT NULL CHECK (x2x_out_sats >= 0),
    deposits BIGINT NOT NULL CHECK (deposits >= 0),
    withdrawals BIGINT NOT NULL CHECK (withdrawals >= 0),
    prorated BIGINT NOT NULL CHECK (prorated >= 0),
    inflow_usd NUMERIC,
    outflow_usd NUMERIC,
    PRIMARY KEY (method_version, view, label_scope, entity, bucket_start, computed_at),
    CHECK (bucket_start = date_bin('1 hour', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00')),
    CHECK (bucket_start >= TIMESTAMPTZ '2018-01-01 00:00:00+00'),
    CHECK (view = 'today' OR NOT removed)
);
CREATE INDEX btc_entity_flows_1h_time
    ON analytics.btc_entity_flows_1h (view, label_scope, bucket_start);

-- Reserve at the end of the day = running sum of received - sent (+ joined in at_time).
-- A lower bound: unnamed wallets of an entity are not in it.
CREATE TABLE analytics.btc_entity_reserve_1d (
    method_version TEXT NOT NULL CHECK (method_version <> ''),
    view TEXT NOT NULL CHECK (view IN ('today', 'at_time')),
    label_scope TEXT NOT NULL CHECK (label_scope IN ('all', 'public')),
    entity TEXT NOT NULL CHECK (entity <> ''),
    bucket_start TIMESTAMPTZ NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_entity_series_runs(computed_at),
    removed BOOLEAN NOT NULL DEFAULT false,
    cluster TEXT NOT NULL CHECK (cluster <> ''),
    reserve_sats BIGINT NOT NULL,
    PRIMARY KEY (method_version, view, label_scope, entity, bucket_start, computed_at),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00')),
    CHECK (view = 'at_time' OR reserve_sats >= 0),
    CHECK (view = 'today' OR NOT removed)
);
CREATE INDEX btc_entity_reserve_1d_time
    ON analytics.btc_entity_reserve_1d (view, label_scope, bucket_start);

CREATE VIEW reporting.btc_entity_series_runs AS
SELECT computed_at, method_version, height, tip_time, naming_version_at, entities, lag_days,
       today_final_before, at_time_final_before,
       (unspendable_sats / 100000000.0)::numeric(20, 8) AS unspendable_btc, at_time_mode,
       rows_inserted, ingested_at
FROM analytics.btc_entity_series_runs;

-- The newest version of every bucket (method exchange-flows/2). INTERNAL when label_scope =
-- 'all': it holds names that may not leave Node1.
CREATE VIEW reporting.btc_entity_flows_1d AS
SELECT view, label_scope, entity, cluster, bucket_start,
       (inflow_sats / 100000000.0)::numeric(20, 8) AS inflow_btc,
       (outflow_sats / 100000000.0)::numeric(20, 8) AS outflow_btc,
       ((inflow_sats - outflow_sats) / 100000000.0)::numeric(20, 8) AS netflow_btc,
       (received_sats / 100000000.0)::numeric(20, 8) AS received_btc,
       (sent_sats / 100000000.0)::numeric(20, 8) AS sent_btc,
       (internal_sats / 100000000.0)::numeric(20, 8) AS internal_btc,
       (x2x_in_sats / 100000000.0)::numeric(20, 8) AS x2x_in_btc,
       (x2x_out_sats / 100000000.0)::numeric(20, 8) AS x2x_out_btc,
       (joined_sats / 100000000.0)::numeric(20, 8) AS joined_btc,
       deposits, withdrawals, inflow_usd, outflow_usd, computed_at
FROM (SELECT DISTINCT ON (view, label_scope, entity, bucket_start) *
      FROM analytics.btc_entity_flows_1d WHERE method_version = 'exchange-flows/2'
        AND (view = 'today' OR computed_at >= (
            SELECT max(computed_at) FROM analytics.btc_entity_series_runs
            WHERE at_time_mode = 'reconstruction'))
      ORDER BY view, label_scope, entity, bucket_start, computed_at DESC) f
WHERE NOT removed;

CREATE VIEW reporting.btc_entity_flows_1h AS
SELECT view, label_scope, entity, cluster, bucket_start,
       (inflow_sats / 100000000.0)::numeric(20, 8) AS inflow_btc,
       (outflow_sats / 100000000.0)::numeric(20, 8) AS outflow_btc,
       ((inflow_sats - outflow_sats) / 100000000.0)::numeric(20, 8) AS netflow_btc,
       (received_sats / 100000000.0)::numeric(20, 8) AS received_btc,
       (sent_sats / 100000000.0)::numeric(20, 8) AS sent_btc,
       deposits, withdrawals, inflow_usd, outflow_usd, computed_at
FROM (SELECT DISTINCT ON (view, label_scope, entity, bucket_start) *
      FROM analytics.btc_entity_flows_1h WHERE method_version = 'exchange-flows/2'
        AND (view = 'today' OR computed_at >= (
            SELECT max(computed_at) FROM analytics.btc_entity_series_runs
            WHERE at_time_mode = 'reconstruction'))
      ORDER BY view, label_scope, entity, bucket_start, computed_at DESC) f
WHERE NOT removed;

CREATE VIEW reporting.btc_entity_reserve_1d AS
SELECT view, label_scope, entity, cluster, bucket_start,
       (reserve_sats / 100000000.0)::numeric(20, 8) AS reserve_btc, computed_at
FROM (SELECT DISTINCT ON (view, label_scope, entity, bucket_start) *
      FROM analytics.btc_entity_reserve_1d WHERE method_version = 'exchange-flows/2'
        AND (view = 'today' OR computed_at >= (
            SELECT max(computed_at) FROM analytics.btc_entity_series_runs
            WHERE at_time_mode = 'reconstruction'))
      ORDER BY view, label_scope, entity, bucket_start, computed_at DESC) r
WHERE NOT removed;

COMMENT ON TABLE analytics.btc_entity_flows_1d IS
    'exchange-flows/2: daily flows per named entity, view (today / at_time) and label scope. Insert-only row versions; lower bounds.';
COMMENT ON TABLE analytics.btc_entity_reserve_1d IS
    'exchange-flows/2: reserve per named entity at the end of the UTC day. Insert-only row versions; a lower bound.';

GRANT SELECT ON analytics.btc_entity_series_runs, analytics.btc_entity_flows_1d,
    analytics.btc_entity_flows_1h, analytics.btc_entity_reserve_1d TO node1_processor;
-- The loader runs as role `node1` through the insert-only role: rows can be added, never
-- changed or deleted.
GRANT SELECT, INSERT ON analytics.btc_entity_series_runs, analytics.btc_entity_flows_1d,
    analytics.btc_entity_flows_1h, analytics.btc_entity_reserve_1d TO node1_live_writer;
GRANT SELECT ON reporting.btc_entity_series_runs, reporting.btc_entity_flows_1d,
    reporting.btc_entity_flows_1h, reporting.btc_entity_reserve_1d
    TO node1_reporter, node1_processor;
