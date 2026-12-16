-- Node1 0027: the daily series of the tracked Bitcoin wallet groups (tracked-group-series/1).
-- Redesign step R6b-2 (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.7b).
-- Additive: two tables and three views; nothing existing is changed.
-- Source: blockchain/bitcoin/tracked_groups.py, loader scripts/import_tracked_groups.py.
DO $guard$
BEGIN
    IF to_regclass('analytics.btc_entity_series_runs') IS NULL THEN
        RAISE EXCEPTION 'Migration 0026 (entity series) must be applied first';
    END IF;
END
$guard$;

-- One row per run of which at least one row was stored.
CREATE TABLE analytics.btc_tracked_group_runs (
    computed_at TIMESTAMPTZ PRIMARY KEY,
    content_sha256 TEXT NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    schema_version TEXT NOT NULL CHECK (schema_version <> ''),
    method_version TEXT NOT NULL CHECK (method_version <> ''),
    height INTEGER NOT NULL CHECK (height >= 0),        -- the grouping of this block
    tip_time TIMESTAMPTZ NOT NULL,
    naming_version_at TIMESTAMPTZ NOT NULL,
    state_version_at TIMESTAMPTZ NOT NULL,              -- the wallet group state run used
    track_min_sats BIGINT NOT NULL CHECK (track_min_sats > 0),
    tracked_groups INTEGER NOT NULL CHECK (tracked_groups >= 0),
    named_groups INTEGER NOT NULL CHECK (named_groups >= 0),
    big_groups INTEGER NOT NULL CHECK (big_groups >= 0),
    final_before DATE NOT NULL,                         -- days before this one are final
    negative_balance_rows BIGINT NOT NULL CHECK (negative_balance_rows >= 0),
    rows_inserted BIGINT NOT NULL CHECK (rows_inserted > 0),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per wallet group and UTC day on which its balance moved, with TODAY's grouping for
-- the whole past. Row versions: a run inserts a row only where the values differ from the
-- newest stored version of the (group, day); a (group, day) the run no longer has (the group
-- merged into another one, or is no longer tracked) gets a row with removed = true. Read the
-- newest computed_at per key (the reporting views do). No name is stored here.
-- balance_sats: at the end of the day; a day without a row keeps the balance before it. It
-- can be below zero on rare days because the day is that of the block's own time, which may
-- step back (a spend booked a day before its receipt).
CREATE TABLE analytics.btc_tracked_group_1d (
    method_version TEXT NOT NULL CHECK (method_version <> ''),
    wallet_group BIGINT NOT NULL CHECK (wallet_group >= 0),
    bucket_start TIMESTAMPTZ NOT NULL,
    computed_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_tracked_group_runs(computed_at),
    removed BOOLEAN NOT NULL DEFAULT false,
    balance_sats BIGINT NOT NULL,
    received_sats BIGINT NOT NULL CHECK (received_sats >= 0),
    sent_sats BIGINT NOT NULL CHECK (sent_sats >= 0),
    txs BIGINT NOT NULL CHECK (txs >= 0),
    PRIMARY KEY (method_version, wallet_group, bucket_start, computed_at),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);
CREATE INDEX btc_tracked_group_1d_time ON analytics.btc_tracked_group_1d (bucket_start);

CREATE VIEW reporting.btc_tracked_group_runs AS
SELECT computed_at, method_version, height, tip_time, naming_version_at, state_version_at,
       (track_min_sats / 100000000.0)::numeric(20, 8) AS track_min_btc, tracked_groups,
       named_groups, big_groups, final_before, negative_balance_rows, rows_inserted, ingested_at
FROM analytics.btc_tracked_group_runs;

-- The newest version of every (group, day), with the entity as known TODAY (newest naming
-- run), every label. INTERNAL: it holds names that may not leave Node1.
CREATE VIEW reporting.btc_tracked_group_1d AS
SELECT t.wallet_group, a.entity_name, coalesce(a.cluster, 'unidentified') AS type,
       t.bucket_start, (t.balance_sats / 100000000.0)::numeric(20, 8) AS balance_btc,
       (t.received_sats / 100000000.0)::numeric(20, 8) AS received_btc,
       (t.sent_sats / 100000000.0)::numeric(20, 8) AS sent_btc,
       ((t.received_sats - t.sent_sats) / 100000000.0)::numeric(20, 8) AS net_btc,
       t.txs, t.computed_at
FROM (SELECT DISTINCT ON (wallet_group, bucket_start) *
      FROM analytics.btc_tracked_group_1d WHERE method_version = 'tracked-group-series/1'
      ORDER BY wallet_group, bucket_start, computed_at DESC) t
LEFT JOIN reporting.btc_wallet_group_entities a
       ON a.wallet_group = t.wallet_group AND a.label_scope = 'all'
WHERE NOT t.removed;

-- The same rows with the public labels only.
CREATE VIEW reporting.btc_tracked_group_1d_public AS
SELECT t.wallet_group, p.entity_name, coalesce(p.cluster, 'unidentified') AS type,
       t.bucket_start, (t.balance_sats / 100000000.0)::numeric(20, 8) AS balance_btc,
       (t.received_sats / 100000000.0)::numeric(20, 8) AS received_btc,
       (t.sent_sats / 100000000.0)::numeric(20, 8) AS sent_btc,
       ((t.received_sats - t.sent_sats) / 100000000.0)::numeric(20, 8) AS net_btc,
       t.txs, t.computed_at
FROM (SELECT DISTINCT ON (wallet_group, bucket_start) *
      FROM analytics.btc_tracked_group_1d WHERE method_version = 'tracked-group-series/1'
      ORDER BY wallet_group, bucket_start, computed_at DESC) t
LEFT JOIN reporting.btc_wallet_group_entities p
       ON p.wallet_group = t.wallet_group AND p.label_scope = 'public'
WHERE NOT t.removed;

COMMENT ON TABLE analytics.btc_tracked_group_1d IS
    'tracked-group-series/1: daily balance, received and sent of the tracked wallet groups (named, or >= 100 BTC at the tip), today''s grouping. Insert-only row versions.';

GRANT SELECT ON analytics.btc_tracked_group_runs, analytics.btc_tracked_group_1d
    TO node1_processor;
-- The loader runs as role `node1` through the insert-only role: rows can be added, never
-- changed or deleted.
GRANT SELECT, INSERT ON analytics.btc_tracked_group_runs, analytics.btc_tracked_group_1d
    TO node1_live_writer;
GRANT SELECT ON reporting.btc_tracked_group_runs, reporting.btc_tracked_group_1d,
    reporting.btc_tracked_group_1d_public TO node1_reporter, node1_processor;
