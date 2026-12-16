-- Node1 0025: state and classification of the Bitcoin wallet groups.
-- Redesign step R5 (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.6). Additive: three tables and
-- three views; nothing existing is changed. The running exchange-flows/1 does not read them.
-- Source: blockchain/bitcoin/group_state.py, loader scripts/import_group_state.py.
DO $guard$
BEGIN
    IF to_regclass('analytics.btc_wallet_group_entities') IS NULL THEN
        RAISE EXCEPTION 'Migration 0024 (wallet group naming) must be applied first';
    END IF;
END
$guard$;

-- One row per state run that was loaded. A run is a snapshot of every wallet group at one
-- block, computed with the grouping of that block applied to the whole history.
CREATE TABLE analytics.btc_group_state_runs (
    version_at TIMESTAMPTZ PRIMARY KEY,
    content_sha256 TEXT NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    schema_version TEXT NOT NULL CHECK (schema_version <> ''),
    method_version TEXT NOT NULL CHECK (method_version <> ''),
    height INTEGER NOT NULL CHECK (height >= 0),
    tip_time TIMESTAMPTZ NOT NULL,
    naming_version_at TIMESTAMPTZ,          -- the naming run the cohort types come from
    wallet_groups BIGINT NOT NULL CHECK (wallet_groups >= 0),
    groups_with_coins BIGINT NOT NULL CHECK (groups_with_coins >= 0),
    published_groups BIGINT NOT NULL CHECK (published_groups >= 0),
    publish_min_sats BIGINT NOT NULL CHECK (publish_min_sats > 0),
    supply_sats BIGINT NOT NULL CHECK (supply_sats >= 0),
    cost_basis_usd NUMERIC NOT NULL CHECK (cost_basis_usd >= 0),
    unpriced_sats BIGINT NOT NULL CHECK (unpriced_sats >= 0),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every wallet group with at least publish_min_sats, per run. No name is stored here: the
-- entity is joined in the reporting view from the naming layer. cost_basis_usd = value x
-- price of the creating block of the unspent outputs (exact); coins created in a block
-- without a price are in unpriced_sats and add nothing. Stored rows never change.
CREATE TABLE analytics.btc_wallet_group_state (
    version_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_group_state_runs(version_at),
    wallet_group BIGINT NOT NULL CHECK (wallet_group >= 0),
    balance_sats BIGINT NOT NULL CHECK (balance_sats > 0),
    utxos INTEGER NOT NULL CHECK (utxos > 0),
    scripts BIGINT NOT NULL CHECK (scripts > 0),
    first_height INTEGER NOT NULL CHECK (first_height >= 0),
    first_seen_at TIMESTAMPTZ NOT NULL,
    last_in_height INTEGER NOT NULL,
    last_in_at TIMESTAMPTZ NOT NULL,
    last_out_height INTEGER,                -- NULL = never spent
    last_out_at TIMESTAMPTZ,
    cost_basis_usd NUMERIC NOT NULL CHECK (cost_basis_usd >= 0),
    unpriced_sats BIGINT NOT NULL CHECK (unpriced_sats >= 0),
    recv_30d_sats BIGINT NOT NULL CHECK (recv_30d_sats >= 0),
    sent_30d_sats BIGINT NOT NULL CHECK (sent_30d_sats >= 0),
    recv_90d_sats BIGINT NOT NULL CHECK (recv_90d_sats >= 0),
    sent_90d_sats BIGINT NOT NULL CHECK (sent_90d_sats >= 0),
    size_band TEXT NOT NULL CHECK (size_band <> ''),
    activity_band TEXT NOT NULL CHECK (activity_band <> ''),
    reactivated TEXT CHECK (reactivated IN ('1y', '5y')),
    direction_30d TEXT NOT NULL
        CHECK (direction_30d IN ('idle', 'accumulating', 'distributing', 'pass_through')),
    direction_90d TEXT NOT NULL
        CHECK (direction_90d IN ('idle', 'accumulating', 'distributing', 'pass_through')),
    PRIMARY KEY (version_at, wallet_group),
    CHECK ((last_out_height IS NULL) = (last_out_at IS NULL))
);
CREATE INDEX btc_wallet_group_state_balance
    ON analytics.btc_wallet_group_state (version_at, balance_sats DESC);

-- Cohorts over ALL wallet groups that hold coins (also those below the publishing limit):
-- label scope x type x size x activity. type = the cluster of the group's entity in the
-- naming run of the state run, 'mixed', else 'unidentified'.
CREATE TABLE analytics.btc_group_cohorts (
    version_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_group_state_runs(version_at),
    label_scope TEXT NOT NULL CHECK (label_scope IN ('all', 'public')),
    type TEXT NOT NULL CHECK (type <> ''),
    size_band TEXT NOT NULL CHECK (size_band <> ''),
    activity_band TEXT NOT NULL CHECK (activity_band <> ''),
    wallet_groups BIGINT NOT NULL CHECK (wallet_groups > 0),
    balance_sats BIGINT NOT NULL CHECK (balance_sats > 0),
    utxos BIGINT NOT NULL CHECK (utxos > 0),
    cost_basis_usd NUMERIC NOT NULL CHECK (cost_basis_usd >= 0),
    unpriced_sats BIGINT NOT NULL CHECK (unpriced_sats >= 0),
    PRIMARY KEY (version_at, label_scope, type, size_band, activity_band)
);

CREATE VIEW reporting.btc_group_state_runs AS
SELECT version_at, height, tip_time, naming_version_at, wallet_groups, groups_with_coins,
       published_groups, (publish_min_sats / 100000000.0)::numeric(20, 8) AS publish_min_btc,
       (supply_sats / 100000000.0)::numeric(20, 8) AS supply_btc, cost_basis_usd,
       unpriced_sats, method_version, ingested_at
FROM analytics.btc_group_state_runs;

-- The newest run, with the entity as known TODAY (newest naming run): `entity_name` / `type`
-- with every label (internal), `public_entity_name` / `public_type` with public labels only.
CREATE VIEW reporting.btc_wallet_group_state AS
SELECT s.wallet_group, a.entity_name, coalesce(a.cluster, 'unidentified') AS type,
       p.entity_name AS public_entity_name, coalesce(p.cluster, 'unidentified') AS public_type,
       (s.balance_sats / 100000000.0)::numeric(20, 8) AS balance_btc, s.utxos, s.scripts,
       s.first_seen_at, s.last_in_at, s.last_out_at, s.cost_basis_usd,
       CASE WHEN s.unpriced_sats = 0
            THEN (s.cost_basis_usd / (s.balance_sats / 100000000.0))::numeric(20, 2)
       END AS realized_price_usd,
       ((s.recv_30d_sats - s.sent_30d_sats) / 100000000.0)::numeric(20, 8) AS net_30d_btc,
       ((s.recv_90d_sats - s.sent_90d_sats) / 100000000.0)::numeric(20, 8) AS net_90d_btc,
       (s.recv_30d_sats / 100000000.0)::numeric(20, 8) AS recv_30d_btc,
       (s.sent_30d_sats / 100000000.0)::numeric(20, 8) AS sent_30d_btc,
       (s.recv_90d_sats / 100000000.0)::numeric(20, 8) AS recv_90d_btc,
       (s.sent_90d_sats / 100000000.0)::numeric(20, 8) AS sent_90d_btc,
       s.size_band, s.activity_band, s.reactivated, s.direction_30d, s.direction_90d,
       s.first_height, s.last_in_height, s.last_out_height,
       (s.unpriced_sats / 100000000.0)::numeric(20, 8) AS unpriced_btc, s.version_at
FROM analytics.btc_wallet_group_state s
LEFT JOIN reporting.btc_wallet_group_entities a
       ON a.wallet_group = s.wallet_group AND a.label_scope = 'all'
LEFT JOIN reporting.btc_wallet_group_entities p
       ON p.wallet_group = s.wallet_group AND p.label_scope = 'public'
WHERE s.version_at = (SELECT max(version_at) FROM analytics.btc_group_state_runs);

-- The newest run's cohorts; *_order sort the bands from small / recent to large / old.
CREATE VIEW reporting.btc_group_cohorts AS
SELECT c.label_scope, c.type, c.size_band, c.activity_band, c.wallet_groups,
       (c.balance_sats / 100000000.0)::numeric(20, 8) AS balance_btc, c.utxos, c.cost_basis_usd,
       (c.unpriced_sats / 100000000.0)::numeric(20, 8) AS unpriced_btc,
       array_position(ARRAY['lt_0.001', '0.001_0.01', '0.01_0.1', '0.1_1', '1_10', '10_100',
                            '100_1k', '1k_10k', '10k_100k', 'ge_100k'], c.size_band) AS size_order,
       array_position(ARRAY['le_30d', '30d_155d', '155d_1y', '1y_2y', '2y_3y', '3y_5y', '5y_7y',
                            '7y_10y', 'gt_10y', 'never_spent'], c.activity_band)
           AS activity_order,
       c.version_at
FROM analytics.btc_group_cohorts c
WHERE c.version_at = (SELECT max(version_at) FROM analytics.btc_group_state_runs);

GRANT SELECT ON analytics.btc_group_state_runs, analytics.btc_wallet_group_state,
    analytics.btc_group_cohorts TO node1_processor;
-- The loader runs as role `node1` through the insert-only role: rows can be added, never
-- changed or deleted.
GRANT SELECT, INSERT ON analytics.btc_group_state_runs, analytics.btc_wallet_group_state,
    analytics.btc_group_cohorts TO node1_live_writer;
GRANT SELECT ON reporting.btc_group_state_runs, reporting.btc_wallet_group_state,
    reporting.btc_group_cohorts TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.btc_wallet_group_state IS
    'State of every Bitcoin wallet group with at least the publishing limit, per state run '
    '(wallet-group-state/1). Insert-only snapshots; no names.';
COMMENT ON TABLE analytics.btc_group_cohorts IS
    'Wallet groups holding coins by label scope, type, size band and activity band, per '
    'state run. Insert-only.';
