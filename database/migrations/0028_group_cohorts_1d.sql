-- Node1 0028: the daily history of the Bitcoin wallet group cohorts (group-cohorts-1d/1).
-- Redesign step R6b-3 (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.7b).
-- Additive: two tables and two views; nothing existing is changed.
-- Source: blockchain/bitcoin/cohort_history.py, loader scripts/import_group_cohorts.py.
DO $guard$
BEGIN
    IF to_regclass('analytics.btc_tracked_group_runs') IS NULL THEN
        RAISE EXCEPTION 'Migration 0027 (tracked groups) must be applied first';
    END IF;
END
$guard$;

-- One row per stored run. A run is one complete history.
CREATE TABLE analytics.btc_group_cohort_runs (
    computed_at TIMESTAMPTZ PRIMARY KEY,
    content_sha256 TEXT NOT NULL UNIQUE CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    schema_version TEXT NOT NULL CHECK (schema_version <> ''),
    method_version TEXT NOT NULL CHECK (method_version <> ''),
    height INTEGER NOT NULL CHECK (height >= 0),        -- the grouping of this block
    tip_time TIMESTAMPTZ NOT NULL,
    naming_version_at TIMESTAMPTZ NOT NULL,             -- the types are those of this naming run
    state_version_at TIMESTAMPTZ NOT NULL,              -- the state run the tip was checked with
    days INTEGER NOT NULL CHECK (days >= 0),
    first_day DATE,
    final_before DATE NOT NULL,                         -- days before this one are in the run
    supply_sats BIGINT NOT NULL CHECK (supply_sats >= 0),           -- at the tip
    cost_basis_usd NUMERIC NOT NULL CHECK (cost_basis_usd >= 0),    -- at the tip
    groups_with_coins BIGINT NOT NULL CHECK (groups_with_coins >= 0),
    ever_min_sats BIGINT NOT NULL CHECK (ever_min_sats > 0),
    groups_ever_at_or_above BIGINT NOT NULL CHECK (groups_ever_at_or_above >= 0),
    groups_now_at_or_above BIGINT NOT NULL CHECK (groups_now_at_or_above >= 0),
    rows_inserted BIGINT NOT NULL CHECK (rows_inserted >= 0),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The wallet groups that hold coins at the end of a UTC day, by label scope, type, size band
-- and activity band. HINDSIGHT: the grouping and the type are those known at the run's
-- height, applied to the whole past. A new run is a new complete history (computed_at);
-- stored rows never change. Read the newest computed_at (the reporting view does).
-- Day end: the state after the last block up to which no later day had been seen (block
-- times may step back). Activity: whole days since the group's last spend.
CREATE TABLE analytics.btc_group_cohorts_1d (
    computed_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_group_cohort_runs(computed_at),
    label_scope TEXT NOT NULL CHECK (label_scope IN ('all', 'public')),
    bucket_start TIMESTAMPTZ NOT NULL,
    type TEXT NOT NULL CHECK (type <> ''),
    size_band TEXT NOT NULL CHECK (size_band <> ''),
    activity_band TEXT NOT NULL CHECK (activity_band <> ''),
    wallet_groups BIGINT NOT NULL CHECK (wallet_groups > 0),
    balance_sats BIGINT NOT NULL CHECK (balance_sats > 0),
    cost_basis_usd NUMERIC NOT NULL CHECK (cost_basis_usd >= 0),
    PRIMARY KEY (computed_at, label_scope, bucket_start, type, size_band, activity_band),
    CHECK (bucket_start = date_bin('1 day', bucket_start, TIMESTAMPTZ '1970-01-01 00:00:00+00'))
);

CREATE VIEW reporting.btc_group_cohort_runs AS
SELECT computed_at, method_version, height, tip_time, naming_version_at, state_version_at,
       days, first_day, final_before,
       (supply_sats / 100000000.0)::numeric(20, 8) AS supply_btc, cost_basis_usd,
       groups_with_coins, (ever_min_sats / 100000000.0)::numeric(20, 8) AS ever_min_btc,
       groups_ever_at_or_above, groups_now_at_or_above, rows_inserted, ingested_at
FROM analytics.btc_group_cohort_runs;

-- The newest run; *_order sort the bands from small / recent to large / old.
CREATE VIEW reporting.btc_group_cohorts_1d AS
SELECT c.bucket_start, c.label_scope, c.type, c.size_band, c.activity_band, c.wallet_groups,
       (c.balance_sats / 100000000.0)::numeric(20, 8) AS balance_btc, c.cost_basis_usd,
       array_position(ARRAY['lt_0.001', '0.001_0.01', '0.01_0.1', '0.1_1', '1_10', '10_100',
                            '100_1k', '1k_10k', '10k_100k', 'ge_100k'], c.size_band) AS size_order,
       array_position(ARRAY['le_30d', '30d_155d', '155d_1y', '1y_2y', '2y_3y', '3y_5y', '5y_7y',
                            '7y_10y', 'gt_10y', 'never_spent'], c.activity_band)
           AS activity_order,
       c.computed_at
FROM analytics.btc_group_cohorts_1d c
WHERE c.computed_at = (SELECT max(computed_at) FROM analytics.btc_group_cohort_runs);

COMMENT ON TABLE analytics.btc_group_cohorts_1d IS
    'group-cohorts-1d/1: wallet groups holding coins per day by label scope, type, size band and activity band; today''s grouping and types for the whole past. Insert-only; one run is one complete history.';

GRANT SELECT ON analytics.btc_group_cohort_runs, analytics.btc_group_cohorts_1d
    TO node1_processor;
-- The loader runs as role `node1` through the insert-only role: rows can be added, never
-- changed or deleted.
GRANT SELECT, INSERT ON analytics.btc_group_cohort_runs, analytics.btc_group_cohorts_1d
    TO node1_live_writer;
GRANT SELECT ON reporting.btc_group_cohort_runs, reporting.btc_group_cohorts_1d
    TO node1_reporter, node1_processor;
