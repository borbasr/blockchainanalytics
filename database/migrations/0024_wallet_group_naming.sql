-- Node1 0024: naming layer of the Bitcoin wallet groups and the candidates rules propose.
-- Redesign step R4 (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.4, §2.5). Additive: five tables
-- and six views; nothing existing is changed. Nothing computes a series from these tables yet
-- (that is step R6); the running exchange-flows/1 does not read them.
-- Source: blockchain/bitcoin/naming.py, loader scripts/import_naming.py.
DO $guard$
BEGIN
    IF to_regclass('analytics.btc_address_registry') IS NULL THEN
        RAISE EXCEPTION 'Migration 0023 (address registry) must be applied first';
    END IF;
END
$guard$;

-- One row per naming run that was loaded (a run with the content of the newest stored one is
-- not loaded again).
CREATE TABLE analytics.btc_naming_runs (
    version_at TIMESTAMPTZ PRIMARY KEY,
    content_sha256 TEXT NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    schema_version TEXT NOT NULL CHECK (schema_version <> ''),
    height INTEGER NOT NULL CHECK (height >= 0),
    scripts BIGINT NOT NULL CHECK (scripts >= 0),
    sheet_sha256 TEXT,
    labels_sha256 TEXT,
    named_groups INTEGER NOT NULL CHECK (named_groups >= 0),
    public_named_groups INTEGER NOT NULL CHECK (public_named_groups >= 0),
    mixed_groups INTEGER NOT NULL CHECK (mixed_groups >= 0),
    conflicts INTEGER NOT NULL CHECK (conflicts >= 0),
    candidates INTEGER NOT NULL CHECK (candidates >= 0),
    refused_merges INTEGER NOT NULL CHECK (refused_merges >= 0),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Wallet group -> entity, the whole list per run and label scope ('all' = every anchor,
-- 'public' = shown only where a public_use anchor of the entity lies in the group).
-- wallet_group = the durable id of the group's oldest script. entity_name NULL = the analyst
-- marked the group `mixed` (it has no entity). Stored rows never change.
CREATE TABLE analytics.btc_wallet_group_entities (
    version_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_naming_runs(version_at),
    label_scope TEXT NOT NULL CHECK (label_scope IN ('all', 'public')),
    wallet_group BIGINT NOT NULL CHECK (wallet_group >= 0),
    entity_name TEXT CHECK (entity_name <> ''),
    cluster TEXT NOT NULL CHECK (cluster <> ''),
    anchors INTEGER NOT NULL CHECK (anchors >= 0),
    scripts BIGINT NOT NULL CHECK (scripts > 0),
    balance_sats BIGINT NOT NULL CHECK (balance_sats >= 0),
    other_names INTEGER NOT NULL CHECK (other_names >= 0),
    other_names_top JSONB NOT NULL,
    PRIMARY KEY (version_at, label_scope, wallet_group),
    CHECK (entity_name IS NOT NULL OR cluster = 'mixed')
);
CREATE INDEX btc_wallet_group_entities_entity
    ON analytics.btc_wallet_group_entities (entity_name, version_at);

-- Anchors that were not applied because their wallet group holds anchors of several entities.
CREATE TABLE analytics.btc_wallet_group_conflicts (
    version_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_naming_runs(version_at),
    label_scope TEXT NOT NULL CHECK (label_scope IN ('all', 'public')),
    wallet_group BIGINT NOT NULL CHECK (wallet_group >= 0),
    reason TEXT NOT NULL CHECK (reason IN ('several_entities', 'anchor_in_other_entity')),
    kept_entity TEXT,
    refused_entity TEXT NOT NULL CHECK (refused_entity <> ''),
    refused_anchors INTEGER NOT NULL CHECK (refused_anchors > 0),
    scripts BIGINT NOT NULL CHECK (scripts > 0),
    PRIMARY KEY (version_at, label_scope, wallet_group, refused_entity)
);

-- What a rule PROPOSES – never a name. One row per rule version, address and proposed entity,
-- stored when it is first proposed (the figures in `evidence` are those of that run).
-- The analyst copies accepted candidates into the curated sheet; only that makes a name.
CREATE TABLE analytics.btc_address_candidates (
    network TEXT NOT NULL CHECK (network = 'bitcoin'),
    rule TEXT NOT NULL CHECK (rule IN ('cold_wallet', 'label_hint', 'mixed_names')),
    rule_version TEXT NOT NULL CHECK (rule_version <> ''),
    script_sha256 BYTEA NOT NULL CHECK (octet_length(script_sha256) = 32),
    proposed_entity TEXT NOT NULL CHECK (proposed_entity <> ''),
    proposed_cluster TEXT NOT NULL CHECK (proposed_cluster <> ''),
    address TEXT,
    wallet_group BIGINT CHECK (wallet_group >= 0),
    public_use BOOLEAN NOT NULL,
    evidence JSONB NOT NULL,
    first_version_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_naming_runs(version_at),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (network, rule, rule_version, script_sha256, proposed_entity)
);

-- Transactions the entity guard did not merge: their inputs lie in wallet groups of two
-- different entities.
CREATE TABLE analytics.btc_refused_merges (
    height INTEGER NOT NULL CHECK (height >= 0),
    tx_index INTEGER NOT NULL CHECK (tx_index >= 0),
    wallet_group_a BIGINT NOT NULL CHECK (wallet_group_a >= 0),
    entity_a TEXT NOT NULL CHECK (entity_a <> ''),
    wallet_group_b BIGINT NOT NULL CHECK (wallet_group_b >= 0),
    entity_b TEXT NOT NULL CHECK (entity_b <> ''),
    first_version_at TIMESTAMPTZ NOT NULL REFERENCES analytics.btc_naming_runs(version_at),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (height, tx_index)
);

CREATE VIEW reporting.btc_naming_runs AS
SELECT version_at, height, scripts, named_groups, public_named_groups, mixed_groups, conflicts,
       candidates, refused_merges, ingested_at
FROM analytics.btc_naming_runs;

-- The newest run: wallet group -> entity.
CREATE VIEW reporting.btc_wallet_group_entities AS
SELECT g.label_scope, g.wallet_group, g.entity_name, g.cluster, g.anchors, g.scripts,
       (g.balance_sats / 100000000.0)::numeric(20, 8) AS balance_btc, g.other_names, g.other_names_top,
       g.version_at, r.height
FROM analytics.btc_wallet_group_entities g
JOIN analytics.btc_naming_runs r USING (version_at)
WHERE g.version_at = (SELECT max(version_at) FROM analytics.btc_naming_runs);

CREATE VIEW reporting.btc_entity_wallet_groups AS
SELECT label_scope, entity_name, cluster, count(*) AS wallet_groups, sum(scripts) AS scripts,
       sum(anchors) AS anchors, sum(balance_btc) AS balance_btc, max(height) AS height,
       max(version_at) AS version_at
FROM reporting.btc_wallet_group_entities
WHERE entity_name IS NOT NULL
GROUP BY label_scope, entity_name, cluster;

CREATE VIEW reporting.btc_wallet_group_conflicts AS
SELECT c.label_scope, c.wallet_group, c.reason, c.kept_entity, c.refused_entity,
       c.refused_anchors, c.scripts, c.version_at
FROM analytics.btc_wallet_group_conflicts c
WHERE c.version_at = (SELECT max(version_at) FROM analytics.btc_naming_runs);

-- Open candidates: proposed and not (yet) a name in the registry.
CREATE VIEW reporting.btc_address_candidates AS
SELECT c.rule, c.rule_version, c.proposed_entity, c.proposed_cluster, c.address,
       encode(c.script_sha256, 'hex') AS script_sha256, c.wallet_group, c.public_use,
       ((c.evidence ->> 'group_balance_sats')::numeric / 100000000)::numeric(20, 8) AS group_balance_btc,
       ((c.evidence ->> 'script_balance_sats')::numeric / 100000000)::numeric(20, 8) AS address_balance_btc,
       ((c.evidence ->> 'sats_from_entity')::numeric / 100000000)::numeric(20, 8) AS btc_from_entity,
       (c.evidence ->> 'share')::numeric AS share_of_receipts,
       (c.evidence ->> 'group_scripts')::bigint AS group_scripts,
       c.evidence, c.first_version_at
FROM analytics.btc_address_candidates c
WHERE NOT EXISTS (SELECT 1 FROM reporting.btc_address_registry r
                  WHERE r.network = c.network AND r.script_sha256 = c.script_sha256);

CREATE VIEW reporting.btc_refused_merges AS
SELECT height, tx_index, wallet_group_a, entity_a, wallet_group_b, entity_b, first_version_at
FROM analytics.btc_refused_merges;

GRANT SELECT ON analytics.btc_naming_runs, analytics.btc_wallet_group_entities,
    analytics.btc_wallet_group_conflicts, analytics.btc_address_candidates,
    analytics.btc_refused_merges TO node1_processor;
-- The loader runs as role `node1` through the insert-only role: rows can be added, never
-- changed or deleted.
GRANT SELECT, INSERT ON analytics.btc_naming_runs, analytics.btc_wallet_group_entities,
    analytics.btc_wallet_group_conflicts, analytics.btc_address_candidates,
    analytics.btc_refused_merges TO node1_live_writer;
GRANT SELECT ON reporting.btc_naming_runs, reporting.btc_wallet_group_entities,
    reporting.btc_entity_wallet_groups,
    reporting.btc_wallet_group_conflicts, reporting.btc_address_candidates,
    reporting.btc_refused_merges TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.btc_wallet_group_entities IS
    'Which wallet group belongs to which entity, per naming run and label scope '
    '(blockchain/bitcoin/naming.py). Names come only from the address registry.';
COMMENT ON TABLE analytics.btc_address_candidates IS
    'Proposals of the rules (cold wallet, label hint, mixed names). Never names: the analyst '
    'decides in his sheet. Rows with public_use = false never leave Node1.';
