-- Node1 0023: registry of named Bitcoin addresses (curated address sheet + trusted lists).
-- design decisions 2026-12-04 (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.3). Additive: three
-- tables and three views; nothing existing is changed. Nothing reads these tables until the
-- naming layer (plan step R4) is approved.
-- Source: collectors/address_registry_sheet.py, loader scripts/import_address_registry.py.
DO $guard$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_live_writer') THEN
        RAISE EXCEPTION 'Migration 0016 (live writer) must be applied first';
    END IF;
END
$guard$;

-- One row per import that stored anything (a run that finds no difference stores nothing).
CREATE TABLE analytics.btc_address_registry_imports (
    version_at TIMESTAMPTZ PRIMARY KEY,
    sheet_sha256 TEXT NOT NULL CHECK (sheet_sha256 ~ '^[0-9a-f]{64}$'),
    sheet_fetched_at TIMESTAMPTZ NOT NULL,
    labels_sha256 TEXT NOT NULL CHECK (labels_sha256 ~ '^[0-9a-f]{64}$'),
    names INTEGER NOT NULL CHECK (names >= 0),
    inserted_new INTEGER NOT NULL CHECK (inserted_new >= 0),
    inserted_changed INTEGER NOT NULL CHECK (inserted_changed >= 0),
    inserted_withdrawn INTEGER NOT NULL CHECK (inserted_withdrawn >= 0),
    conflicts INTEGER NOT NULL CHECK (conflicts >= 0),
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per address (script) and VERSION. The loader inserts a row only when the name or
-- its attributes differ from the newest stored version; withdrawn = the name is no longer in
-- the sheet or the lists (the row repeats the last content). Stored rows never change.
-- entity_name NULL only for a `mixed` mark. origin: 'sheet' or 'labels:<source>'.
CREATE TABLE analytics.btc_address_registry (
    network TEXT NOT NULL CHECK (network = 'bitcoin'),
    script_sha256 BYTEA NOT NULL CHECK (octet_length(script_sha256) = 32),
    version_at TIMESTAMPTZ NOT NULL
        REFERENCES analytics.btc_address_registry_imports(version_at),
    withdrawn BOOLEAN NOT NULL,
    source_sha256 TEXT NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    address TEXT,
    entity_name TEXT CHECK (entity_name <> ''),
    cluster TEXT NOT NULL CHECK (cluster <> ''),
    wallet_role TEXT NOT NULL,
    custodian TEXT NOT NULL,
    evidence TEXT NOT NULL CHECK (evidence <> ''),
    licence_class TEXT NOT NULL CHECK (licence_class IN ('own', 'public_free', 'not_public_use')),
    status TEXT NOT NULL,
    source_id TEXT NOT NULL CHECK (source_id <> ''),
    source_first_seen DATE,
    added_on DATE,
    balance_btc_at_source NUMERIC CHECK (balance_btc_at_source >= 0),
    source_block_height INTEGER CHECK (source_block_height >= 0),
    note TEXT NOT NULL,
    origin TEXT NOT NULL CHECK (origin = 'sheet' OR origin LIKE 'labels:_%'),
    public_use BOOLEAN NOT NULL,
    effective_from DATE NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (network, script_sha256, version_at),
    CHECK (entity_name IS NOT NULL OR cluster = 'mixed'),
    CHECK (public_use = (licence_class IN ('own', 'public_free')))
);

-- Rows kept out because the address is already known under another name; the whole list is
-- stored again with every import that stores anything.
CREATE TABLE analytics.btc_address_registry_conflicts (
    version_at TIMESTAMPTZ NOT NULL
        REFERENCES analytics.btc_address_registry_imports(version_at),
    network TEXT NOT NULL CHECK (network = 'bitcoin'),
    script_sha256 BYTEA NOT NULL CHECK (octet_length(script_sha256) = 32),
    address TEXT,
    reason TEXT NOT NULL CHECK (reason <> ''),
    kept_name TEXT,
    kept_origin TEXT,
    refused_name TEXT NOT NULL,
    refused_origin TEXT NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (version_at, script_sha256, reason, refused_origin, refused_name)
);

-- The name in force per address: the newest version, unless it was withdrawn.
CREATE VIEW reporting.btc_address_registry AS
SELECT network, script_sha256, address, entity_name, cluster, wallet_role, custodian,
       evidence, licence_class, status, source_id, source_first_seen, added_on,
       balance_btc_at_source, source_block_height, note, origin, public_use, effective_from,
       version_at, versions
FROM (
    SELECT DISTINCT ON (r.network, r.script_sha256) r.*,
           count(*) OVER (PARTITION BY r.network, r.script_sha256) AS versions
    FROM analytics.btc_address_registry r
    ORDER BY r.network, r.script_sha256, r.version_at DESC
) newest
WHERE NOT withdrawn;

CREATE VIEW reporting.btc_address_registry_entities AS
SELECT entity_name, cluster, count(*) AS addresses,
       count(*) FILTER (WHERE public_use) AS public_addresses,
       count(*) FILTER (WHERE origin = 'sheet') AS sheet_addresses,
       min(effective_from) AS first_effective, max(version_at) AS last_change
FROM reporting.btc_address_registry
GROUP BY entity_name, cluster;

CREATE VIEW reporting.btc_address_registry_conflicts AS
SELECT c.address, encode(c.script_sha256, 'hex') AS script_sha256, c.reason, c.kept_name,
       c.kept_origin, c.refused_name, c.refused_origin, c.version_at
FROM analytics.btc_address_registry_conflicts c
WHERE c.version_at = (SELECT max(version_at) FROM analytics.btc_address_registry_imports);

GRANT SELECT ON analytics.btc_address_registry, analytics.btc_address_registry_imports,
    analytics.btc_address_registry_conflicts TO node1_processor;
-- The loader runs as role `node1` through the insert-only role: rows can be added, never
-- changed or deleted.
GRANT SELECT, INSERT ON analytics.btc_address_registry, analytics.btc_address_registry_imports,
    analytics.btc_address_registry_conflicts TO node1_live_writer;
GRANT SELECT ON reporting.btc_address_registry, reporting.btc_address_registry_entities,
    reporting.btc_address_registry_conflicts TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.btc_address_registry IS
    'Named Bitcoin addresses: the curated address sheet and the trusted lists '
    '(collectors/address_registry_sheet.py). Versions are separate rows; withdrawn = no '
    'longer a name. not_public_use rows never leave Node1.';
