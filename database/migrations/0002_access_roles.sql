-- M1: least-privilege group roles and schema grants.
-- Prerequisite: 0001_foundation.sql has created all application schemas.
-- Execute only through the reviewed migration runner using PostgreSQL admin.
-- No LOGIN roles, passwords, network access, destructive DDL or service starts.
DO $node1_roles$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_owner') THEN
        CREATE ROLE node1_owner NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_collector') THEN
        CREATE ROLE node1_collector NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_processor') THEN
        CREATE ROLE node1_processor NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_reporter') THEN
        CREATE ROLE node1_reporter NOLOGIN;
    END IF;
END
$node1_roles$;

-- Explicitly keep the reusable group roles incapable of login or administration.
ALTER ROLE node1_owner NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE node1_collector NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE node1_processor NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE node1_reporter NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;

COMMENT ON ROLE node1_owner IS 'Owns Node1 application schemas; future migration service role is separate';
COMMENT ON ROLE node1_collector IS 'Collector runtime: write ingestion, market and order-book datasets';
COMMENT ON ROLE node1_processor IS 'Processor runtime: read source data, write derived datasets';
COMMENT ON ROLE node1_reporter IS 'Read-only access to published reporting datasets';

-- The database remains owned by postgres during M1; no DB owner reassignment.
-- Target the connected database, not a hardcoded name (useful for disposable test clusters).
DO $node1_database$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO node1_owner, node1_collector, node1_processor, node1_reporter',
        current_database()
    );
END
$node1_database$;

-- Schema ownership gives a future controlled migrator the ability to create objects.
-- The migration ledger table is still owned and written by postgres.
ALTER SCHEMA registry OWNER TO node1_owner;
ALTER SCHEMA ingestion OWNER TO node1_owner;
ALTER SCHEMA market OWNER TO node1_owner;
ALTER SCHEMA orderbook OWNER TO node1_owner;
ALTER SCHEMA blockchain OWNER TO node1_owner;
ALTER SCHEMA analytics OWNER TO node1_owner;
ALTER SCHEMA reporting OWNER TO node1_owner;
ALTER SCHEMA ml OWNER TO node1_owner;
ALTER SCHEMA operations OWNER TO node1_owner;

-- Collector: read registry; read/write only the ingestion + market domains.
GRANT USAGE ON SCHEMA registry, ingestion, market, orderbook TO node1_collector;
GRANT SELECT ON ALL TABLES IN SCHEMA registry TO node1_collector;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA ingestion, market, orderbook TO node1_collector;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA ingestion, market, orderbook TO node1_collector;

-- Processor: read original observations; write only derived domains.
GRANT USAGE ON SCHEMA registry, ingestion, market, orderbook,
    blockchain, analytics, reporting, ml TO node1_processor;
GRANT SELECT ON ALL TABLES IN SCHEMA registry, ingestion, market, orderbook TO node1_processor;
GRANT SELECT, INSERT, UPDATE ON ALL TABLES IN SCHEMA blockchain, analytics, reporting, ml
    TO node1_processor;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA blockchain, analytics, reporting, ml TO node1_processor;

-- Reporter: only the explicitly published reporting schema, with SELECT.
GRANT USAGE ON SCHEMA reporting TO node1_reporter;
GRANT SELECT ON ALL TABLES IN SCHEMA reporting TO node1_reporter;

-- Future tables might be created by postgres (bootstrap runner) or node1_owner
-- (dedicated migration principal): define grants for both object-creator roles.
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA registry
    GRANT SELECT ON TABLES TO node1_collector, node1_processor;
ALTER DEFAULT PRIVILEGES FOR ROLE node1_owner IN SCHEMA registry
    GRANT SELECT ON TABLES TO node1_collector, node1_processor;

ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA ingestion, market, orderbook
    GRANT SELECT, INSERT, UPDATE ON TABLES TO node1_collector;
ALTER DEFAULT PRIVILEGES FOR ROLE node1_owner IN SCHEMA ingestion, market, orderbook
    GRANT SELECT, INSERT, UPDATE ON TABLES TO node1_collector;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA ingestion, market, orderbook
    GRANT SELECT ON TABLES TO node1_processor;
ALTER DEFAULT PRIVILEGES FOR ROLE node1_owner IN SCHEMA ingestion, market, orderbook
    GRANT SELECT ON TABLES TO node1_processor;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA ingestion, market, orderbook
    GRANT USAGE ON SEQUENCES TO node1_collector;
ALTER DEFAULT PRIVILEGES FOR ROLE node1_owner IN SCHEMA ingestion, market, orderbook
    GRANT USAGE ON SEQUENCES TO node1_collector;

ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA blockchain, analytics, ml, reporting
    GRANT SELECT, INSERT, UPDATE ON TABLES TO node1_processor;
ALTER DEFAULT PRIVILEGES FOR ROLE node1_owner IN SCHEMA blockchain, analytics, ml, reporting
    GRANT SELECT, INSERT, UPDATE ON TABLES TO node1_processor;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA blockchain, analytics, ml, reporting
    GRANT USAGE ON SEQUENCES TO node1_processor;
ALTER DEFAULT PRIVILEGES FOR ROLE node1_owner IN SCHEMA blockchain, analytics, ml, reporting
    GRANT USAGE ON SEQUENCES TO node1_processor;

ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA reporting
    GRANT SELECT ON TABLES TO node1_reporter;
ALTER DEFAULT PRIVILEGES FOR ROLE node1_owner IN SCHEMA reporting
    GRANT SELECT ON TABLES TO node1_reporter;

-- Intentionally NO grants on operations.schema_migrations to runtime roles.
-- Intentionally NO database-level CREATE, SUPERUSER, role membership or LOGIN.
