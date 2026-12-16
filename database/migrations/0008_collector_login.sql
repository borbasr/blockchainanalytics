-- Node1 G3: least-privilege LOGIN role for the collector runtime.
-- Requires 0001-0007. Creates the cluster-wide role 'node1' (same name as the OS user
-- that runs the collector) as a member of the existing NOLOGIN group role
-- node1_collector, which already holds exactly the collector grants (0002/0004/0005).
-- No password: the role can only log in through the Unix socket with peer
-- authentication (pg_hba 'local all all peer'), i.e. only as OS user 'node1'.
-- No new table grants, no data changes, no DROP.
DO $node1_login$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_collector') THEN
        RAISE EXCEPTION 'Group role node1_collector is missing (migration 0002)';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1') THEN
        CREATE ROLE node1 LOGIN;
    END IF;
END
$node1_login$;

ALTER ROLE node1 LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
    INHERIT CONNECTION LIMIT 10 PASSWORD NULL;
GRANT node1_collector TO node1;

-- Guard rails against runaway sessions; one 1000-minute window takes well under a second.
ALTER ROLE node1 SET statement_timeout = '10min';
ALTER ROLE node1 SET idle_in_transaction_session_timeout = '10min';

COMMENT ON ROLE node1 IS
    'Collector runtime login (OS user node1, peer auth only); privileges via node1_collector';
