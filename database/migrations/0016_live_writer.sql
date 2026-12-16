-- Node1 0016: least-privilege write path for the continuous (timer-driven) updates.
-- Requires 0008 (login role node1), 0014 (reference_price_1m), 0015 (on-chain tables).
-- Design decision 2026-11-11: the live jobs store FINAL rows only – a stored row never changes.
-- That is enforced here by privileges: the runtime login `node1` (OS user node1, peer auth)
-- may SELECT and INSERT into the four derived tables below, but gets NO UPDATE, DELETE or
-- TRUNCATE on them. Corrections stay a manual, approved superuser step.
-- No table is created or altered, no data changes, no DROP.
DO $live_writer$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1') THEN
        RAISE EXCEPTION 'Login role node1 is missing (migration 0008)';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_live_writer') THEN
        CREATE ROLE node1_live_writer NOLOGIN;
    END IF;
END
$live_writer$;

GRANT USAGE ON SCHEMA analytics TO node1_live_writer;
GRANT SELECT, INSERT ON analytics.reference_price_1m, analytics.onchain_metrics_1d,
    analytics.onchain_metrics_1h, analytics.onchain_age_bands_1d TO node1_live_writer;
GRANT node1_live_writer TO node1;

COMMENT ON ROLE node1_live_writer IS
    'Insert-only writer of the live minute reference and on-chain indicator tables '
    '(final rows only, changing or removing rows is not granted). Member: login role node1.';
