-- Node1 M1 foundation migration.
-- Apply ONLY using scripts/migrate.py --apply after reviewing the plan.
-- Additive schema creation; no data mutation or DROP commands.
CREATE SCHEMA IF NOT EXISTS registry;
CREATE SCHEMA IF NOT EXISTS ingestion;
CREATE SCHEMA IF NOT EXISTS market;
CREATE SCHEMA IF NOT EXISTS orderbook;
CREATE SCHEMA IF NOT EXISTS blockchain;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS reporting;
CREATE SCHEMA IF NOT EXISTS ml;
CREATE SCHEMA IF NOT EXISTS operations;

COMMENT ON SCHEMA registry IS 'Assets, venues, instruments, sources and metric definitions';
COMMENT ON SCHEMA ingestion IS 'Ingestion runs, checkpoints, gaps and quality';
COMMENT ON SCHEMA market IS 'Spot and derivatives time-series';
COMMENT ON SCHEMA orderbook IS 'Order-book state and derived features';
COMMENT ON SCHEMA blockchain IS 'Chain metadata, processing state and manifests';
COMMENT ON SCHEMA analytics IS 'Versioned computed market and on-chain indicators';
COMMENT ON SCHEMA reporting IS 'Validated published datasets for consumers';
COMMENT ON SCHEMA ml IS 'Machine-learning feature and prediction metadata';
COMMENT ON SCHEMA operations IS 'Schema history, health, backup and operational state';
