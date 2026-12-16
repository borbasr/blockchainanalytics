-- Run only after reviewing the migration. No DROP statements.
CREATE SCHEMA IF NOT EXISTS market;

CREATE TABLE IF NOT EXISTS market.binance_spot_1m (
    open_time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL,
    open NUMERIC NOT NULL,
    high NUMERIC NOT NULL,
    low NUMERIC NOT NULL,
    close NUMERIC NOT NULL,
    volume NUMERIC NOT NULL,
    trade_count INTEGER NOT NULL,
    PRIMARY KEY (symbol, open_time)
);

-- Chunk interval and retention policy can be tuned before large backfills.
SELECT create_hypertable(
    'market.binance_spot_1m', 'open_time',
    if_not_exists => TRUE,
    migrate_data => TRUE
);
