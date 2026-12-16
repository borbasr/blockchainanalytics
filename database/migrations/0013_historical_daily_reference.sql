-- Node1: historical BTC daily bars per venue + the daily BTC/USD reference price
-- (design decisions 2026-10-29). Requires 0001-0009. Additive only:
-- new registry rows (assets USD/USDT, sources bitstamp/kraken, DISABLED instruments – no collector
-- may use them), three new tables and one reporting view. Binance tables are not touched.
-- Data is loaded by scripts/import_daily_reference.py (transactional, idempotent).
DO $m13_guard$
BEGIN
    IF to_regclass('registry.instruments') IS NULL OR to_regclass('ingestion.jobs') IS NULL THEN
        RAISE EXCEPTION 'Migrations 0003/0004 must be applied first';
    END IF;
END
$m13_guard$;

INSERT INTO registry.assets (asset_code, display_name, asset_kind)
VALUES ('USD', 'US Dollar', 'fiat'), ('USDT', 'Tether USD', 'crypto')
ON CONFLICT (asset_code) DO NOTHING;

INSERT INTO registry.sources (source_code, display_name, source_kind, enabled, base_url)
VALUES ('bitstamp', 'Bitstamp', 'exchange', FALSE, 'https://www.bitstamp.net'),
       ('kraken', 'Kraken', 'exchange', FALSE, 'https://www.kraken.com')
ON CONFLICT (source_code) DO NOTHING;

INSERT INTO registry.datasets (dataset_code, data_domain, cadence, comparable_across_sources,
                               description)
VALUES ('historical_daily_bars', 'spot', 'time', FALSE,
        'Venue daily bars built from file archives (observed trades only), not live collection')
ON CONFLICT (dataset_code) DO NOTHING;

-- Historical instruments: disabled, so no collector can ever pick them up.
INSERT INTO registry.instruments (source_id, provider_instrument_key, instrument_kind,
                                  base_asset_id, quote_asset_id, enabled)
SELECT s.source_id, v.key, 'spot', b.asset_id, q.asset_id, FALSE
FROM (VALUES ('bitstamp', 'BTCUSD', 'BTC', 'USD'),
             ('kraken', 'XBTUSD', 'BTC', 'USD'),
             ('kraken', 'XBTUSDT', 'BTC', 'USDT'),
             ('coinbase', 'BTC-USD', 'BTC', 'USD')) AS v(source, key, base, quote)
JOIN registry.sources s ON s.source_code = v.source
JOIN registry.assets b ON b.asset_code = v.base
JOIN registry.assets q ON q.asset_code = v.quote
ON CONFLICT (source_id, provider_instrument_key) DO NOTHING;

INSERT INTO registry.instrument_symbols (source_id, instrument_id, native_symbol, valid_from)
SELECT i.source_id, i.instrument_id, i.provider_instrument_key, TIMESTAMPTZ '2010-01-01 00:00+00'
FROM registry.instruments i
JOIN registry.sources s ON s.source_id = i.source_id
WHERE (s.source_code, i.provider_instrument_key) IN
      (('bitstamp', 'BTCUSD'), ('kraken', 'XBTUSD'), ('kraken', 'XBTUSDT'), ('coinbase', 'BTC-USD'))
  AND NOT EXISTS (SELECT 1 FROM registry.instrument_symbols m
                  WHERE m.source_id = i.source_id AND m.native_symbol = i.provider_instrument_key
                    AND m.valid_to IS NULL);

-- One row per imported file: what exactly was loaded, from where, under which licence.
CREATE TABLE ingestion.source_files (
    source_file_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_id BIGINT REFERENCES registry.sources(source_id),  -- NULL for derived files
    file_name TEXT NOT NULL,
    file_role TEXT NOT NULL CHECK (file_role IN ('venue_daily_bars', 'reference_daily',
                                                 'reviews')),
    source_url TEXT NOT NULL,
    source_version TEXT NOT NULL,
    sha256 TEXT NOT NULL UNIQUE CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    size_bytes BIGINT NOT NULL CHECK (size_bytes > 0),
    license TEXT NOT NULL,
    attribution TEXT NOT NULL,
    rows_in_file BIGINT NOT NULL CHECK (rows_in_file >= 0),
    first_day DATE,
    last_day DATE,
    imported_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Venue daily bars (UTC days, observed trades only; a day without trades has no row).
CREATE TABLE market.historical_daily_bars (
    source_id BIGINT NOT NULL,
    instrument_id BIGINT NOT NULL,
    day DATE NOT NULL,
    open_price NUMERIC NOT NULL,
    high_price NUMERIC NOT NULL,
    low_price NUMERIC NOT NULL,
    close_price NUMERIC NOT NULL,
    base_volume NUMERIC NOT NULL,
    observed_minutes INTEGER,
    trades BIGINT,
    last_trade_at TIMESTAMPTZ,
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (source_id, instrument_id, day),
    FOREIGN KEY (source_id, instrument_id)
        REFERENCES registry.instruments(source_id, instrument_id),
    CHECK (open_price > 0 AND high_price > 0 AND low_price > 0 AND close_price > 0),
    CHECK (high_price >= GREATEST(open_price, close_price, low_price)),
    CHECK (low_price <= LEAST(open_price, close_price, high_price)),
    CHECK (base_volume >= 0),
    CHECK (observed_minutes IS NULL OR observed_minutes BETWEEN 1 AND 1440),
    CHECK (trades IS NULL OR trades >= 1),
    CHECK (last_trade_at IS NULL OR (last_trade_at >= day::timestamp AT TIME ZONE 'UTC'
           AND last_trade_at < (day + 1)::timestamp AT TIME ZONE 'UTC'))
);

-- Daily reference price (derived): one row per UTC day and method version.
CREATE TABLE analytics.reference_price_daily (
    base_asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    quote_asset_id BIGINT NOT NULL REFERENCES registry.assets(asset_id),
    method_version TEXT NOT NULL,
    day DATE NOT NULL,
    price NUMERIC NOT NULL CHECK (price > 0),
    n_sources SMALLINT NOT NULL CHECK (n_sources >= 0),
    sources JSONB NOT NULL,  -- venue -> close used in the mean
    spread NUMERIC NOT NULL CHECK (spread >= 0),
    flags TEXT[] NOT NULL DEFAULT '{}',
    is_interpolated BOOLEAN GENERATED ALWAYS AS ('interpolated' = ANY (flags)) STORED,
    source_file_id BIGINT NOT NULL REFERENCES ingestion.source_files(source_file_id),
    reviews_file_id BIGINT REFERENCES ingestion.source_files(source_file_id),
    PRIMARY KEY (base_asset_id, quote_asset_id, method_version, day),
    CHECK ((n_sources = 0) = ('interpolated' = ANY (flags))),
    CHECK (jsonb_typeof(sources) = 'object')
);

CREATE VIEW reporting.btc_usd_daily_reference AS
SELECT r.day, r.price, r.n_sources, r.sources, r.spread, r.flags, r.is_interpolated,
       r.method_version
FROM analytics.reference_price_daily r
JOIN registry.assets b ON b.asset_id = r.base_asset_id AND b.asset_code = 'BTC'
JOIN registry.assets q ON q.asset_id = r.quote_asset_id AND q.asset_code = 'USD';

CREATE VIEW reporting.historical_daily_bars AS
SELECT s.source_code AS source, i.provider_instrument_key AS symbol, q.asset_code AS quote_asset,
       h.day, h.open_price, h.high_price, h.low_price, h.close_price, h.base_volume,
       h.observed_minutes, h.trades, h.last_trade_at
FROM market.historical_daily_bars h
JOIN registry.sources s ON s.source_id = h.source_id
JOIN registry.instruments i ON i.source_id = h.source_id AND i.instrument_id = h.instrument_id
JOIN registry.assets q ON q.asset_id = i.quote_asset_id;

GRANT SELECT ON ingestion.source_files, market.historical_daily_bars,
    analytics.reference_price_daily TO node1_processor;
GRANT SELECT ON reporting.btc_usd_daily_reference, reporting.historical_daily_bars
    TO node1_reporter, node1_processor;

COMMENT ON TABLE analytics.reference_price_daily IS
    'Daily reference price. BTC/USD method daily-mean-closes/1: mean of venue UTC daily closes '
    '(observed trades), reviews and stale-close exclusions applied, no venue = mean of the '
    'neighbouring days (flag interpolated). See docs/architecture/HISTORICAL_BTC_PRICE_PLAN.md.';
