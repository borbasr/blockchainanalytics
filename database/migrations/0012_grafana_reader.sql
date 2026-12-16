-- Node1: read-only Grafana login + what it reads (design decision 2026-10-28: Grafana via
-- Tailscale only). Requires 0010-0011. No data changes, no DROP.
--   * role grafana: LOGIN without password = Unix socket + peer auth only, i.e. only the OS user
--     'grafana' (the Grafana service). Member of node1_reporter, which sees the reporting schema
--     only. Read-only transactions, 30 s statement timeout, 5 connections.
--   * reporting.spot_candles_1m: the 1m candles with symbol (a view, so readers need no access to
--     market.*); reporting.spot_bars now reads 1m bars through it (same results).
--   * reporting.binance_collector_status: freshness and gap summary per symbol for dashboards.
DO $m12_guard$
BEGIN
    IF to_regprocedure('reporting.spot_indicators(text,text,timestamptz,timestamptz)') IS NULL THEN
        RAISE EXCEPTION 'Migration 0011 (indicators) must be applied first';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'node1_reporter') THEN
        RAISE EXCEPTION 'Group role node1_reporter is missing (migration 0002)';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana') THEN
        CREATE ROLE grafana LOGIN;
    END IF;
END
$m12_guard$;

ALTER ROLE grafana LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS
    INHERIT CONNECTION LIMIT 5 PASSWORD NULL;
GRANT node1_reporter TO grafana;
ALTER ROLE grafana SET default_transaction_read_only = on;
ALTER ROLE grafana SET statement_timeout = '30s';
ALTER ROLE grafana SET idle_in_transaction_session_timeout = '1min';
COMMENT ON ROLE grafana IS
    'Grafana read-only login (OS user grafana, peer auth only); privileges via node1_reporter';

CREATE VIEW reporting.spot_candles_1m AS
SELECT m.native_symbol AS symbol, s.source_code AS source, c.source_id, c.instrument_id,
       c.period_start AS bucket_start, c.open_price, c.high_price, c.low_price, c.close_price,
       c.base_volume, c.quote_volume, c.trade_count, c.taker_buy_base_volume,
       c.taker_buy_quote_volume, 1::BIGINT AS minutes,
       (c.substituted_from IS NOT NULL)::INTEGER::BIGINT AS substituted_minutes,
       c.substituted_from
FROM market.spot_candles_1m c
JOIN registry.sources s ON s.source_id = c.source_id
JOIN registry.instrument_symbols m
  ON m.source_id = c.source_id AND m.instrument_id = c.instrument_id AND m.valid_to IS NULL;

COMMENT ON VIEW reporting.spot_candles_1m IS
    '1m candles with symbol; substituted_from = ''USDT'' marks USDC minutes filled from USDT.';

CREATE OR REPLACE FUNCTION reporting.spot_bars(
    p_symbol TEXT, p_interval TEXT, p_from TIMESTAMPTZ, p_to TIMESTAMPTZ, p_warmup INTEGER)
RETURNS TABLE (
    bucket_start TIMESTAMPTZ, open_price NUMERIC, high_price NUMERIC, low_price NUMERIC,
    close_price NUMERIC, base_volume NUMERIC, quote_volume NUMERIC, minutes BIGINT,
    substituted_minutes BIGINT)
LANGUAGE plpgsql STABLE
SET search_path = pg_catalog, public
AS $fn$
#variable_conflict use_column
BEGIN
    IF p_interval = '1m' THEN
        RETURN QUERY
        (SELECT * FROM (
            SELECT v.bucket_start, v.open_price, v.high_price, v.low_price, v.close_price,
                   v.base_volume, v.quote_volume, v.minutes, v.substituted_minutes
            FROM reporting.spot_candles_1m v
            WHERE v.source = 'binance' AND v.symbol = p_symbol AND v.bucket_start < p_from
            ORDER BY v.bucket_start DESC LIMIT p_warmup) w)
        UNION ALL
        (SELECT v.bucket_start, v.open_price, v.high_price, v.low_price, v.close_price,
                v.base_volume, v.quote_volume, v.minutes, v.substituted_minutes
         FROM reporting.spot_candles_1m v
         WHERE v.source = 'binance' AND v.symbol = p_symbol
           AND v.bucket_start >= p_from AND v.bucket_start < p_to);
    ELSIF p_interval = '1h' THEN
        RETURN QUERY
        (SELECT * FROM (
            SELECT v.bucket_start, v.open_price, v.high_price, v.low_price, v.close_price,
                   v.base_volume, v.quote_volume, v.minutes::BIGINT, v.substituted_minutes::BIGINT
            FROM reporting.spot_candles_1h v
            WHERE v.source = 'binance' AND v.symbol = p_symbol AND v.bucket_start < p_from
            ORDER BY v.bucket_start DESC LIMIT p_warmup) w)
        UNION ALL
        (SELECT v.bucket_start, v.open_price, v.high_price, v.low_price, v.close_price,
                v.base_volume, v.quote_volume, v.minutes::BIGINT, v.substituted_minutes::BIGINT
         FROM reporting.spot_candles_1h v
         WHERE v.source = 'binance' AND v.symbol = p_symbol
           AND v.bucket_start >= p_from AND v.bucket_start < p_to);
    ELSIF p_interval = '1d' THEN
        RETURN QUERY
        (SELECT * FROM (
            SELECT v.bucket_start, v.open_price, v.high_price, v.low_price, v.close_price,
                   v.base_volume, v.quote_volume, v.minutes::BIGINT, v.substituted_minutes::BIGINT
            FROM reporting.spot_candles_1d v
            WHERE v.source = 'binance' AND v.symbol = p_symbol AND v.bucket_start < p_from
            ORDER BY v.bucket_start DESC LIMIT p_warmup) w)
        UNION ALL
        (SELECT v.bucket_start, v.open_price, v.high_price, v.low_price, v.close_price,
                v.base_volume, v.quote_volume, v.minutes::BIGINT, v.substituted_minutes::BIGINT
         FROM reporting.spot_candles_1d v
         WHERE v.source = 'binance' AND v.symbol = p_symbol
           AND v.bucket_start >= p_from AND v.bucket_start < p_to);
    ELSIF p_interval = '1w' THEN
        RETURN QUERY
        (SELECT * FROM (
            SELECT v.bucket_start, v.open_price, v.high_price, v.low_price, v.close_price,
                   v.base_volume, v.quote_volume, v.minutes::BIGINT, v.substituted_minutes::BIGINT
            FROM reporting.spot_candles_1w v
            WHERE v.source = 'binance' AND v.symbol = p_symbol AND v.bucket_start < p_from
            ORDER BY v.bucket_start DESC LIMIT p_warmup) w)
        UNION ALL
        (SELECT v.bucket_start, v.open_price, v.high_price, v.low_price, v.close_price,
                v.base_volume, v.quote_volume, v.minutes::BIGINT, v.substituted_minutes::BIGINT
         FROM reporting.spot_candles_1w v
         WHERE v.source = 'binance' AND v.symbol = p_symbol
           AND v.bucket_start >= p_from AND v.bucket_start < p_to);
    ELSE
        RAISE EXCEPTION 'interval must be 1m, 1h, 1d or 1w (got %)', p_interval;
    END IF;
END
$fn$;

CREATE VIEW reporting.binance_collector_status AS
SELECT m.native_symbol AS symbol, i.enabled,
       f.newest_candle,
       round((extract(epoch FROM now() - f.newest_candle) / 60)::NUMERIC, 1) AS lag_minutes,
       (SELECT coalesce(sum(extract(epoch FROM g.end_at - g.start_at) / 60), 0)::BIGINT
          FROM ingestion.gaps g JOIN ingestion.jobs j ON j.job_id = g.job_id
         WHERE j.job_key = 'binance:spot_candles:' || lower(m.native_symbol) || ':1m'
           AND g.gap_state = 'unavailable') AS usdc_unavailable_minutes,
       (SELECT coalesce(sum(d.substituted_minutes), 0)::BIGINT
          FROM reporting.spot_candles_1d_agg d
         WHERE d.source_id = i.source_id AND d.instrument_id = i.instrument_id)
           AS usdt_filled_minutes,
       (SELECT coalesce(sum(extract(epoch FROM g.end_at - g.start_at) / 60), 0)::BIGINT
          FROM ingestion.gaps g JOIN ingestion.jobs j ON j.job_id = g.job_id
         WHERE j.job_key = 'binance:spot_candles:' || lower(m.native_symbol) || ':1m:usdt-fill'
           AND g.gap_state = 'unavailable') AS no_data_minutes,
       (SELECT count(*) FROM ingestion.gaps g JOIN ingestion.jobs j ON j.job_id = g.job_id
         WHERE j.job_key = 'binance:spot_candles:' || lower(m.native_symbol) || ':1m'
           AND g.gap_state IN ('open', 'queued')) AS open_gaps
FROM registry.sources s
JOIN registry.instruments i ON i.source_id = s.source_id
JOIN registry.instrument_symbols m
  ON m.source_id = i.source_id AND m.instrument_id = i.instrument_id AND m.valid_to IS NULL
CROSS JOIN LATERAL (
    SELECT max(c.period_start) AS newest_candle FROM market.spot_candles_1m c
    WHERE c.source_id = i.source_id AND c.instrument_id = i.instrument_id
      AND c.period_start > now() - INTERVAL '7 days') f
WHERE s.source_code = 'binance' AND i.enabled;

COMMENT ON VIEW reporting.binance_collector_status IS
    'Per enabled Binance symbol: newest 1m candle, lag, USDC-unavailable minutes, USDT-filled '
    'minutes, minutes with neither (explicit gaps), open gaps.';

GRANT SELECT ON reporting.spot_candles_1m, reporting.binance_collector_status
    TO node1_reporter, node1_processor;
