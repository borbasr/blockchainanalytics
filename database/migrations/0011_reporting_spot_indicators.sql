-- Node1: technical indicators computed on demand (design decision 2026-10-28: no stored indicator
-- tables for now; a fixed, versioned set will be materialized later for ML/Node3).
-- Requires 0010. Read-only functions; nothing is stored or changed.
--
--   SELECT * FROM reporting.spot_indicators('BTCUSDC', '1h', now() - interval '30 days', now());
--
-- Interval: '1m' (market.spot_candles_1m), '1h', '1d', '1w' (reporting views of 0010).
-- Bars are the candles that exist; missing periods are not invented (gaps are skipped), and
-- minutes / substituted_minutes show incomplete and USDT-filled bars.
-- Indicator definitions (prices stay NUMERIC; indicators are double precision, display/analysis):
--   SMA n      mean close of the last n bars
--   EMA n      seeded with the SMA of the first n closes, then alpha = 2/(n+1)
--   MACD       EMA12 - EMA26; signal = EMA9 of MACD (SMA seed); hist = MACD - signal
--   RSI 14     Wilder: first average gain/loss = mean of the first 14 changes, then
--              avg = (prev * 13 + current) / 14; RSI = 100 - 100 / (1 + gain/loss)
--              (loss 0: 100, both 0: 50)
--   Stochastic slow 14/3/3: raw %K = 100 (close - lowest low 14) / (highest high 14 - lowest low 14)
--              (flat range: 50); %K = SMA3(raw %K); %D = SMA3(%K)
--   Bollinger  20 bars, middle = SMA20, upper/lower = middle +/- 2 * population std. dev.
--   ATR 14     Wilder; true range = max(high-low, |high-prev close|, |low-prev close|), first bar
--              high-low; seed = mean of the first 14 true ranges
--   VWAP       sum(quote volume) / sum(base volume) (= exact traded average price); anchored to
--              the UTC day for '1m' and '1h', rolling 20 bars for '1d' and '1w'
--   Volume     base_volume (e.g. BTC) and quote_volume (USDC) of the bar
-- A warm-up of earlier bars (400; 1m: 1840 so the daily VWAP starts at 00:00 UTC) is read before
-- p_from and not returned, so values at the left edge match a computation over the full history
-- (EMA residual weight < 1e-9). Indicators are NULL until enough bars exist.
DO $m11_guard$
BEGIN
    IF to_regclass('reporting.spot_candles_1h') IS NULL
       OR to_regclass('reporting.spot_candles_1d') IS NULL
       OR to_regclass('reporting.spot_candles_1w') IS NULL THEN
        RAISE EXCEPTION 'Migration 0010 (reporting aggregates) must be applied first';
    END IF;
END
$m11_guard$;

CREATE FUNCTION reporting.spot_bars(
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
        WITH ins AS (
            SELECT m.source_id, m.instrument_id
            FROM registry.instrument_symbols m
            JOIN registry.sources s ON s.source_id = m.source_id
            WHERE s.source_code = 'binance' AND m.native_symbol = p_symbol AND m.valid_to IS NULL)
        (SELECT * FROM (
            SELECT c.period_start, c.open_price, c.high_price, c.low_price, c.close_price,
                   c.base_volume, c.quote_volume, 1::BIGINT,
                   (c.substituted_from IS NOT NULL)::INTEGER::BIGINT
            FROM market.spot_candles_1m c JOIN ins USING (source_id, instrument_id)
            WHERE c.period_start < p_from
            ORDER BY c.period_start DESC LIMIT p_warmup) w)
        UNION ALL
        (SELECT c.period_start, c.open_price, c.high_price, c.low_price, c.close_price,
                c.base_volume, c.quote_volume, 1::BIGINT,
                (c.substituted_from IS NOT NULL)::INTEGER::BIGINT
         FROM market.spot_candles_1m c JOIN ins USING (source_id, instrument_id)
         WHERE c.period_start >= p_from AND c.period_start < p_to);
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

CREATE FUNCTION reporting.spot_indicators(
    p_symbol TEXT, p_interval TEXT, p_from TIMESTAMPTZ, p_to TIMESTAMPTZ)
RETURNS TABLE (
    bucket_start TIMESTAMPTZ, open_price NUMERIC, high_price NUMERIC, low_price NUMERIC,
    close_price NUMERIC, base_volume NUMERIC, quote_volume NUMERIC, minutes BIGINT,
    substituted_minutes BIGINT,
    sma_20 DOUBLE PRECISION, sma_50 DOUBLE PRECISION, sma_200 DOUBLE PRECISION,
    ema_12 DOUBLE PRECISION, ema_26 DOUBLE PRECISION, vwap DOUBLE PRECISION,
    rsi_14 DOUBLE PRECISION, macd DOUBLE PRECISION, macd_signal DOUBLE PRECISION,
    macd_hist DOUBLE PRECISION, stoch_k DOUBLE PRECISION, stoch_d DOUBLE PRECISION,
    bb_middle DOUBLE PRECISION, bb_upper DOUBLE PRECISION, bb_lower DOUBLE PRECISION,
    atr_14 DOUBLE PRECISION)
LANGUAGE plpgsql STABLE
SET search_path = pg_catalog, public
AS $fn$
#variable_conflict use_column
DECLARE
    r RECORD;
    v_step_s DOUBLE PRECISION;
    n INTEGER := 0;
    c DOUBLE PRECISION;
    prev DOUBLE PRECISION;
    d DOUBLE PRECISION;
    tr DOUBLE PRECISION;
    e12 DOUBLE PRECISION;
    e26 DOUBLE PRECISION;
    s12 DOUBLE PRECISION := 0;
    s26 DOUBLE PRECISION := 0;
    m DOUBLE PRECISION;
    sig DOUBLE PRECISION;
    sig_sum DOUBLE PRECISION := 0;
    m_n INTEGER := 0;
    ag DOUBLE PRECISION;
    al DOUBLE PRECISION;
    g_sum DOUBLE PRECISION := 0;
    l_sum DOUBLE PRECISION := 0;
    ch_n INTEGER := 0;
    atr DOUBLE PRECISION;
    tr_sum DOUBLE PRECISION := 0;
    tr_n INTEGER := 0;
    raw DOUBLE PRECISION;
    raw1 DOUBLE PRECISION;
    raw2 DOUBLE PRECISION;
    raw_n INTEGER := 0;
    k DOUBLE PRECISION;
    k1 DOUBLE PRECISION;
    k2 DOUBLE PRECISION;
    k_n INTEGER := 0;
BEGIN
    v_step_s := CASE p_interval WHEN '1m' THEN 60 WHEN '1h' THEN 3600 WHEN '1d' THEN 86400
                                WHEN '1w' THEN 604800 END;
    IF v_step_s IS NULL THEN
        RAISE EXCEPTION 'interval must be 1m, 1h, 1d or 1w (got %)', p_interval;
    END IF;
    IF p_from IS NULL OR p_to IS NULL OR p_from >= p_to THEN
        RAISE EXCEPTION 'need p_from < p_to';
    END IF;
    IF extract(epoch FROM p_to - p_from) / v_step_s > 100000 THEN
        RAISE EXCEPTION 'more than 100000 % bars requested; use a larger interval', p_interval;
    END IF;

    FOR r IN
        WITH b AS (
            SELECT * FROM reporting.spot_bars(p_symbol, p_interval, p_from, p_to,
                                              CASE WHEN p_interval = '1m' THEN 1840 ELSE 400 END)
        )
        SELECT b.*,
               count(*) OVER w20 AS n20, avg(b.close_price) OVER w20 AS sma20,
               stddev_pop(b.close_price) OVER w20 AS sd20,
               count(*) OVER w50 AS n50, avg(b.close_price) OVER w50 AS sma50,
               count(*) OVER w200 AS n200, avg(b.close_price) OVER w200 AS sma200,
               count(*) OVER w14 AS n14, max(b.high_price) OVER w14 AS hh14,
               min(b.low_price) OVER w14 AS ll14,
               CASE WHEN p_interval IN ('1m', '1h') THEN
                        sum(coalesce(b.quote_volume, (b.high_price + b.low_price + b.close_price)
                                     / 3 * b.base_volume)) OVER day
                        / nullif(sum(b.base_volume) OVER day, 0)
                    ELSE
                        sum(coalesce(b.quote_volume, (b.high_price + b.low_price + b.close_price)
                                     / 3 * b.base_volume)) OVER w20
                        / nullif(sum(b.base_volume) OVER w20, 0)
               END AS vwap_v
        FROM b
        WINDOW o AS (ORDER BY b.bucket_start),
               w14 AS (o ROWS 13 PRECEDING),
               w20 AS (o ROWS 19 PRECEDING),
               w50 AS (o ROWS 49 PRECEDING),
               w200 AS (o ROWS 199 PRECEDING),
               day AS (PARTITION BY time_bucket(INTERVAL '1 day', b.bucket_start)
                       ORDER BY b.bucket_start ROWS UNBOUNDED PRECEDING)
        ORDER BY b.bucket_start
    LOOP
        n := n + 1;
        c := r.close_price::DOUBLE PRECISION;

        IF n <= 12 THEN
            s12 := s12 + c;
            IF n = 12 THEN e12 := s12 / 12; END IF;
        ELSE
            e12 := e12 + (c - e12) * 2.0 / 13;
        END IF;
        IF n <= 26 THEN
            s26 := s26 + c;
            IF n = 26 THEN e26 := s26 / 26; END IF;
        ELSE
            e26 := e26 + (c - e26) * 2.0 / 27;
        END IF;

        m := NULL;
        IF n >= 26 THEN
            m := e12 - e26;
            m_n := m_n + 1;
            IF m_n <= 9 THEN
                sig_sum := sig_sum + m;
                IF m_n = 9 THEN sig := sig_sum / 9; END IF;
            ELSE
                sig := sig + (m - sig) * 2.0 / 10;
            END IF;
        END IF;

        IF n = 1 THEN
            tr := r.high_price::DOUBLE PRECISION - r.low_price::DOUBLE PRECISION;
        ELSE
            d := c - prev;
            ch_n := ch_n + 1;
            IF ch_n <= 14 THEN
                g_sum := g_sum + greatest(d, 0);
                l_sum := l_sum + greatest(-d, 0);
                IF ch_n = 14 THEN ag := g_sum / 14; al := l_sum / 14; END IF;
            ELSE
                ag := (ag * 13 + greatest(d, 0)) / 14;
                al := (al * 13 + greatest(-d, 0)) / 14;
            END IF;
            tr := greatest(r.high_price::DOUBLE PRECISION - r.low_price::DOUBLE PRECISION,
                           abs(r.high_price::DOUBLE PRECISION - prev),
                           abs(r.low_price::DOUBLE PRECISION - prev));
        END IF;
        tr_n := tr_n + 1;
        IF tr_n <= 14 THEN
            tr_sum := tr_sum + tr;
            IF tr_n = 14 THEN atr := tr_sum / 14; END IF;
        ELSE
            atr := (atr * 13 + tr) / 14;
        END IF;
        prev := c;

        raw := NULL;
        k := NULL;
        IF r.n14 = 14 THEN
            raw := CASE WHEN r.hh14 = r.ll14 THEN 50
                        ELSE 100 * (r.close_price - r.ll14) / (r.hh14 - r.ll14) END;
            raw_n := raw_n + 1;
            IF raw_n >= 3 THEN
                k := (raw + raw1 + raw2) / 3;
            END IF;
            raw2 := raw1;
            raw1 := raw;
        END IF;

        IF r.bucket_start >= p_from THEN
            bucket_start := r.bucket_start;
            open_price := r.open_price;
            high_price := r.high_price;
            low_price := r.low_price;
            close_price := r.close_price;
            base_volume := r.base_volume;
            quote_volume := r.quote_volume;
            minutes := r.minutes;
            substituted_minutes := r.substituted_minutes;
            sma_20 := CASE WHEN r.n20 = 20 THEN r.sma20 END;
            sma_50 := CASE WHEN r.n50 = 50 THEN r.sma50 END;
            sma_200 := CASE WHEN r.n200 = 200 THEN r.sma200 END;
            ema_12 := e12;
            ema_26 := e26;
            vwap := r.vwap_v;
            rsi_14 := CASE WHEN ch_n < 14 THEN NULL
                           WHEN al = 0 AND ag = 0 THEN 50
                           WHEN al = 0 THEN 100
                           ELSE 100 - 100 / (1 + ag / al) END;
            macd := m;
            macd_signal := CASE WHEN m_n >= 9 THEN sig END;
            macd_hist := CASE WHEN m_n >= 9 THEN m - sig END;
            stoch_k := k;
            stoch_d := CASE WHEN k IS NOT NULL AND k_n >= 2 THEN (k + k1 + k2) / 3 END;
            bb_middle := CASE WHEN r.n20 = 20 THEN r.sma20 END;
            bb_upper := CASE WHEN r.n20 = 20 THEN r.sma20 + 2 * r.sd20 END;
            bb_lower := CASE WHEN r.n20 = 20 THEN r.sma20 - 2 * r.sd20 END;
            atr_14 := CASE WHEN tr_n >= 14 THEN atr END;
            RETURN NEXT;
        END IF;

        IF k IS NOT NULL THEN
            k_n := k_n + 1;
            k2 := k1;
            k1 := k;
        END IF;
    END LOOP;
END
$fn$;

GRANT EXECUTE ON FUNCTION reporting.spot_bars(TEXT, TEXT, TIMESTAMPTZ, TIMESTAMPTZ, INTEGER),
    reporting.spot_indicators(TEXT, TEXT, TIMESTAMPTZ, TIMESTAMPTZ)
    TO node1_reporter, node1_processor;

COMMENT ON FUNCTION reporting.spot_indicators(TEXT, TEXT, TIMESTAMPTZ, TIMESTAMPTZ) IS
    'OHLCV bars (1m/1h/1d/1w) of a Binance symbol in [p_from, p_to) with SMA 20/50/200, '
    'EMA 12/26, VWAP, RSI 14, MACD 12/26/9, slow Stochastic 14/3/3, Bollinger 20/2, ATR 14. '
    'Computed on demand; definitions in migration 0011.';
