-- Node1 M7: four provider-verified Binance SPOT / USDC instrument identities.
-- Requirements: migrations 0001-0006, including the USDC logical asset.
-- 2026-10-26 public Binance exchangeInfo returned TRADING + spot_allowed=True
-- for BTCUSDC, ETHUSDC, SOLUSDC and RAYUSDC (observed from Node1).
--
-- SAFETY: registers current symbol identities ONLY, all initially disabled.
-- No exchange/collector/job activation, API calls, coverage or historical
-- price assumptions. 'valid_from' is the registration observation time,
-- NOT an assertion about the earliest historically listed/tradable date.
-- Existing migrations MUST NOT be edited.

DO $m7_binance_usdc$
DECLARE
    v_source_id BIGINT;
    v_quote_asset_id BIGINT;
    v_base_asset_id BIGINT;
    v_instrument_id BIGINT;
    v_symbol TEXT;
    v_base TEXT;
    v_observed_at TIMESTAMPTZ := transaction_timestamp();
BEGIN
    IF to_regclass('registry.instruments') IS NULL
       OR to_regclass('registry.instrument_symbols') IS NULL THEN
        RAISE EXCEPTION 'Registry M2 tables are missing; M7 cannot proceed';
    END IF;

    SELECT s.source_id INTO v_source_id
    FROM registry.sources s
    WHERE s.source_code = 'binance'
      AND s.source_kind = 'exchange'
      AND s.enabled = FALSE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'Missing Binance exchange source or it is already enabled';
    END IF;

    SELECT a.asset_id INTO v_quote_asset_id
    FROM registry.assets a
    WHERE a.asset_code = 'USDC'
      AND a.display_name = 'USD Coin'
      AND a.asset_kind = 'crypto';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'USDC logical quote asset missing or inconsistent';
    END IF;

    -- This is an intentionally strict one-time initial seed. A pre-existing
    -- Binance instrument or native mapping needs human reconciliation.
    IF EXISTS (SELECT 1 FROM registry.instruments WHERE source_id = v_source_id)
       OR EXISTS (SELECT 1 FROM registry.instrument_symbols WHERE source_id = v_source_id)
    THEN
        RAISE EXCEPTION 'Binance registry already has instruments/symbols; reconcile instead of reseeding';
    END IF;

    FOR v_symbol, v_base IN
        SELECT sym, base
        FROM (VALUES
            ('BTCUSDC', 'BTC'),
            ('ETHUSDC', 'ETH'),
            ('SOLUSDC', 'SOL'),
            ('RAYUSDC', 'RAY')
        ) AS desired(sym, base)
    LOOP
        SELECT a.asset_id INTO v_base_asset_id
        FROM registry.assets a
        WHERE a.asset_code = v_base AND a.asset_kind = 'crypto';
        IF NOT FOUND THEN
            RAISE EXCEPTION 'Missing expected base asset % for %', v_base, v_symbol;
        END IF;

        -- provider_instrument_key records the Binance native key as observed;
        -- it does not assert perpetual, derivative, or historical availability.
        INSERT INTO registry.instruments
            (source_id, provider_instrument_key, instrument_kind,
             base_asset_id, quote_asset_id, enabled)
        VALUES
            (v_source_id, v_symbol, 'spot',
             v_base_asset_id, v_quote_asset_id, FALSE)
        RETURNING instrument_id INTO v_instrument_id;

        INSERT INTO registry.instrument_symbols
            (source_id, instrument_id, native_symbol, valid_from)
        VALUES
            (v_source_id, v_instrument_id, v_symbol, v_observed_at);
    END LOOP;

    IF (SELECT count(*) FROM registry.instruments
        WHERE source_id = v_source_id) <> 4
       OR (SELECT count(*) FROM registry.instrument_symbols
           WHERE source_id = v_source_id AND valid_to IS NULL) <> 4 THEN
        RAISE EXCEPTION 'M7 seed did not create exactly four Binance instruments and symbols';
    END IF;
END;
$m7_binance_usdc$;
