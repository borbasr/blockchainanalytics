-- Node1 M4 support: canonical USDC logical quote asset.
-- Requires M2 registry, does not activate any exchange source or instrument.
-- NO exchange symbol may be seeded here without live venue validation.
-- Existing applied migrations 0001-0005 remain immutable.

DO $usdc_check$
BEGIN
    IF to_regclass('registry.assets') IS NULL THEN
        RAISE EXCEPTION 'M2 registry.assets must exist before adding USDC';
    END IF;
    IF EXISTS (
        SELECT 1 FROM registry.assets
        WHERE asset_code = 'USDC'
          AND (asset_kind <> 'crypto' OR display_name <> 'USD Coin')
    ) THEN
        RAISE EXCEPTION 'Existing USDC registry record conflicts with expected asset identity';
    END IF;
END;
$usdc_check$;

INSERT INTO registry.assets (asset_code, display_name, asset_kind)
VALUES ('USDC', 'USD Coin', 'crypto')
ON CONFLICT (asset_code) DO NOTHING;

-- USDT is not created, relabeled, or silently substituted as USDC.
-- registry.sources, registry.instruments and ingestion jobs are untouched.
