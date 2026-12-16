-- Node1 0021: category `government` for the exchange-flow tables (PHASE 5c-5).
-- Requires 0019. Widens one CHECK constraint on each of the three tables so that wallets of
-- public authorities (seizures documented by a public filing) can be stored as owners. No row
-- is changed or removed; every stored row satisfies the wider constraint.
DO $guard$
BEGIN
    IF to_regclass('analytics.exchange_flows_1d') IS NULL THEN
        RAISE EXCEPTION 'Migration 0019 (exchange flows) must be applied first';
    END IF;
END
$guard$;

ALTER TABLE analytics.exchange_flows_1d DROP CONSTRAINT exchange_flows_1d_category_check;
ALTER TABLE analytics.exchange_flows_1d ADD CONSTRAINT exchange_flows_1d_category_check
    CHECK (category IN ('exchange', 'custodian', 'etf', 'government', 'unknown'));
ALTER TABLE analytics.exchange_flows_1h DROP CONSTRAINT exchange_flows_1h_category_check;
ALTER TABLE analytics.exchange_flows_1h ADD CONSTRAINT exchange_flows_1h_category_check
    CHECK (category IN ('exchange', 'custodian', 'etf', 'government', 'unknown'));
ALTER TABLE analytics.exchange_reserve_1d DROP CONSTRAINT exchange_reserve_1d_category_check;
ALTER TABLE analytics.exchange_reserve_1d ADD CONSTRAINT exchange_reserve_1d_category_check
    CHECK (category IN ('exchange', 'custodian', 'etf', 'government', 'unknown'));
