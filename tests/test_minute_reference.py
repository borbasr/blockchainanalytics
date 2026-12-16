"""Minute BTC/USD reference: outlier rules, par stablecoins, month build from venue files."""
from datetime import UTC, datetime
from decimal import Decimal as D

import pytest

from collectors import minute_reference as mr

T = int(datetime(2019, 3, 1, tzinfo=UTC).timestamp())


def _ref(**prices):
    return mr.reference_minute(T, {v: mr.Obs(D(p)) for v, p in prices.items()})


def test_mean_of_agreeing_venues_and_single_source():
    r = _ref(binance="100", bitstamp="100.5", coinbase="100.2", okx="99.9")
    assert r.price == D("100.15") and len(r.sources) == 4 and r.flags == ()
    one = _ref(okx="42")
    assert one.price == D("42") and one.flags == ("single_source",)
    assert mr.reference_minute(T, {}) is None


def test_outlier_against_median_of_the_others():
    r = _ref(binance="100", bitstamp="100.2", coinbase="100.1", okx="102")
    assert set(r.sources) == {"binance", "bitstamp", "coinbase"}
    assert r.flags == ("excluded_outlier:okx",)
    # exactly 1 % is still kept (strictly more than 1 % is an outlier)
    assert "okx" in _ref(bitstamp="100", coinbase="100", okx="101").sources


def test_all_far_apart_keeps_all_flagged_divergent():
    r = _ref(bitstamp="100", coinbase="110", okx="121")
    # 110 is within 1 % of median(100, 121) = 110.5: kept; 100 and 121 are dropped
    assert set(r.sources) == {"coinbase"} and r.flags[0] == "single_source"
    r = _ref(bitstamp="100", coinbase="100", binance="200", okx="200")
    assert r.flags == ("divergent",) and len(r.sources) == 4


def test_two_venues_usd_quoted_wins_same_kind_divergent():
    r = _ref(coinbase="100", binance="102")
    assert r.sources == {"coinbase": D("100")}
    assert r.flags == ("single_source", "excluded_outlier:binance")
    r = _ref(coinbase="100", bitstamp="102")
    assert r.flags == ("divergent",) and r.price == D("101")
    assert _ref(okx="100", binance="98").flags == ("divergent",)
    assert _ref(okx="100", bitstamp="100.5").flags == ()


def test_substituted_binance_minute_is_flagged_only_when_used():
    obs = {"binance": mr.Obs(D("100"), substituted=True), "coinbase": mr.Obs(D("100"))}
    assert "binance_substituted_usdt" in mr.reference_minute(T, obs).flags
    obs["binance"] = mr.Obs(D("150"), substituted=True)
    assert "binance_substituted_usdt" not in mr.reference_minute(T, obs).flags
    with pytest.raises(ValueError, match="unknown venue"):
        mr.reference_minute(T, {"kraken": mr.Obs(D("1"))})






def test_migration_0014_is_additive_and_forbids_zero_prices():
    import re
    from pathlib import Path

    sql = (Path(__file__).resolve().parents[1]
           / "database/migrations/0014_reference_price_minute.sql").read_text(encoding="utf-8")
    code = re.sub(r"--[^\n]*", "", sql).upper()
    for forbidden in ("DROP TABLE", "TRUNCATE", "DELETE ", "UPDATE ", "MARKET.SPOT", "GRANT ALL"):
        assert forbidden not in code, forbidden
    # the only DROP is the replaced file_role check (same values + 'reference_minute')
    assert code.count("DROP ") == 1 and "DROP CONSTRAINT SOURCE_FILES_FILE_ROLE_CHECK" in code
    assert "'venue_daily_bars', 'reference_daily', 'reviews', 'reference_minute'" in sql
    assert "price NUMERIC NOT NULL CHECK (price > 0)" in sql
    assert "n_sources SMALLINT NOT NULL CHECK (n_sources BETWEEN 1 AND 4)" in sql
    assert "PRIMARY KEY (base_asset_id, quote_asset_id, method_version, minute)" in sql




