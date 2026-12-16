"""Reference indicator definitions (shared/indicators.py) + static checks of migration 0011."""
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from shared import indicators as ind

ROOT = Path(__file__).resolve().parents[1]
SQL = (ROOT / "database/migrations/0011_reporting_spot_indicators.sql").read_text(encoding="utf-8")


def test_sma_and_ema_seed():
    assert ind.sma([1, 2, 3, 4, 5], 3) == [None, None, 2, 3, 4]
    e = ind.ema([1, 2, 3, 4, 5], 3)
    assert e[:2] == [None, None] and e[2] == 2 and e[3] == pytest.approx(3) and e[4] == 4


def test_ema_skips_leading_none_values():
    assert ind.ema([None, None, 2, 4], 2) == [None, None, None, 3]


def test_rsi_extremes_and_wilder_smoothing():
    up = [float(i) for i in range(20)]
    assert ind.rsi(up)[14] == 100 and ind.rsi(up)[13] is None
    assert ind.rsi([5.0] * 20)[-1] == 50
    zigzag = [10, 11] * 10
    r = ind.rsi([float(x) for x in zigzag])
    assert 40 < r[-1] < 60


def test_bollinger_flat_and_band_width():
    mid, up, low = ind.bollinger([10.0] * 20)
    assert mid[-1] == up[-1] == low[-1] == 10
    mid, up, low = ind.bollinger([9.0, 11.0] * 10)
    assert mid[-1] == 10 and up[-1] == pytest.approx(12) and low[-1] == pytest.approx(8)


def test_stochastic_slow_and_flat_range():
    h = [float(i + 1) for i in range(20)]
    lo = [float(i) for i in range(20)]
    c = [float(i + 1) for i in range(20)]
    k, d = ind.stochastic(h, lo, c)
    assert k[14] is None and k[15] == pytest.approx(100) and d[17] == pytest.approx(100)
    k, d = ind.stochastic([1.0] * 20, [1.0] * 20, [1.0] * 20)
    assert k[-1] == 50 and d[-1] == 50


def test_atr_uses_true_range_with_gaps():
    h = [10.0] * 15
    lo = [9.0] * 15
    c = [9.5] * 14 + [9.5]
    h[14], lo[14] = 20.0, 19.0  # jump: true range = 20 - 9.5
    a = ind.atr(h, lo, c)
    assert a[13] == pytest.approx(1.0)
    assert a[14] == pytest.approx((1.0 * 13 + 10.5) / 14)


def test_vwap_resets_each_utc_day_and_rolls_for_daily():
    t0 = datetime(2026, 10, 27, 23, 0, tzinfo=UTC)
    bars = [{"bucket_start": t0 + timedelta(hours=i), "high": 2, "low": 1, "close": 1.5,
             "base_volume": 1, "quote_volume": q} for i, q in enumerate([10, 20, 40])]
    assert ind.vwap(bars, "1h") == [10, 20, 30]
    assert ind.vwap(bars, "1d") == [10, 15, pytest.approx(70 / 3)]


def test_macd_signal_needs_26_plus_8_bars():
    c = [100 + (i % 7) for i in range(40)]
    line, signal, hist = ind.macd(c)
    assert line[24] is None and line[25] is not None
    assert signal[32] is None and signal[33] is not None
    assert hist[33] == pytest.approx(line[33] - signal[33])


def test_compute_returns_all_columns_aligned():
    bars = [{"bucket_start": datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=i),
             "high": 101 + i % 3, "low": 99 - i % 2, "close": 100 + i % 5,
             "base_volume": 1, "quote_volume": 100} for i in range(250)]
    out = ind.compute(bars, "1h")
    assert len(out) == 250 and set(out[0]) == {
        "sma_20", "sma_50", "sma_200", "ema_12", "ema_26", "vwap", "rsi_14", "macd",
        "macd_signal", "macd_hist", "stoch_k", "stoch_d", "bb_middle", "bb_upper", "bb_lower",
        "atr_14"}
    assert all(v is not None for v in out[-1].values())


def test_migration_0011_is_read_only_functions():
    code = re.sub(r"--[^\n]*", "", SQL).upper()
    for forbidden in ("INSERT ", "UPDATE ", "DELETE ", "DROP ", "TRUNCATE", "ALTER TABLE",
                      "CREATE TABLE", "VOLATILE"):
        assert forbidden not in code, forbidden
    assert code.count("LANGUAGE PLPGSQL STABLE") == 2
    assert "Migration 0010 (reporting aggregates) must be applied first" in SQL
    assert "more than 100000 % bars requested" in SQL
    assert "TO node1_reporter, node1_processor;" in SQL


def test_sql_and_reference_cover_the_same_columns():
    start = SQL.index("CREATE FUNCTION reporting.spot_indicators")
    returns = SQL[start:SQL.index("LANGUAGE plpgsql STABLE", start)]
    sql_cols = set(re.findall(r"(\w+) DOUBLE PRECISION", returns))
    bars = [{"bucket_start": datetime(2026, 1, 1, tzinfo=UTC), "high": 1, "low": 1, "close": 1,
             "base_volume": 1, "quote_volume": 1}]
    assert set(ind.compute(bars, "1d")[0]) == sql_cols
