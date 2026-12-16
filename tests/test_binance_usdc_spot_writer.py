"""Offline tests for the production-capable Binance USDC 1m writer and its CLI."""
import inspect
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from collectors import binance_usdc_spot_writer as w
from collectors.binance_spot_public import NativeMinuteCandle

NOW = datetime(2026, 10, 27, 12, 0, 30, tzinfo=UTC)
T0 = datetime(2026, 10, 26, 0, 0, tzinfo=UTC)
T0_MS = int(T0.timestamp() * 1000)
M = 60_000


def candle(minute: int) -> NativeMinuteCandle:
    return NativeMinuteCandle(
        period_start=T0 + timedelta(minutes=minute), open_price=Decimal("100"),
        high_price=Decimal("105"), low_price=Decimal("90"), close_price=Decimal("99"),
        base_volume=Decimal("10"), quote_volume=Decimal("1000"), trade_count=22,
        taker_buy_base_volume=Decimal("4"), taker_buy_quote_volume=Decimal("400"),
    )


def conn_on(dbname: str) -> MagicMock:
    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value.fetchone.return_value = (dbname,)
    return conn


def test_job_key_is_per_symbol_and_usdc_only():
    assert w.job_key("btcusdc") == "binance:spot_candles:btcusdc:1m"
    with pytest.raises(ValueError):
        w.job_key("BTCUSDT")


def test_safe_end_excludes_current_and_just_closed_minute():
    assert w.safe_end_ms(NOW) == int(datetime(2026, 10, 27, 11, 59, tzinfo=UTC).timestamp() * 1000)
    with pytest.raises(ValueError):
        w.safe_end_ms(NOW.replace(tzinfo=None))


def test_target_guard_requires_exact_server_side_name():
    w.require_target_database(conn_on(w.TEST_DATABASE), w.TEST_DATABASE, confirm_production=False)
    with pytest.raises(RuntimeError):
        w.require_target_database(conn_on("node1"), w.TEST_DATABASE, confirm_production=False)
    with pytest.raises(ValueError):
        w.require_target_database(conn_on("other"), "other", confirm_production=True)


def test_production_needs_confirmation_before_any_sql():
    conn = conn_on("node1")
    with pytest.raises(ValueError):
        w.require_target_database(conn, "node1", confirm_production=False)
    conn.cursor.assert_not_called()
    w.require_target_database(conn, "node1", confirm_production=True)


def test_closed_candles_may_have_holes_but_must_be_ordered_and_in_window():
    w.validate_closed_candles([candle(0), candle(2)], T0_MS, T0_MS + 5 * M, now=NOW)
    w.validate_closed_candles([], T0_MS, T0_MS + 5 * M, now=NOW)
    for bad in ([candle(2), candle(0)], [candle(1), candle(1)], [candle(5)]):
        with pytest.raises(ValueError):
            w.validate_closed_candles(bad, T0_MS, T0_MS + 5 * M, now=NOW)


def test_window_limits_and_finality():
    with pytest.raises(ValueError):
        w.validate_closed_candles([], T0_MS, T0_MS + 1001 * M, now=NOW)
    with pytest.raises(ValueError):
        w.validate_closed_candles([], T0_MS + 1, T0_MS + M, now=NOW)
    end = w.safe_end_ms(NOW)
    with pytest.raises(ValueError):
        w.validate_closed_candles([], end, end + M, now=NOW)


def test_split_segments_and_missing_holes():
    segments, missing = w.split_segments(
        [candle(i) for i in (0, 1, 2, 5, 6)], T0_MS, T0_MS + 10 * M,
    )
    assert segments == [(T0_MS, T0_MS + 3 * M), (T0_MS + 5 * M, T0_MS + 7 * M)]
    assert missing == [(T0_MS + 3 * M, T0_MS + 5 * M), (T0_MS + 7 * M, T0_MS + 10 * M)]
    assert w.split_segments([], T0_MS, T0_MS + M) == ([], [(T0_MS, T0_MS + M)])


def test_trailing_hole_near_now_is_not_a_gap_yet():
    end = w.safe_end_ms(NOW)
    old = [(T0_MS, T0_MS + M)]
    recent = [(end - M, end)]
    assert w.gaps_to_record(old + recent, end, NOW) == old
    assert w.gaps_to_record(old, T0_MS + M, NOW) == old


def test_write_window_rejects_non_autocommit_before_sql():
    conn = conn_on(w.TEST_DATABASE)
    conn.autocommit = False
    with pytest.raises(ValueError):
        w.write_window(conn, target_db=w.TEST_DATABASE, confirm_production=False,
                       symbol="BTCUSDC", candles=[candle(0)], start_ms=T0_MS,
                       end_ms=T0_MS + M, now=NOW)
    conn.transaction.assert_not_called()


def test_write_window_is_one_transaction_with_guard_inside():
    src = inspect.getsource(w.write_window)
    tx = src.index("with conn.transaction():")
    assert src.index("require_target_database(", tx) > tx
    assert src.count("conn.transaction()") == 1
    for required in ("FOR UPDATE", "load_verified_coverage", "read_candle_rows",
                     "row_matches_candle", "INSERT INTO ingestion.coverage",
                     "INSERT INTO ingestion.gaps", "GREATEST("):
        assert required in src






def test_wait_lock_job_polls_until_free_then_gives_up():
    conn = MagicMock()
    cur = conn.cursor.return_value.__enter__.return_value
    cur.fetchone.side_effect = [(False,), (False,), (True,)]
    sleeps = []
    assert w.wait_lock_job(conn, 1, wait_s=5, poll_s=0.5, sleep=sleeps.append) is True
    assert sleeps == [0.5, 0.5]
    cur.fetchone.side_effect = [(False,)] * 10
    assert w.wait_lock_job(conn, 1, wait_s=1, poll_s=0.5, sleep=lambda s: None) is False


class _Args:
    target_db = w.TEST_DATABASE
    confirm_production = False








def test_label_gaps_gives_invalid_minutes_their_own_reason():
    gaps = [(T0_MS, T0_MS + 5 * M)]
    assert w.label_gaps(gaps, {T0_MS + M}) == [
        (T0_MS, T0_MS + M, w.GAP_REASON_NO_CANDLES),
        (T0_MS + M, T0_MS + 2 * M, w.GAP_REASON_INVALID),
        (T0_MS + 2 * M, T0_MS + 5 * M, w.GAP_REASON_NO_CANDLES),
    ]
    assert w.label_gaps(gaps, set()) == [(T0_MS, T0_MS + 5 * M, w.GAP_REASON_NO_CANDLES)]


def test_write_window_refuses_rejected_minute_that_also_has_a_candle():
    from collectors.binance_spot_public import RejectedKline
    conn = conn_on(w.TEST_DATABASE)
    conn.autocommit = True
    with pytest.raises(ValueError, match="Rejected rows"):
        w.write_window(conn, target_db=w.TEST_DATABASE, confirm_production=False,
                       symbol="BTCUSDC", candles=[candle(0)], start_ms=T0_MS,
                       end_ms=T0_MS + 2 * M, now=NOW,
                       rejected=[RejectedKline(T0_MS, "bad", [])])
    conn.transaction.assert_not_called()


def test_grid_windows_cut_at_fixed_points_regardless_of_start():
    g = w.GRID_MS
    assert w.grid_windows([(g - 5 * M, g + 3 * M)]) == [(g - 5 * M, g), (g, g + 3 * M)]
    # the same hole planned from two different run starts gets identical pieces
    hole = (7 * g + 10 * M, 9 * g + 7 * M)
    pieces = w.grid_windows([hole])
    assert pieces == [(7 * g + 10 * M, 8 * g), (8 * g, 9 * g), (9 * g, 9 * g + 7 * M)]
    assert all(b - a <= g for a, b in pieces)
    with pytest.raises(ValueError):
        w.grid_windows([(1, M)])


def test_fill_job_key_is_separate_and_only_usdt_substitution_is_accepted():
    assert w.job_key("BTCUSDC", fill=True) == "binance:spot_candles:btcusdc:1m:usdt-fill"
    conn = conn_on(w.TEST_DATABASE)
    conn.autocommit = True
    with pytest.raises(ValueError, match="Unsupported substitute"):
        w.write_window(conn, target_db=w.TEST_DATABASE, confirm_production=False,
                       symbol="BTCUSDC", candles=[], start_ms=T0_MS, end_ms=T0_MS + M,
                       now=NOW, substituted_from="BUSD")
    conn.transaction.assert_not_called()


