"""Daily reference price: daily bars, averaging, flags, findings, source parsers (offline)."""
import gzip
import json
from datetime import date
from decimal import Decimal as D

import httpx
import pytest

from collectors import daily_reference as dr
from collectors import daily_sources as ds
from collectors.bitstamp_history import OBSERVED, SYNTHETIC_FLAT, HistoricalCandle

DAY0 = 1356998400  # 2013-01-01 00:00 UTC


def bar(source, d, close, minutes=None, **kw):
    c = D(str(close))
    return dr.DailyBar(source, d, c, c, c, c, D(1), minutes, **kw)


def test_daily_from_candles_ignores_fillers_and_splits_utc_days():
    cs = [HistoricalCandle(DAY0, D(10), D(11), D(9), D(10), D(1), OBSERVED),
          HistoricalCandle(DAY0 + 60, D(10), D(10), D(10), D(10), D(0), SYNTHETIC_FLAT),
          HistoricalCandle(DAY0 + 120, D(10), D(12), D(10), D(12), D(2), OBSERVED),
          HistoricalCandle(DAY0 + 86400, D(12), D(12), D(12), D(12), D(0), SYNTHETIC_FLAT),
          HistoricalCandle(DAY0 + 2 * 86400, D(13), D(13), D(13), D(13), D(1), OBSERVED)]
    bars = dr.daily_from_candles(cs, "bitstamp")
    assert [(b.day, b.open, b.high, b.low, b.close, b.base_volume, b.observed_minutes)
            for b in bars] == [
        (date(2013, 1, 1), D(10), D(12), D(9), D(12), D(3), 2),
        (date(2013, 1, 3), D(13), D(13), D(13), D(13), D(1), 1)]  # Jan 2: fillers only


def test_daily_from_trades():
    bars = dr.daily_from_trades([(DAY0 + 5, D(10), D(1)), (DAY0 + 30, D(12), D(2)),
                                 (DAY0 + 70, D(11), D(1)), (DAY0 + 86400, D(9), D(1))], "mtgox")
    assert [(b.close, b.high, b.low, b.base_volume, b.trades, b.observed_minutes)
            for b in bars] == [(D(11), D(12), D(10), D(4), 3, 2), (D(9), D(9), D(9), D(1), 1, 1)]


def test_reference_is_the_mean_of_venue_closes_with_flags():
    d1, d2, d3 = date(2014, 1, 1), date(2014, 1, 2), date(2014, 1, 3)
    ref = dr.build_reference({
        "bitstamp": [bar("bitstamp", d1, 800, 500), bar("bitstamp", d2, 810, 30)],
        "kraken": [bar("kraken", d1, 804, 400), bar("kraken", d3, 820, 300)],
        "mtgox": [bar("mtgox", d2, 900, 20)]})
    assert [(r.day, r.price, r.n_sources) for r in ref] == [
        (d1, D("802.00000000"), 2), (d2, D("855.00000000"), 2), (d3, D("820.00000000"), 1)]
    assert ref[0].flags == () and ref[2].flags == ("single_source",)
    assert set(ref[1].flags) == {"thin", "divergent"}
    with pytest.raises(ValueError, match="two bars"):
        dr.build_reference({"x": [bar("x", d1, 1), bar("x", d1, 2)]})


def test_findings_explain_divergence_and_spikes():
    d = [date(2013, 7, 1 + i) for i in range(3)]
    series = {"bitstamp": [bar("bitstamp", d[0], 90, 300), bar("bitstamp", d[1], 91, 300),
                           bar("bitstamp", d[2], 92, 300)],
              "mtgox": [bar("mtgox", d[1], 100, 300)],
              "kraken": [bar("kraken", d[0], 90, 30), bar("kraken", d[1], 140, 30),
                         bar("kraken", d[2], 91, 30)]}
    findings = dr.investigate(dr.build_reference(series), series)
    kinds = [(f.day, f.kind) for f in findings]
    assert (d[1], "divergent") in kinds and (d[1], "spike") in kinds
    div = next(f for f in findings if f.kind == "divergent")
    assert "Mt.Gox premium" in div.likely_reason and "thin trading on kraken" in div.likely_reason


def test_days_without_any_venue_get_the_mean_of_previous_and_next_day():
    ref = dr.build_reference({"b": [bar("b", date(2015, 1, 5), 270),
                                    bar("b", date(2015, 1, 9), 290)]})
    assert [(r.day.day, r.price, r.n_sources, r.flags) for r in ref] == [
        (5, D(270), 1, ("single_source",)),
        (6, D("280.00000000"), 0, ("interpolated", "gap_days_3")),
        (7, D("280.00000000"), 0, ("interpolated", "gap_days_3")),
        (8, D("280.00000000"), 0, ("interpolated", "gap_days_3")),
        (9, D(290), 1, ("single_source",))]
    s = dr.summarize(ref)
    assert s.missing_days == [] and s.interpolated == [date(2015, 1, d) for d in (6, 7, 8)]


def test_kraken_daily_parser_and_format_guard(tmp_path):
    p = tmp_path / "XBTUSD_1440.csv"
    p.write_text(f"{DAY0},13.5,14,13,13.8,100.5,42\n{DAY0 + 86400},13.8,14,13.7,13.9,50,7\n",
                 encoding="utf-8")
    bars = ds.parse_kraken_daily(p)
    assert [(b.day, b.close, b.trades) for b in bars] == [
        (date(2013, 1, 1), D("13.8"), 42), (date(2013, 1, 2), D("13.9"), 7)]
    p.write_text(f"{DAY0},13.5,14,13,13.8,13.6,100.5,42\n", encoding="utf-8")
    with pytest.raises(ValueError, match="expected 7 columns"):
        ds.parse_kraken_daily(p)
    p.write_text(f"{DAY0 + 60},1,1,1,1,1,1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="UTC day start"):
        ds.parse_kraken_daily(p)
    p.write_text(f"{DAY0},1,0.5,1,1,1,1\n", encoding="utf-8")
    with pytest.raises(ValueError, match="inconsistent OHLC"):
        ds.parse_kraken_daily(p)


def test_coinbase_pages_merge_identical_overlaps_and_refuse_conflicts(tmp_path):
    a = tmp_path / "a.json"
    b = tmp_path / "b.json"
    a.write_text(json.dumps([[DAY0 + 86400, 9, 11, 10, 10.5, 3], [DAY0, 9, 10, 9.5, 9.8, 2]]))
    b.write_text(json.dumps([[DAY0 + 86400, 9, 11, 10, 10.5, 3]]))
    bars = ds.parse_coinbase_pages([a, b])
    assert [(b.day, b.open, b.close) for b in bars] == [
        (date(2013, 1, 1), D("9.5"), D("9.8")), (date(2013, 1, 2), D("10"), D("10.5"))]
    b.write_text(json.dumps([[DAY0 + 86400, 9, 11, 10, 10.6, 3]]))
    with pytest.raises(ValueError, match="conflicting"):
        ds.parse_coinbase_pages([a, b])


def test_trade_dump_parser(tmp_path):
    p = tmp_path / "mtgoxUSD.csv.gz"
    with gzip.open(p, "wt") as fh:
        fh.write(f"{DAY0 + 10},13.1,1.5\n{DAY0 + 20},13.3,0.5\n")
    (b,) = ds.parse_trade_dump(p, "mtgox")
    assert (b.open, b.close, b.base_volume, b.trades) == (D("13.1"), D("13.3"), D(2), 2)
    with gzip.open(p, "wt") as fh:
        fh.write(f"{DAY0 + 20},13.1,1.5\n{DAY0 + 10},13.3,0.5\n")
    with pytest.raises(ValueError, match="time order"):
        ds.parse_trade_dump(p, "mtgox")


def test_coinbase_fetcher_pages_and_saves(tmp_path):
    calls = []

    def handler(request):
        calls.append(dict(request.url.params))
        return httpx.Response(200, json=[[DAY0, 1, 2, 1, 2, 1]])
    client = httpx.Client(transport=httpx.MockTransport(handler))
    paths = ds.fetch_coinbase_daily(tmp_path, date(2015, 1, 1), date(2016, 1, 1), client=client,
                                    sleep=lambda s: None)
    assert len(paths) == 2 and all(p.exists() for p in paths)
    assert calls[0]["granularity"] == "86400" and calls[0]["start"].startswith("2015-01-01")




def test_reviews_exclude_stale_close_or_keep_premium(tmp_path):
    d = date(2017, 9, 4)
    series = {"bitstamp": [bar("bitstamp", d, 4277, 1440)],
              "coinbase": [bar("coinbase", d, 4498.25, 1440)]}
    f = tmp_path / "r.csv"
    f.write_text("day,source,action,flag,reason,decided_at\n"
                 "2017-09-04,coinbase,exclude,excluded_stale_close,data gap,2026-10-29\n")
    (r,) = dr.build_reference(series, dr.load_reviews(f))
    assert r.price == D("4277.00000000") and r.sources == {"bitstamp": D(4277)}
    assert "excluded_stale_close" in r.flags
    f.write_text("day,source,action,flag,reason,decided_at\n"
                 "2017-09-04,coinbase,keep,reviewed_premium,premium,2026-10-29\n")
    ref = dr.build_reference(series, dr.load_reviews(f))
    assert ref[0].price == D("4387.62500000")
    assert {"divergent", "reviewed_premium"} <= set(ref[0].flags)
    assert dr.investigate(ref, series) == []
    f.write_text("day,source,action,flag,reason,decided_at\n2017-09-04,coinbase,drop,x,y,z\n")
    with pytest.raises(ValueError, match="bad review"):
        dr.load_reviews(f)








def test_stale_close_is_auto_excluded_only_on_divergent_days_with_a_fresh_venue():
    d = date(2014, 9, 2)
    end = 1409702400  # 2014-09-03 00:00 UTC

    def b(src, close, last, minutes):
        c = D(str(close))
        return dr.DailyBar(src, d, c, c, c, c, D(1), minutes, None, last)

    fresh_bs = b("bitstamp", 474.5, end - 30, 900)
    stale_kr = b("kraken", 524.77, end - 15 * 3600, 1)
    (r,) = dr.build_reference({"bitstamp": [fresh_bs], "kraken": [stale_kr]})
    assert r.price == D("474.50000000") and r.sources == {"bitstamp": D("474.5")}
    assert "auto_excluded_stale_close:kraken" in r.flags and "divergent" not in r.flags
    # no venue known to be fresh -> nothing is excluded, the day stays divergent
    (r,) = dr.build_reference({"bitstamp": [b("bitstamp", 474.5, None, 900)],
                               "kraken": [stale_kr]})
    assert r.n_sources == 2 and "divergent" in r.flags
    # close agreement -> a stale venue is kept (rule only applies to divergent days)
    near = b("kraken", 476, end - 45000, 1)
    (r,) = dr.build_reference({"bitstamp": [fresh_bs], "kraken": [near]})
    assert r.n_sources == 2 and not any(f.startswith("auto_") for f in r.flags)


def test_findings_show_last_trade_time_and_minutes():
    d = date(2013, 11, 19)
    end = 1384905600
    series = {"bitstamp": [dr.DailyBar("bitstamp", d, D(1), D(600), D(1), D(536), D(1), 1400,
                                       None, end - 20)],
              "kraken": [dr.DailyBar("kraken", d, D(1), D(600), D(1), D(587), D(1), 300, None,
                                     end - 100)]}
    (f,) = dr.investigate(dr.build_reference(series), series)
    assert "bitstamp 536 (last 23:59, 1400 min)" in f.detail
    assert "kraken 587 (last 23:58" in f.detail
