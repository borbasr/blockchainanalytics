"""PHASE 3: every indicator and age band equals a brute-force per-output calculation."""
import csv
import json
import random
from datetime import UTC, date, datetime
from decimal import Decimal as D

import pytest

from blockchain.bitcoin import onchain as oc
from blockchain.bitcoin import parquet_export as pe
from blockchain.bitcoin import utxo
from tests.test_bitcoin_utxo import Chain

pytest.importorskip("duckdb")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402

N = 60
T0 = int(datetime(2015, 3, 1, 5, tzinfo=UTC).timestamp())
FIRST_PRICED = date(2015, 3, 3)     # blocks before it cost 0
MINUTE_FROM = date(2015, 3, 9)      # daily price before, minute price from here
Q8 = D("0.00000001")


def _day(e: int) -> int:
    return e // 86400


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("onchain")
    rnd = random.Random(11)
    chain = Chain(N, seed=4)
    for a in range(0, N, 10):
        pe.export_range(chain, tmp / "n", a, a + 10)
    # spread the blocks over ~17 days (7 h apart, some out of order by a few minutes)
    times = [T0 + h * 7 * 3600 + rnd.randint(-900, 900) for h in range(N)]
    # one block pair across midnight with clocks the wrong way round: block h is dated just
    # after midnight, the next block (which spends one of h's outputs) just before it
    h = next(k[0] for k, v in sorted(chain.expected.items())
             if v[2] is None and v[1] and v[1][0] == k[0] + 1 and 20 <= k[0] < 40)
    midnight = (times[h] // 86400 + 1) * 86400
    times[h], times[h + 1] = midnight + 300, midnight - 300
    assert all(a < b for a, b in zip(times[:h + 1], times[h + 2:], strict=False))
    for f in sorted((tmp / "n" / "blocks").glob("*.parquet")):
        t = pq.read_table(f)
        hs = t.column("height").to_pylist()
        col = pa.array([datetime.fromtimestamp(times[h], UTC) for h in hs],
                       pa.timestamp("s", tz="UTC"))
        pq.write_table(t.set_column(t.schema.get_field_index("time"), "time", col), f)
    utxo.build(tmp / "n", tmp / "u", buckets=16, chunk_ranges=2, bucket_group=4, era_ranges=2,
               memory_limit="1GB", threads=2, log=lambda m: None)
    # prices: daily CSV until MINUTE_FROM, minutes afterwards – but not for the last 3 blocks
    daily = {}
    d = FIRST_PRICED.toordinal()
    while d < MINUTE_FROM.toordinal():
        daily[date.fromordinal(d)] = D(rnd.randint(20000, 30000)) / 100 + D("0.000000004")
        d += 1
    csv_path = tmp / "daily.csv"
    with open(csv_path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["day", "price_usd", "n_sources"])
        for k, v in daily.items():
            w.writerow([k.isoformat(), format(v, "f"), 1])
    m0 = int(datetime(MINUTE_FROM.year, MINUTE_FROM.month, MINUTE_FROM.day, tzinfo=UTC).timestamp())
    m1 = times[N - 3] // 60 * 60  # the reference ends before block N-3
    minutes = {e: D(rnd.randint(2500000, 3500000)) / 10000 for e in range(m0, m1, 60)}
    mdir = tmp / "minute" / "2015" / "03"
    mdir.mkdir(parents=True)
    pq.write_table(pa.table({
        "minute": pa.array([datetime.fromtimestamp(e, UTC) for e in minutes],
                           pa.timestamp("s", tz="UTC")),
        "price": pa.array(list(minutes.values()), pa.decimal128(20, 8))}),
        mdir / "reference.parquet")
    done = oc.build(tmp / "n", tmp / "u", tmp / "o", daily_csvs=[csv_path],
                    minute_root=tmp / "minute", first_priced=FIRST_PRICED,
                    minute_from=MINUTE_FROM, memory_limit="1GB", threads=2, log=lambda m: None)

    def price_e8(h):
        e = times[h]
        day = datetime.fromtimestamp(e, UTC).date()
        if day < FIRST_PRICED:
            return 0
        p = daily.get(day) if day < MINUTE_FROM else minutes.get(e // 60 * 60)
        return None if p is None else int((p * 10**8).quantize(D(1), rounding="ROUND_HALF_UP"))

    return {"tmp": tmp, "chain": chain, "times": times, "daily": daily, "minutes": minutes,
            "done": done, "p": price_e8}


def _brute(world, step, first_b=None):
    chain, times, p = world["chain"], world["times"], world["p"]
    outs = [(k, v) for k, v in chain.expected.items() if v[2] is None]
    unpriced = [h for h in range(N) if p(h) is None]
    first_bad_b = times[unpriced[0]] // step if unpriced else None
    last_b = max(times) // step
    b = min(times) // step if first_b is None else first_b
    rows = {}
    while b <= last_b:
        valid = first_bad_b is None or b < first_bad_b
        created = [(k, v) for k, v in outs if times[k[0]] // step <= b]
        spent_to = [(k, v) for k, v in outs if v[1] and times[v[1][0]] // step <= b]
        spent_in = [(k, v) for k, v in spent_to if times[v[1][0]] // step == b]
        supply = sum(v[0] for _, v in created) - sum(v[0] for _, v in spent_to)
        row = {"supply": supply, "spent": sum(v[0] for _, v in spent_in)}
        if valid:
            rc = sum(v[0] * p(k[0]) for k, v in created) - sum(v[0] * p(k[0]) for k, v in spent_to)
            row["rc"] = (D(rc) / 10**16).quantize(Q8)
            cost = sum(v[0] * p(k[0]) for k, v in spent_in)
            value = sum(v[0] * p(v[1][0]) for k, v in spent_in)
            row["sopr"] = float(D(value) / D(cost)) if cost else None
            row["profit"] = (D(sum(v[0] * max(0, p(v[1][0]) - p(k[0])) for k, v in spent_in))
                             / 10**16).quantize(Q8)
            row["loss"] = (D(sum(v[0] * max(0, p(k[0]) - p(v[1][0])) for k, v in spent_in))
                           / 10**16).quantize(Q8)
            old = [(k, v) for k, v in spent_in if times[v[1][0]] - times[k[0]] >= 3600]
            acost = sum(v[0] * p(k[0]) for k, v in old)
            row["asopr"] = float(D(sum(v[0] * p(v[1][0]) for k, v in old)) / D(acost)) \
                if acost else None
        row["cdd"] = (D(sum(v[0] * max(0, times[v[1][0]] - times[k[0]]) for k, v in spent_in))
                      / 10**8 / 86400).quantize(Q8)
        rows[b * step] = row
        b += 1
    return rows


def _read(path):
    return {int(r["bucket_start"].timestamp()): r for r in pq.read_table(path).to_pylist()}


@pytest.mark.parametrize("name, step", [("onchain_1d", 86400), ("onchain_1h", 3600)])
def test_series_equal_brute_force(world, name, step):
    first_b = None if step == 86400 else \
        (MINUTE_FROM.toordinal() - date(1970, 1, 1).toordinal()) * 24
    exp = _brute(world, step, first_b)
    got = _read(world["tmp"] / "o" / "indicators" / f"{name}.parquet")
    assert list(got) == list(exp) and len(got) > (10 if step == 86400 else 100)
    seen_sopr = 0
    for b, e in exp.items():
        g = got[b]
        assert g["supply_sats"] == e["supply"] and g["spent_sats"] == e["spent"], b
        assert g["cdd_coin_days"] == e["cdd"], b
        if "rc" in e:
            assert g["realized_cap_usd"] == e["rc"], b
            assert g["realized_profit_usd"] == e["profit"] and g["realized_loss_usd"] == e["loss"]
            for k in ("sopr", "asopr"):
                assert (g[k] is None) == (e[k] is None), (b, k)
                if e[k] is not None:
                    assert g[k] == pytest.approx(e[k], rel=1e-12)
                    seen_sopr += 1
        else:
            assert g["realized_cap_usd"] is None and g["sopr"] is None and g["mvrv"] is None
            assert "price_missing" in g["flags"]
    assert seen_sopr > 5


def test_market_metrics_flags_and_prices(world):
    got = _read(world["tmp"] / "o" / "indicators" / "onchain_1d.parquet")
    first = int(datetime(2015, 3, 3, tzinfo=UTC).timestamp())
    for b, g in got.items():
        day = datetime.fromtimestamp(b, UTC).date()
        if day < FIRST_PRICED:
            assert "pre_market" in g["flags"] and g["market_cap_usd"] is None
            assert g["realized_cap_usd"] == 0  # everything created so far cost 0
        elif day < MINUTE_FROM:
            assert "daily_price" in g["flags"]
            assert g["price_usd"] == world["daily"][day].quantize(Q8)
            assert g["market_cap_usd"] == (D(g["supply_sats"]) * g["price_usd"] / 10**8
                                           ).quantize(Q8)
            assert g["mvrv"] == pytest.approx(float(g["market_cap_usd"] / g["realized_cap_usd"]),
                                              rel=1e-9)
            assert g["nupl"] == pytest.approx(1 - 1 / g["mvrv"], rel=1e-9)
    assert got[first]["mvrv_z"] is None  # needs more than one priced day
    assert any(g["mvrv_z"] is not None for g in got.values())


def test_age_bands_equal_brute_force(world):
    chain, times = world["chain"], world["times"]
    p = world["p"]
    rows = pq.read_table(world["tmp"] / "o" / "indicators" / "age_bands_1d.parquet").to_pylist()
    got = {(int(r["day"].timestamp()) // 86400, r["band"]): r for r in rows}
    days = sorted({k[0] for k in got})
    assert days == list(range(min(_day(t) for t in times), max(_day(t) for t in times) + 1))
    checked = 0
    for t in days:
        exp: dict = {}
        for k, v in chain.expected.items():
            if v[2] is not None:
                continue
            # +1 from its creation day, -1 from its spend day (which can be the earlier one)
            sign = (_day(times[k[0]]) <= t) - bool(v[1] and _day(times[v[1][0]]) <= t)
            if not sign:
                continue
            age = t - _day(times[k[0]])
            band = next(n for n, lo, hi in oc.AGE_BANDS if hi is None or age < hi)
            for b in (band, "sth" if age < oc.STH_DAYS else "lth"):
                e = exp.setdefault(b, [0, 0])
                e[0] += sign * v[0]
                e[1] += sign * v[0] * (p(k[0]) or 0)
        for band, (sats, cost) in exp.items():
            assert got[(t, band)]["supply_sats"] == sats, (t, band)
            if got[(t, band)]["realized_cap_usd"] is not None:
                assert got[(t, band)]["realized_cap_usd"] == (D(cost) / 10**16).quantize(Q8)
                checked += 1
        assert sum(r["supply_sats"] for (d, b), r in got.items()
                   if d == t and b not in ("sth", "lth")) == sum(
            v[0] for b, v in exp.items() if b not in ("sth", "lth"))
    assert checked > 20 and {"lt_1d", "1d_1w", "1w_1m", "sth"} <= {k[1] for k in got}


def test_checks_and_direct_realized_cap(world):
    done = world["done"]
    assert all(done["checks"].values()), done["checks"]
    assert done["prices"]["unpriced_blocks"] == 3
    assert all(v["equal"] for v in done["realized_cap_direct"].values())
    assert json.loads((world["tmp"] / "o" / "indicators" / "_done.json").read_text()
                      )["method_version"] == "onchain-core/1"


def test_missing_daily_price_is_an_error(world, tmp_path):
    bad = tmp_path / "daily.csv"
    lines = (world["tmp"] / "daily.csv").read_text().splitlines()
    bad.write_text("\n".join(lines[:3] + lines[4:]) + "\n")
    with pytest.raises(oc.OnchainError, match="no daily price"):
        oc.build(world["tmp"] / "n", world["tmp"] / "u", tmp_path / "o", daily_csvs=[bad],
                 minute_root=world["tmp"] / "minute", first_priced=FIRST_PRICED,
                 minute_from=MINUTE_FROM, memory_limit="1GB", threads=2, log=lambda m: None)




def test_mvrv_z_running_sums_equal_the_definition(world):
    """z = (market cap - realized cap) / population std of all market caps so far."""
    import statistics

    got = _read(world["tmp"] / "o" / "indicators" / "onchain_1d.parquet")
    caps, checked = [], 0
    for _, g in sorted(got.items()):
        if g["market_cap_usd"] is None:
            assert g["mvrv_z"] is None
            continue
        caps.append(g["market_cap_usd"])
        std = statistics.pstdev(caps) if len(caps) > 1 else 0
        if not std:
            assert g["mvrv_z"] is None
            continue
        exp = float((g["market_cap_usd"] - g["realized_cap_usd"]) / std)
        assert g["mvrv_z"] == pytest.approx(exp, rel=1e-6, abs=1e-9)
        checked += 1
    assert checked > 5


def test_direct_check_resumes_from_saved_partial_sums(world):
    from blockchain.bitcoin import onchain

    out, state = world["tmp"] / "o", world["tmp"] / "o" / "direct_check.json"
    saved = json.loads(state.read_text())
    heights = saved["heights"]
    args = ("1GB", 2, out / "duckdb_tmp")
    utxo = next(p.parent for p in world["tmp"].rglob("utxo_lifecycle"))
    lines: list[str] = []
    again = onchain.check_realized_cap_direct(utxo, out, args, heights, log=lines.append)
    assert again == world["done"]["realized_cap_direct"] and lines  # nothing re-read, same sums
    state.unlink()
    fresh = onchain.check_realized_cap_direct(utxo, out, args, heights, log=lines.append)
    assert fresh == again and json.loads(state.read_text()) == saved


def test_two_minute_roots_and_changed_prices_need_a_new_directory(world, tmp_path):
    tmp = world["tmp"]
    daily = [tmp / "daily.csv"]
    con_args = ("1GB", 2, tmp / "o" / "duckdb_tmp")
    # the same prices again: accepted (this is what a resumed run does)
    oc.build_block_prices(tmp / "n", tmp / "o", con_args, daily, tmp / "minute", FIRST_PRICED,
                          MINUTE_FROM)
    # a second root with the minutes the first one lacks (the last 3 blocks): prices change
    start = world["times"][N - 3] // 60 * 60
    extra = tmp_path / "live" / "2015" / "03"
    extra.mkdir(parents=True)
    ms = list(range(start, max(world["times"]) + 60, 60))
    pq.write_table(pa.table({
        "minute": pa.array([datetime.fromtimestamp(e, UTC) for e in ms],
                           pa.timestamp("s", tz="UTC")),
        "price": pa.array([D("300.5")] * len(ms), pa.decimal128(20, 8))}),
        extra / "reference.parquet")
    roots = [tmp / "minute", tmp_path / "live"]
    with pytest.raises(oc.OnchainError, match="new output directory"):
        oc.build_block_prices(tmp / "n", tmp / "o", con_args, daily, roots, FIRST_PRICED,
                              MINUTE_FROM)
    (tmp_path / "o2").mkdir()
    (tmp_path / "o3").mkdir()
    px = oc.build_block_prices(tmp / "n", tmp_path / "o2", ("1GB", 2, tmp_path / "t"), daily,
                               roots, FIRST_PRICED, MINUTE_FROM)
    assert px["unpriced_blocks"] == 0
    with pytest.raises(oc.OnchainError, match="more than one minute reference file"):
        oc.build_block_prices(tmp / "n", tmp_path / "o3", ("1GB", 2, tmp_path / "t"), daily,
                              [tmp / "minute", tmp / "minute"], FIRST_PRICED, MINUTE_FROM)
