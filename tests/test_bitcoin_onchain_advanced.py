"""PHASE 4a: advanced indicators against independent calculations."""
import statistics
from datetime import UTC, datetime
from decimal import Decimal as D

import pytest

from blockchain.bitcoin import onchain_advanced as adv
from tests.test_bitcoin_onchain import N, world  # noqa: F401
from tests.test_bitcoin_utxo import SUBSIDY

pq = pytest.importorskip("pyarrow.parquet")
Q8 = D("0.00000001")


def _rows(world):  # noqa: F811
    t = pq.read_table(world["tmp"] / "o" / "indicators" / "onchain_advanced_1d.parquet")
    return {int(r["bucket_start"].timestamp()) // 86400: r for r in t.to_pylist()}


def test_miner_metrics_equal_the_chain(world):  # noqa: F811
    chain, times, p = world["chain"], world["times"], world["p"]
    got = _rows(world)
    unpriced_day = min(times[h] // 86400 for h in range(N) if p(h) is None)
    thermo = revenue = 0
    for day in sorted(got):
        blocks = [h for h in range(N) if times[h] // 86400 == day]
        fees = {h: sum(f for (bh, _), f in chain.fees.items() if bh == h) for h in blocks}
        g = got[day]
        assert g["issuance_sats"] == SUBSIDY * len(blocks), day
        assert g["miner_fees_sats"] == sum(fees.values())
        assert g["miner_revenue_sats"] == g["issuance_sats"] + g["miner_fees_sats"]
        if day < unpriced_day:
            issued = sum(SUBSIDY * p(h) for h in blocks)
            paid = sum(fees[h] * p(h) for h in blocks)
            thermo += issued
            revenue += issued + paid
            assert g["issuance_usd"] == (D(issued) / 10**16).quantize(Q8)
            assert g["miner_fees_usd"] == (D(paid) / 10**16).quantize(Q8)
            assert g["thermocap_usd"] == (D(thermo) / 10**16).quantize(Q8)
            assert g["miner_revenue_cum_usd"] == (D(revenue) / 10**16).quantize(Q8)
        else:
            assert g["issuance_usd"] is None and g["thermocap_usd"] is None
            assert "price_missing" in g["flags"]
        assert g["puell_multiple"] is None      # far fewer than 365 priced days
    assert thermo > 0 and len(got) > 10
    done = world["done"]
    assert done["advanced"]["method_version"] == "onchain-advanced/1"
    assert done["advanced"]["issued_sats"] == SUBSIDY * N
    for name in ("no block issues more than its subsidy",
                 "issuance adds up to the supply plus the unspendable value",
                 "every day with blocks is in the daily series"):
        assert done["checks"][name] is True


def test_holder_ratios_follow_the_core_series_and_age_bands(world):  # noqa: F811
    ind = world["tmp"] / "o" / "indicators"
    core = {int(r["bucket_start"].timestamp()) // 86400: r
            for r in pq.read_table(ind / "onchain_1d.parquet").to_pylist()}
    bands = {(int(r["day"].timestamp()) // 86400, r["band"]): r
             for r in pq.read_table(ind / "age_bands_1d.parquet").to_pylist()}
    got = _rows(world)
    assert sorted(got) == sorted(core)
    cdd = created = D(0)
    seen = {"thermo": 0, "sth": 0, "pl": 0, "rhodl": 0}
    for day in sorted(got):
        g, c = got[day], core[day]
        cdd += c["cdd_coin_days"]
        created += D(c["supply_sats"]) / 10**8
        assert g["liveliness"] == pytest.approx(float(cdd / created), rel=1e-12)
        assert 0 <= g["liveliness"] <= 1
        if g["thermocap_ratio"] is not None:
            assert g["thermocap_ratio"] == pytest.approx(
                float(c["market_cap_usd"] / g["thermocap_usd"]), rel=1e-9)
            seen["thermo"] += 1
        sth = bands.get((day, "sth"))
        if c["price_usd"] is not None and sth and sth["realized_price_usd"]:
            assert g["sth_mvrv"] == pytest.approx(
                float(c["price_usd"] / sth["realized_price_usd"]), rel=1e-12)
            seen["sth"] += 1
        if c["realized_profit_usd"] is not None:
            assert g["net_realized_pl_usd"] == c["realized_profit_usd"] - c["realized_loss_usd"]
            seen["pl"] += 1
        young, old = bands.get((day, "1d_1w")), bands.get((day, "1y_2y"))
        if young and old and old["realized_cap_usd"]:
            seen["rhodl"] += 1                  # the short test chain has no 1y-2y band
        else:
            assert g["rhodl_ratio"] is None
    assert seen["thermo"] > 5 and seen["sth"] > 5 and seen["pl"] > 5


def _core(n, price=lambda i: D(100 + i), cdd=lambda i: D(10 * (i % 7)), supply=10**10):
    day0 = int(datetime(2020, 1, 1, tzinfo=UTC).timestamp())
    return [{"bucket_start": datetime.fromtimestamp(day0 + i * 86400, UTC),
             "price_usd": price(i), "supply_sats": supply + i * 10**8, "flags": [],
             "market_cap_usd": None if price(i) is None else price(i) * (supply + i * 10**8)
             / 10**8,
             "cdd_coin_days": cdd(i), "realized_profit_usd": D(3), "realized_loss_usd": D(2)}
            for i in range(n)], day0 // 86400


def test_windows_puell_and_reserve_risk(monkeypatch):
    monkeypatch.setattr(adv, "PUELL_DAYS", 4)
    monkeypatch.setattr(adv, "VOCDD_DAYS", 3)
    core, d0 = _core(12)
    miner = {d0 + i: (10**8 * (i + 1), 5, 10**8 * (i + 1) * 10**8 * (100 + i), 0, 0)
             for i in range(12)}
    rows = adv.advanced_rows(core, {}, miner)
    issued = [(i + 1) * (100 + i) for i in range(12)]            # USD per day
    bank = D(0)
    for i, r in enumerate(rows):
        if i < 3:
            assert r["puell_multiple"] is None and "window_incomplete" in r["flags"]
        else:
            assert r["puell_multiple"] == pytest.approx(issued[i] / statistics.mean(
                issued[i - 3:i + 1]), rel=1e-12)
        if i < 2:
            assert r["reserve_risk"] is None and r["hodl_bank_usd"] is None
        else:
            vocdd = [float(D(100 + k) * D(10 * (k % 7)) / (D(10**10 + k * 10**8) / 10**8))
                     for k in range(i - 2, i + 1)]
            bank += D(100 + i) - D(str(statistics.median(vocdd)))
            assert float(r["hodl_bank_usd"]) == pytest.approx(float(bank), rel=1e-9)
            assert r["reserve_risk"] == pytest.approx(float(D(100 + i) / bank), rel=1e-9)
        assert r["realized_pl_ratio"] == 1.5 and r["net_realized_pl_usd"] == D(1)
        assert r["fee_share"] == pytest.approx(5 / (10**8 * (i + 1) + 5))
    assert "window_incomplete" not in rows[-1]["flags"]


def test_rhodl_and_unpriced_days():
    core, d0 = _core(4, price=lambda i: None if i == 2 else D(100))
    core[2]["flags"] = ["price_missing"]
    bands = {d0 + 1: {"1d_1w": {"rcap": D(30), "rprice": D(90)},
                      "1y_2y": {"rcap": D(120), "rprice": D(40)},
                      "sth": {"rcap": D(1), "rprice": D(80)},
                      "lth": {"rcap": D(1), "rprice": D(50)}}}
    miner = {d0 + i: (10**8, 0, 10**18, 0, 1 if i == 2 else 0) for i in range(4)}
    rows = adv.advanced_rows(core, bands, miner)
    assert rows[1]["rhodl_ratio_raw"] == 0.25
    assert rows[1]["rhodl_ratio"] == pytest.approx(0.25 * (d0 + 1 - adv.GENESIS_DAY))
    assert rows[1]["sth_mvrv"] == 1.25 and rows[1]["lth_mvrv"] == 2.0
    assert rows[0]["rhodl_ratio"] is None and rows[0]["sth_mvrv"] is None
    assert rows[1]["thermocap_usd"] == D(200)
    # from the first day with an unpriced block every USD value is NULL and flagged, never 0
    for r in rows[2:]:
        assert r["issuance_usd"] is None and r["thermocap_usd"] is None
        assert r["puell_multiple"] is None and "price_missing" in r["flags"]
        assert r["issuance_sats"] == 10**8


# ---------------------------------------------------------------------------- PHASE 4b
def _ext(world):  # noqa: F811
    t = pq.read_table(world["tmp"] / "o" / "indicators" / "onchain_extended_1d.parquet")
    return {int(r["bucket_start"].timestamp()) // 86400: r for r in t.to_pylist()}


def test_sth_lth_sopr_equal_a_per_output_calculation(world):  # noqa: F811
    from blockchain.bitcoin.onchain import STH_DAYS

    chain, times, p = world["chain"], world["times"], world["p"]
    got = _ext(world)
    unpriced_day = min(times[h] // 86400 for h in range(N) if p(h) is None)
    seen = 0
    for day, g in sorted(got.items()):
        value = {True: 0, False: 0}
        cost = {True: 0, False: 0}
        for k, v in chain.expected.items():
            if v[2] is None and v[1] and times[v[1][0]] // 86400 == day and day < unpriced_day:
                young = day - times[k[0]] // 86400 < STH_DAYS
                value[young] += v[0] * p(v[1][0])
                cost[young] += v[0] * p(k[0])
        if day >= unpriced_day:
            assert g["sth_sopr"] is None and g["lth_sopr"] is None
            continue
        assert g["lth_sopr"] is None          # the test chain is far shorter than 155 days
        if cost[True]:
            assert g["sth_sopr"] == pytest.approx(value[True] / cost[True], rel=1e-12)
            seen += 1
        else:
            assert g["sth_sopr"] is None
    assert seen > 5


def test_hash_rate_and_difficulty_follow_the_block_targets(world):  # noqa: F811
    from blockchain.bitcoin.onchain_extras import block_work

    assert block_work(0x1D00FFFF) == (1 << 256) // ((0xFFFF << 208) + 1)   # difficulty 1
    assert block_work(0x1B0404CB) // block_work(0x1D00FFFF) == 16307        # block 100 000
    with pytest.raises(Exception, match="invalid compact target"):
        block_work(0x1D800000)
    got, times = _ext(world), world["times"]
    for day, g in got.items():
        n = sum(1 for t in times if t // 86400 == day)
        assert g["hashrate_hs"] == n * block_work(0x1D00FFFF) // 86400
        assert g["difficulty"] == (1.0 if n else None)
    assert world["done"]["extended"]["method_version"] == "onchain-extended/1"
    assert world["done"]["checks"]["hash work exists for every day with blocks"] is True


def test_price_models_follow_their_definitions(world):  # noqa: F811
    ind = world["tmp"] / "o" / "indicators"
    core = pq.read_table(ind / "onchain_1d.parquet").to_pylist()
    advanced = _rows(world)
    got = _ext(world)
    cap_sum = vdd = D(0)
    seen = 0
    for c in core:
        day = int(c["bucket_start"].timestamp()) // 86400
        g, a = got[day], advanced[day]
        if c["price_usd"] is None or "price_missing" in a["flags"]:
            assert g["average_cap_usd"] is None and g["cvdd_usd"] is None
            assert g["true_market_mean_usd"] is None and g["aviv_ratio"] is None
            continue
        age = day - adv.GENESIS_DAY + 1
        supply = D(c["supply_sats"]) / 10**8
        cap_sum += c["market_cap_usd"]
        vdd += c["cdd_coin_days"] * c["price_usd"]
        assert g["average_cap_usd"] == (cap_sum / age).quantize(Q8)
        assert g["delta_cap_usd"] == c["realized_cap_usd"] - g["average_cap_usd"]
        assert g["delta_price_usd"] == (g["delta_cap_usd"] / supply).quantize(Q8)
        assert g["cvdd_usd"] == (vdd / (age * 6_000_000)).quantize(Q8)
        assert g["transfer_price_usd"] == (vdd / (age * supply)).quantize(Q8)
        assert g["balanced_price_usd"] == c["realized_price_usd"] - g["transfer_price_usd"]
        assert g["investor_cap_usd"] == c["realized_cap_usd"] - a["thermocap_usd"]
        if g["true_market_mean_usd"] is not None:
            active = D(str(a["liveliness"])) * supply
            assert g["true_market_mean_usd"] == (g["investor_cap_usd"] / active).quantize(Q8)
            assert g["aviv_ratio"] == pytest.approx(
                float(c["price_usd"] / g["true_market_mean_usd"]), rel=1e-12)
            seen += 1
    assert seen > 3


def test_extended_is_skipped_without_its_inputs(world, tmp_path):  # noqa: F811
    import shutil

    out = tmp_path / "o"
    shutil.copytree(world["tmp"] / "o", out, ignore=shutil.ignore_patterns(
        "flows", "extras", "cohort_value_1d.parquet", "onchain_extended_1d.parquet"))
    done, lines = {"checks": {}}, []
    adv.add_extended(done, out, ("1GB", 2, tmp_path / "t"), log=lines.append)
    assert "extended" not in done and "skipped" in lines[-1]
    assert not (out / "indicators" / "onchain_extended_1d.parquet").exists()
