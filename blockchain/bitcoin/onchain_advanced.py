"""PHASE 4a: advanced on-chain indicators (method `onchain-advanced/1`), daily. Files only.

Derived from what PHASE 3 already produces in an output directory (batch or follower view):
`block_flows.parquet`, `indicators/onchain_1d.parquet`, `indicators/age_bands_1d.parquet`.
Output: `indicators/onchain_advanced_1d.parquet`, one row per UTC day of onchain_1d.
Plan and sources of the definitions: docs/blockchain/PHASE4_PLAN.md.

A value of day t uses days <= t only (running sums, trailing windows), so a final day never
changes. USD amounts are exact (integer satoshi x price_e8, as in onchain.py); ratios are floats.
NULL where a price or a full window is missing – never 0 as a placeholder.

Definitions
  issuance      = coinbase value - fees = created + unspendable - spent of the day's blocks
                  (outputs = created + unspendable; non-coinbase outputs = spent - fees)
  miner revenue = issuance + fees; each block valued at its own price
  Puell         = day's issuance USD / mean issuance USD of the last 365 priced days (incl. it)
  Thermocap     = cumulative issuance USD; cumulative miner revenue is stored next to it
  RHODL         = realized cap of the 1d-1w band / realized cap of the 1y-2y band (raw), and
                  x market age in days since the genesis block
  Liveliness    = cumulative coin-days destroyed / cumulative coin-days created (supply x 1 day)
  Reserve Risk  = price / HODL bank; HODL bank = running sum of (price - median VOCDD of the last
                  30 priced days); VOCDD = price x coin-days destroyed / supply
"""
from __future__ import annotations

import os
from collections import deque
from datetime import date
from decimal import Decimal
from pathlib import Path

from blockchain.bitcoin.onchain import E16, EPOCH, Q8, OnchainError
from blockchain.bitcoin.scripts_dataset import _duck

METHOD_VERSION = "onchain-advanced/1"
PUELL_DAYS = 365
VOCDD_DAYS = 30
GENESIS_DAY = (date(2009, 1, 3) - EPOCH).days
SATS = Decimal(10) ** 8
USD_COLUMNS = ("issuance_usd", "miner_fees_usd", "miner_revenue_usd", "thermocap_usd",
               "miner_revenue_cum_usd", "hodl_bank_usd", "net_realized_pl_usd")
INT_COLUMNS = ("issuance_sats", "miner_fees_sats", "miner_revenue_sats")
FLOAT_COLUMNS = ("fee_share", "puell_multiple", "thermocap_ratio", "rhodl_ratio_raw",
                 "rhodl_ratio", "sth_mvrv", "lth_mvrv", "liveliness", "reserve_risk",
                 "realized_pl_ratio")
COLUMNS = (*INT_COLUMNS, *USD_COLUMNS, *FLOAT_COLUMNS, "flags")


def _usd(e16: int) -> Decimal:
    return (Decimal(e16) / E16).quantize(Q8)


def _median(values) -> Decimal:
    v = sorted(values)
    n = len(v)
    return v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2


def _ratio(a, b) -> float | None:
    return float(Decimal(a) / Decimal(b)) if a is not None and b else None


def miner_days(out: Path, con_args) -> tuple[dict[int, tuple], int, int]:
    """day_n -> (issuance_sats, fees_sats, issuance_e16, fees_e16, unpriced blocks); plus the
    number of blocks that issue more than their subsidy and the total unspendable value."""
    con = _duck(*con_args)
    flows = f"read_parquet('{out / 'block_flows.parquet'}')"
    issued = "(created_sats::HUGEINT + unspendable_sats - spent_sats)"
    rows = con.execute(f"""
        SELECT day_n, sum({issued})::HUGEINT, sum(fees_sats)::HUGEINT,
               sum({issued} * price_e8)::HUGEINT, sum(fees_sats::HUGEINT * price_e8)::HUGEINT,
               count(*) FILTER (WHERE price_e8 IS NULL)
        FROM {flows} GROUP BY 1""").fetchall()
    over, unspendable = con.execute(f"""
        SELECT count(*) FILTER (WHERE {issued} > (5000000000::BIGINT >> (height // 210000))),
               sum(unspendable_sats)::HUGEINT FROM {flows}""").fetchone()
    con.close()
    days = {int(d): (int(i), int(f), None if ie is None else int(ie),
                     None if fe is None else int(fe), int(u)) for d, i, f, ie, fe, u in rows}
    return days, int(over), int(unspendable)


def advanced_rows(core: list[dict], bands: dict[int, dict[str, dict]],
                  miner: dict[int, tuple]) -> list[dict]:
    """One row per day of the core series (`core` in time order)."""
    out = []
    valid = True                      # False from the first day with an unpriced block
    thermo = revenue_cum = 0          # USD x 1e16
    issuance_window: deque = deque(maxlen=PUELL_DAYS)     # issuance_e16 of priced days
    vocdd_window: deque = deque(maxlen=VOCDD_DAYS)
    cdd_cum = created_cum = Decimal(0)                    # coin-days
    hodl_bank = Decimal(0)
    for r in core:
        day_n = int(r["bucket_start"].timestamp()) // 86400
        issuance, fees, issuance_e16, fees_e16, unpriced = miner.get(day_n, (0, 0, 0, 0, 0))
        if unpriced:
            valid = False
        price = r["price_usd"]
        flags = [f for f in r["flags"] if f in ("pre_market", "price_missing", "no_blocks")]
        if not valid and "price_missing" not in flags:
            flags.append("price_missing")
        row = dict.fromkeys(COLUMNS)
        row.update({"bucket_start": r["bucket_start"], "issuance_sats": issuance,
                    "miner_fees_sats": fees, "miner_revenue_sats": issuance + fees,
                    "fee_share": _ratio(fees, issuance + fees)})
        if valid:
            thermo += issuance_e16
            revenue_cum += issuance_e16 + fees_e16
            row.update({"issuance_usd": _usd(issuance_e16), "miner_fees_usd": _usd(fees_e16),
                        "miner_revenue_usd": _usd(issuance_e16 + fees_e16),
                        "thermocap_usd": _usd(thermo),
                        "miner_revenue_cum_usd": _usd(revenue_cum)})
            if r["market_cap_usd"] is not None and thermo > 0:
                row["thermocap_ratio"] = float(r["market_cap_usd"] * E16 / thermo)
        incomplete = False
        if valid and price is not None:
            issuance_window.append(issuance_e16)
            mean = sum(issuance_window) / Decimal(len(issuance_window))
            if len(issuance_window) == PUELL_DAYS and mean > 0:
                row["puell_multiple"] = float(Decimal(issuance_e16) / mean)
            else:
                incomplete = True
        supply_btc = Decimal(r["supply_sats"]) / SATS
        cdd_cum += r["cdd_coin_days"]
        created_cum += supply_btc
        row["liveliness"] = _ratio(cdd_cum, created_cum)
        if valid and price is not None and supply_btc > 0:
            vocdd_window.append(price * r["cdd_coin_days"] / supply_btc)
            if len(vocdd_window) == VOCDD_DAYS:
                hodl_bank += price - _median(vocdd_window)
                row["hodl_bank_usd"] = hodl_bank.quantize(Q8)
                if hodl_bank > 0:
                    row["reserve_risk"] = float(price / hodl_bank)
            else:
                incomplete = True
        b = bands.get(day_n, {})
        young, old = b.get("1d_1w", {}).get("rcap"), b.get("1y_2y", {}).get("rcap")
        if young is not None and old:
            row["rhodl_ratio_raw"] = float(young / old)
            row["rhodl_ratio"] = row["rhodl_ratio_raw"] * (day_n - GENESIS_DAY)
        if price is not None:
            for name, band in (("sth_mvrv", "sth"), ("lth_mvrv", "lth")):
                row[name] = _ratio(price, b.get(band, {}).get("rprice"))
        profit, loss = r["realized_profit_usd"], r["realized_loss_usd"]
        if profit is not None and loss is not None:
            row["net_realized_pl_usd"] = profit - loss
            row["realized_pl_ratio"] = _ratio(profit, loss)
        if incomplete:
            flags.append("window_incomplete")
        row["flags"] = flags
        out.append(row)
    return out


def _write(rows: list[dict], path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    types = {"bucket_start": pa.timestamp("s", tz="UTC"), "flags": pa.list_(pa.string()),
             **dict.fromkeys(INT_COLUMNS, pa.int64()),
             **dict.fromkeys(USD_COLUMNS, pa.decimal128(38, 8)),
             **dict.fromkeys(FLOAT_COLUMNS, pa.float64())}
    cols = {name: pa.array([r[name] for r in rows], types[name])
            for name in ("bucket_start", *COLUMNS)}
    cols["method_version"] = pa.array([METHOD_VERSION] * len(rows), pa.string())
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(pa.table(cols), tmp, compression="zstd")
    os.replace(tmp, path)


def build_advanced(out: Path, con_args, log=print) -> dict:
    """Write indicators/onchain_advanced_1d.parquet; returns row count and built-in checks."""
    import pyarrow.parquet as pq

    ind = out / "indicators"
    core = pq.read_table(ind / "onchain_1d.parquet").to_pylist()
    bands: dict[int, dict[str, dict]] = {}
    for r in pq.read_table(ind / "age_bands_1d.parquet").to_pylist():
        bands.setdefault(int(r["day"].timestamp()) // 86400, {})[r["band"]] = {
            "rcap": r["realized_cap_usd"], "rprice": r["realized_price_usd"]}
    miner, over_subsidy, unspendable = miner_days(out, con_args)
    rows = advanced_rows(core, bands, miner)
    if not rows:
        raise OnchainError("no daily rows to derive the advanced indicators from")
    _write(rows, ind / "onchain_advanced_1d.parquet")
    issued = sum(r["issuance_sats"] for r in rows)
    checks = {
        "no block issues more than its subsidy": over_subsidy == 0,
        "issuance adds up to the supply plus the unspendable value":
            issued == core[-1]["supply_sats"] + unspendable,
        "every day with blocks is in the daily series":
            set(miner) <= {int(r["bucket_start"].timestamp()) // 86400 for r in rows},
    }
    log(f"advanced indicators: {len(rows)} days written")
    last = rows[-1]
    return {"days": len(rows), "method_version": METHOD_VERSION, "checks": checks,
            "issued_sats": issued,
            "thermocap_usd": None if last["thermocap_usd"] is None else str(last["thermocap_usd"])}


def add_advanced(done: dict, out: Path, con_args, log=print) -> None:
    """Build the advanced file and merge its summary and checks into a PHASE 3 `done` dict."""
    adv = build_advanced(out, con_args, log=log)
    done["checks"].update(adv.pop("checks"))
    done["advanced"] = adv


# ---------------------------------------------------------------------------------------------
# PHASE 4b: method `onchain-extended/1` – needs cohort_value_1d.parquet and hash_work_1d.parquet
# (onchain_extras.py). Definitions and sources: docs/blockchain/PHASE4_PLAN.md.
#   STH / LTH SOPR  = value at spending / cost of the coins spent that day, split by coin age in
#                     whole days (spent day - created day < 155 -> short-term), as the age bands
#   hash rate       = expected hashes behind the day's blocks / 86 400 s
#   Investor cap    = realized cap - Thermocap; Active supply = Liveliness x supply
#   True Market Mean = investor cap / active supply; AVIV = price / True Market Mean
#   Average cap     = sum of daily market caps / market age in days; Delta cap = realized cap -
#                     average cap; Delta price = Delta cap / supply
#   CVDD            = sum(CDD x price) / (market age in days x 6 000 000)
#   Transfer price  = sum(CDD x price) / (market age in days x supply);
#   Balanced price  = realized price - transfer price
# Market age = days since the genesis block (2009-01-03 is day 1).
EXT_METHOD_VERSION = "onchain-extended/1"
CVDD_DIVISOR = 6_000_000
EXT_USD = ("investor_cap_usd", "true_market_mean_usd", "average_cap_usd", "delta_cap_usd",
           "delta_price_usd", "cvdd_usd", "transfer_price_usd", "balanced_price_usd")
EXT_FLOAT = ("sth_sopr", "lth_sopr", "aviv_ratio", "difficulty")
EXT_COLUMNS = ("hashrate_hs", *EXT_USD, *EXT_FLOAT, "flags")


def sopr_days(out: Path, con_args) -> dict[int, tuple]:
    """spent day -> (sth value, sth cost, lth value, lth cost) in USD x 1e16, unpriced rows."""
    from blockchain.bitcoin.onchain import STH_DAYS

    con = _duck(*con_args)
    young = f"m.sd - m.cd < {STH_DAYS}"
    rows = con.execute(f"""
        SELECT m.sd, sum(v.value_e16::HUGEINT) FILTER (WHERE {young}),
               sum(m.cost_e16::HUGEINT) FILTER (WHERE {young}),
               sum(v.value_e16::HUGEINT) FILTER (WHERE NOT {young}),
               sum(m.cost_e16::HUGEINT) FILTER (WHERE NOT {young}),
               sum(m.n_unpriced) + sum(v.n_unpriced), count(*) FILTER (WHERE v.sats IS NULL)
        FROM read_parquet('{out / 'cohort_matrix_1d.parquet'}') m
        LEFT JOIN read_parquet('{out / 'cohort_value_1d.parquet'}') v USING (cd, sd)
        GROUP BY 1""").fetchall()
    con.close()
    if any(r[6] for r in rows):
        raise OnchainError("cohort_value_1d.parquet lacks pairs of the cohort matrix")
    return {int(r[0]): tuple(None if x is None else int(x) for x in r[1:6]) for r in rows}


def work_days(out: Path) -> dict[int, tuple[int, int]]:
    import pyarrow.parquet as pq

    t = pq.read_table(out / "hash_work_1d.parquet").to_pylist()
    return {r["day_n"]: (int(r["work"]), r["last_bits"]) for r in t}


def extended_rows(core: list[dict], advanced: list[dict], sopr: dict[int, tuple],
                  work: dict[int, tuple[int, int]]) -> list[dict]:
    from blockchain.bitcoin.onchain_extras import block_work

    out = []
    valid = True
    cap_sum = vdd_sum = Decimal(0)   # sum of daily market caps; sum of CDD x price
    for r, a in zip(core, advanced, strict=True):
        day_n = int(r["bucket_start"].timestamp()) // 86400
        age = day_n - GENESIS_DAY + 1
        price, supply_btc = r["price_usd"], Decimal(r["supply_sats"]) / SATS
        flags = [f for f in a["flags"] if f != "window_incomplete"]
        if "price_missing" in flags:
            valid = False
        row = dict.fromkeys(EXT_COLUMNS)
        row["bucket_start"] = r["bucket_start"]
        day_work, last_bits = work.get(day_n, (0, None))
        row["hashrate_hs"] = Decimal(day_work // 86400)
        if last_bits is not None:
            row["difficulty"] = float(Decimal(block_work(last_bits)) / block_work(0x1D00FFFF))
        sth_v, sth_c, lth_v, lth_c, unpriced = sopr.get(day_n, (None, None, None, None, 0))
        if valid and not unpriced:
            row["sth_sopr"], row["lth_sopr"] = _ratio(sth_v, sth_c), _ratio(lth_v, lth_c)
        if valid and price is not None and age > 0:
            cap_sum += r["market_cap_usd"]
            vdd_sum += r["cdd_coin_days"] * price
            realized, thermo = r["realized_cap_usd"], a["thermocap_usd"]
            row["average_cap_usd"] = (cap_sum / age).quantize(Q8)
            row["delta_cap_usd"] = realized - row["average_cap_usd"]
            row["cvdd_usd"] = (vdd_sum / (age * CVDD_DIVISOR)).quantize(Q8)
            if supply_btc > 0:
                row["delta_price_usd"] = (row["delta_cap_usd"] / supply_btc).quantize(Q8)
                row["transfer_price_usd"] = (vdd_sum / (age * supply_btc)).quantize(Q8)
                row["balanced_price_usd"] = r["realized_price_usd"] - row["transfer_price_usd"]
            if thermo is not None:
                row["investor_cap_usd"] = realized - thermo
                active = Decimal(str(a["liveliness"])) * supply_btc if a["liveliness"] else None
                if active and row["investor_cap_usd"] > 0:
                    row["true_market_mean_usd"] = (row["investor_cap_usd"] / active).quantize(Q8)
                    row["aviv_ratio"] = _ratio(price, row["true_market_mean_usd"])
        row["flags"] = flags
        out.append(row)
    return out


def build_extended(out: Path, con_args, log=print) -> dict:
    """Write indicators/onchain_extended_1d.parquet from the core, advanced and extras files."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    ind = out / "indicators"
    core = pq.read_table(ind / "onchain_1d.parquet").to_pylist()
    advanced = pq.read_table(ind / "onchain_advanced_1d.parquet").to_pylist()
    work = work_days(out)
    rows = extended_rows(core, advanced, sopr_days(out, con_args), work)
    types = {"bucket_start": pa.timestamp("s", tz="UTC"), "flags": pa.list_(pa.string()),
             "hashrate_hs": pa.decimal128(38, 0),
             **dict.fromkeys(EXT_USD, pa.decimal128(38, 8)),
             **dict.fromkeys(EXT_FLOAT, pa.float64())}
    cols = {name: pa.array([r[name] for r in rows], types[name])
            for name in ("bucket_start", *EXT_COLUMNS)}
    cols["method_version"] = pa.array([EXT_METHOD_VERSION] * len(rows), pa.string())
    path = ind / "onchain_extended_1d.parquet"
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(pa.table(cols), tmp, compression="zstd")
    os.replace(tmp, path)
    days = {int(r["bucket_start"].timestamp()) // 86400 for r in core}
    checks = {
        "hash work exists for every day with blocks":
            {d for d, r in zip(sorted(days), core, strict=True) if r["n_blocks"]} <= set(work),
        "no hash work outside the daily series": set(work) <= days,
    }
    log(f"extended indicators: {len(rows)} days written")
    return {"days": len(rows), "method_version": EXT_METHOD_VERSION, "checks": checks}


def add_extended(done: dict, out: Path, con_args, log=print) -> None:
    """Build the extended file when its inputs exist (older outputs have none)."""
    if not ((out / "cohort_value_1d.parquet").exists()
            and (out / "hash_work_1d.parquet").exists()):
        log("extended indicators: skipped (cohort_value_1d / hash_work_1d not built yet)")
        return
    ext = build_extended(out, con_args, log=log)
    done["checks"].update(ext.pop("checks"))
    done["extended"] = ext
