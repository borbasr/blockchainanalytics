"""PHASE 3: cost basis and core on-chain indicators (method `onchain-core/1`). Files only.

Inputs: the export (`blocks`), the PHASE 2 UTXO build (`utxo_lifecycle`, `tx_fees`, `_done.json`),
the daily reference CSV(s) (day, price_usd) and the minute reference Parquet months.
Outputs under `<out>/` (docs/blockchain/PHASE3_PLAN.md):
  block_prices.parquet      height, epoch, day_n, price_e8, flag
  flows/{created,spent,matrix}/<range>.parquet   per created range (resumable)
  block_flows.parquet       one row per block: created / spent / cost / profit / loss / CDD / fees
  cohort_matrix_1d.parquet  (created_day, spent_day) -> sats, cost
  indicators/onchain_1d.parquet, onchain_1h.parquet, age_bands_1d.parquet, _done.json

Exact arithmetic: satoshis are integers; a block's price is an integer `price_e8` (USD x 1e8,
rounded to 8 decimals); every USD amount is carried as the integer satoshi x price_e8 = USD x 1e16
and converted to a decimal only at the end. Ratios (MVRV, SOPR, ...) are floats.

Valuation of a block (design decisions): header time before 2010-07-18 -> 0 USD
(`pre_market_zero_cost`); until 2017-12-31 the daily reference of its UTC day (`daily_price`);
from 2018 the minute reference of its minute; no reference -> NULL (`price_missing`), never 0.
Only spendable outputs count. Lifespan = max(0, spent block time - created block time).
"""
from __future__ import annotations

import json
import os
import shutil
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from blockchain.bitcoin.scripts_dataset import _duck, _sql_list
from blockchain.bitcoin.utxo import load_manifests

METHOD_VERSION = "onchain-core/1"
FIRST_PRICED_DAY = date(2010, 7, 18)
MINUTE_FROM = date(2018, 1, 1)
ADJUSTED_MIN_AGE_S = 3600
STH_DAYS = 155
E16 = Decimal(10) ** 16
Q8 = Decimal("0.00000001")
EPOCH = date(1970, 1, 1)
# (label, first age in days inclusive, last age in days exclusive or None)
AGE_BANDS = [("lt_1d", 0, 1), ("1d_1w", 1, 7), ("1w_1m", 7, 30), ("1m_3m", 30, 90),
             ("3m_6m", 90, 180), ("6m_12m", 180, 365), ("1y_2y", 365, 730),
             ("2y_3y", 730, 1095), ("3y_5y", 1095, 1825), ("5y_7y", 1825, 2555),
             ("7y_10y", 2555, 3650), ("gt_10y", 3650, None)]


class OnchainError(RuntimeError):
    """A consistency check failed; the run stops."""


def _day_n(d: date) -> int:
    return (d - EPOCH).days


def _usd(e16) -> Decimal | None:
    return None if e16 is None else (Decimal(int(e16)) / E16).quantize(Q8)


def _atomic_copy(con, select: str, target: Path, extra: str = "") -> None:
    tmp = target.with_name(target.name + ".tmp")
    con.execute(f"COPY ({select}) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd{extra})")
    os.replace(tmp, target)


def _minute_months(minute_root) -> list[str]:
    """Month files of one minute-reference root or of several (batch root + live root)."""
    if not minute_root:
        return []
    roots = [minute_root] if isinstance(minute_root, Path) else list(minute_root)
    return sorted(str(p) for r in roots for p in r.glob("*/*/reference.parquet"))


def build_block_prices(root: Path, out: Path, con_args, daily_csvs: list[Path],
                       minute_root: Path | None, first_priced: date, minute_from: date) -> dict:
    """Step 1: one price per block (see module docstring)."""
    target = out / "block_prices.parquet"
    con = _duck(*con_args)
    con.execute("CREATE TEMP TABLE daily (day_n INTEGER, price DECIMAL(38, 18))")
    for f in daily_csvs:
        con.execute(f"""INSERT INTO daily
            SELECT (CAST(day AS DATE) - DATE '1970-01-01')::INTEGER,
                   CAST(price_usd AS DECIMAL(38, 18))
            FROM read_csv('{f}', header = true, all_varchar = true)""")
    dup = con.execute("SELECT count(*) - count(DISTINCT day_n) FROM daily").fetchone()[0]
    if dup:
        raise OnchainError(f"{dup} day(s) appear in more than one daily reference file")
    months = _minute_months(minute_root)
    if months:
        con.execute(f"CREATE TEMP TABLE minute AS SELECT epoch(minute)::BIGINT AS e, "
                    f"price FROM read_parquet({_sql_list(months)})")
        dup = con.execute("SELECT count(*) - count(DISTINCT e) FROM minute").fetchone()[0]
        if dup:
            raise OnchainError(f"{dup} minute(s) appear in more than one minute reference file")
    else:
        con.execute("CREATE TEMP TABLE minute (e BIGINT, price DECIMAL(20, 8))")
    f, mf = _day_n(first_priced), _day_n(minute_from)
    _atomic_copy(con, f"""
        WITH b AS (SELECT height, epoch(time)::BIGINT AS epoch,
                          (epoch(time)::BIGINT // 86400)::INTEGER AS day_n
                   FROM read_parquet('{root / 'blocks'}/*.parquet'))
        SELECT b.height, b.epoch, b.day_n,
               CASE WHEN b.day_n < {f} THEN 0
                    WHEN b.day_n < {mf} THEN round(d.price * 100000000)::BIGINT
                    ELSE round(m.price * 100000000)::BIGINT END AS price_e8,
               CASE WHEN b.day_n < {f} THEN 'pre_market_zero_cost'
                    WHEN b.day_n < {mf} AND d.price IS NOT NULL THEN 'daily_price'
                    WHEN b.day_n >= {mf} AND m.price IS NOT NULL THEN NULL
                    ELSE 'price_missing' END AS flag
        FROM b LEFT JOIN daily d ON d.day_n = b.day_n
               LEFT JOIN minute m ON m.e = b.epoch // 60 * 60
        ORDER BY b.height""", target)
    n, missing, first_missing, miss_daily = con.execute(f"""
        SELECT count(*), count(*) FILTER (WHERE price_e8 IS NULL),
               min(height) FILTER (WHERE price_e8 IS NULL),
               count(*) FILTER (WHERE price_e8 IS NULL AND day_n < {mf})
        FROM read_parquet('{target}')""").fetchone()
    total = con.execute(f"SELECT sum(price_e8::HUGEINT) FROM read_parquet('{target}')"
                        ).fetchone()[0]
    con.close()
    if miss_daily:
        raise OnchainError(f"{miss_daily} block(s) before {minute_from} have no daily price")
    px = {"blocks": n, "unpriced_blocks": missing, "first_unpriced_height": first_missing}
    # The per-range flow files are kept between runs and depend on the prices: a run with
    # different prices (e.g. a longer minute reference) must not mix with them.
    mark = out / "flows" / "_prices.json"
    stamp = {**px, "sum_price_e8": str(total)}
    if mark.exists():
        if json.loads(mark.read_text(encoding="utf-8")) != stamp:
            raise OnchainError(f"the block prices differ from the ones {out / 'flows'} was built "
                               f"with – use a new output directory")
    elif not (out / "flows").exists():
        (out / "flows").mkdir(parents=True)
        mark.write_text(json.dumps(stamp), encoding="utf-8")
    return px


def build_range_flows(utxo: Path, out: Path, con_args, manifests: list[dict], log) -> None:
    """Step 2: per created range – created sums, spent sums by spent height, cohort matrix."""
    dirs = {k: out / "flows" / k for k in ("created", "spent", "matrix")}
    for d in dirs.values():
        d.mkdir(parents=True, exist_ok=True)
    prices = out / "block_prices.parquet"
    for n, m in enumerate(manifests):
        name = Path(m["files"]["outputs"]["file"]).stem
        targets = {k: d / f"{name}.parquet" for k, d in dirs.items()}
        if all(t.exists() for t in targets.values()):
            continue
        con = _duck(*con_args)
        con.execute(f"CREATE TEMP TABLE p AS SELECT height, epoch, day_n, price_e8 "
                    f"FROM read_parquet('{prices}')")
        life = f"read_parquet('{utxo / 'utxo_lifecycle' / (name + '.parquet')}')"
        _atomic_copy(con, f"""
            SELECT created_height AS height,
                   coalesce(sum(value_sats) FILTER (WHERE unspendable IS NULL), 0)::BIGINT
                       AS created_sats,
                   count(*) FILTER (WHERE unspendable IS NULL) AS n_outputs,
                   coalesce(sum(value_sats) FILTER (WHERE unspendable IS NOT NULL), 0)::BIGINT
                       AS unspendable_sats
            FROM {life} GROUP BY 1""", targets["created"])
        con.execute(f"""
            CREATE TEMP TABLE j AS
            SELECT l.value_sats::HUGEINT AS v, l.spent_height AS sh, pc.price_e8 AS pc,
                   ps.price_e8 AS ps, greatest(ps.epoch - pc.epoch, 0) AS age,
                   pc.day_n AS cd, ps.day_n AS sd
            FROM {life} l JOIN p pc ON pc.height = l.created_height
                          JOIN p ps ON ps.height = l.spent_height
            WHERE l.spent_height IS NOT NULL AND l.unspendable IS NULL""")
        a = f"age >= {ADJUSTED_MIN_AGE_S}"
        _atomic_copy(con, f"""
            SELECT sh AS height, sum(v)::BIGINT AS spent_sats,
                   coalesce(sum(v * pc), 0)::DECIMAL(38, 0) AS destroyed_cost_e16,
                   coalesce(sum(v * (ps - pc)) FILTER (WHERE ps > pc), 0)::DECIMAL(38, 0)
                       AS profit_e16,
                   coalesce(sum(v * (pc - ps)) FILTER (WHERE pc > ps), 0)::DECIMAL(38, 0)
                       AS loss_e16,
                   sum(v * age)::DECIMAL(38, 0) AS cdd_sat_seconds,
                   coalesce(sum(v) FILTER (WHERE {a}), 0)::BIGINT AS a_spent_sats,
                   coalesce(sum(v * pc) FILTER (WHERE {a}), 0)::DECIMAL(38, 0)
                       AS a_destroyed_cost_e16,
                   count(*) FILTER (WHERE pc IS NULL OR ps IS NULL) AS n_unpriced
            FROM j GROUP BY 1""", targets["spent"])
        _atomic_copy(con, """
            SELECT cd, sd, sum(v)::BIGINT AS sats,
                   coalesce(sum(v * pc), 0)::DECIMAL(38, 0) AS cost_e16,
                   count(*) FILTER (WHERE pc IS NULL) AS n_unpriced
            FROM j GROUP BY 1, 2""", targets["matrix"])
        con.close()
        if (n + 1) % 25 == 0 or n + 1 == len(manifests):
            log(f"flows: range {n + 1}/{len(manifests)}")


def merge_flows(root: Path, utxo: Path, out: Path, con_args) -> None:
    """Step 3: one row per block + the daily cohort matrix."""
    con = _duck(*con_args)
    fl = out / "flows"
    if not (out / "block_flows.parquet").exists():
        _atomic_copy(con, f"""
            WITH c AS (SELECT height, sum(created_sats)::BIGINT AS created_sats,
                              sum(n_outputs) AS n_outputs,
                              sum(unspendable_sats)::BIGINT AS unspendable_sats
                       FROM read_parquet('{fl}/created/*.parquet') GROUP BY 1),
                 s AS (SELECT height, sum(spent_sats)::BIGINT AS spent_sats,
                              sum(destroyed_cost_e16) AS destroyed_cost_e16,
                              sum(profit_e16) AS profit_e16, sum(loss_e16) AS loss_e16,
                              sum(cdd_sat_seconds) AS cdd_sat_seconds,
                              sum(a_spent_sats)::BIGINT AS a_spent_sats,
                              sum(a_destroyed_cost_e16) AS a_destroyed_cost_e16,
                              sum(n_unpriced) AS n_unpriced
                       FROM read_parquet('{fl}/spent/*.parquet') GROUP BY 1),
                 f AS (SELECT height, sum(fee_sats)::BIGINT AS fees_sats
                       FROM read_parquet('{utxo}/tx_fees/*.parquet') GROUP BY 1)
            SELECT b.height, p.epoch, p.day_n, p.price_e8, p.flag, b.n_tx,
                   coalesce(c.created_sats, 0) AS created_sats,
                   coalesce(c.unspendable_sats, 0) AS unspendable_sats,
                   coalesce(s.spent_sats, 0) AS spent_sats,
                   coalesce(s.destroyed_cost_e16, 0)::DECIMAL(38, 0) AS destroyed_cost_e16,
                   coalesce(s.profit_e16, 0)::DECIMAL(38, 0) AS profit_e16,
                   coalesce(s.loss_e16, 0)::DECIMAL(38, 0) AS loss_e16,
                   coalesce(s.cdd_sat_seconds, 0)::DECIMAL(38, 0) AS cdd_sat_seconds,
                   coalesce(s.a_spent_sats, 0) AS a_spent_sats,
                   coalesce(s.a_destroyed_cost_e16, 0)::DECIMAL(38, 0) AS a_destroyed_cost_e16,
                   coalesce(s.n_unpriced, 0) AS n_unpriced,
                   coalesce(f.fees_sats, 0) AS fees_sats
            FROM read_parquet('{root / 'blocks'}/*.parquet') b
            JOIN read_parquet('{out / 'block_prices.parquet'}') p USING (height)
            LEFT JOIN c USING (height) LEFT JOIN s USING (height) LEFT JOIN f USING (height)
            ORDER BY b.height""", out / "block_flows.parquet")
    if not (out / "cohort_matrix_1d.parquet").exists():
        _atomic_copy(con, f"""
            SELECT cd, sd, sum(sats)::BIGINT AS sats, sum(cost_e16)::DECIMAL(38, 0) AS cost_e16,
                   sum(n_unpriced) AS n_unpriced
            FROM read_parquet('{fl}/matrix/*.parquet') GROUP BY 1, 2 ORDER BY 1, 2""",
                     out / "cohort_matrix_1d.parquet")
    con.close()


def _bucket_rows(con, flows: str, key: str, where: str = "") -> list[dict]:
    cur = con.execute(f"""
        SELECT {key} AS b, count(*) AS n_blocks, sum(n_tx) AS n_tx,
               sum(created_sats)::HUGEINT AS created_sats, sum(spent_sats)::HUGEINT AS spent_sats,
               sum(created_sats::HUGEINT * price_e8) AS created_cost_e16,
               sum(spent_sats::HUGEINT * price_e8) AS spent_value_e16,
               sum(destroyed_cost_e16)::HUGEINT AS destroyed_cost_e16,
               sum(profit_e16)::HUGEINT AS profit_e16, sum(loss_e16)::HUGEINT AS loss_e16,
               sum(cdd_sat_seconds)::HUGEINT AS cdd_sat_seconds,
               sum(a_spent_sats)::HUGEINT AS a_spent_sats,
               sum(a_spent_sats::HUGEINT * price_e8) AS a_spent_value_e16,
               sum(a_destroyed_cost_e16)::HUGEINT AS a_destroyed_cost_e16,
               sum(fees_sats)::HUGEINT AS fees_sats,
               (count(*) FILTER (WHERE price_e8 IS NULL) + sum(n_unpriced)) AS unpriced
        FROM {flows} {where} GROUP BY 1 ORDER BY 1""")
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]


def _series(rows: list[dict], step: int, start_state: tuple[int, int], prices: dict,
            first_priced_b: int, daily_price_before_b: int | None, last_b: int,
            with_z: bool, first_b: int | None = None) -> list[dict]:
    """Cumulate bucket aggregates into indicator rows (one per bucket, gaps filled)."""
    by = {r["b"]: r for r in rows}
    supply, rc = start_state
    valid = True  # False from the first bucket that contains an unpriced block / output
    out = []
    z_n = z_sum = z_sq = 0  # running count, sum and sum of squares of the market cap (e16)
    b = first_b if first_b is not None else (rows[0]["b"] if rows else last_b + 1)
    while b <= last_b:
        r = by.get(b)
        flags = []
        if r is None:
            flags.append("no_blocks")
            r = dict.fromkeys(("n_blocks", "n_tx", "created_sats", "spent_sats",
                               "created_cost_e16", "spent_value_e16", "destroyed_cost_e16",
                               "profit_e16", "loss_e16", "cdd_sat_seconds", "a_spent_sats",
                               "a_spent_value_e16", "a_destroyed_cost_e16", "fees_sats",
                               "unpriced"), 0)
        if r["unpriced"]:
            valid = False
        supply += int(r["created_sats"]) - int(r["spent_sats"])
        if valid:
            rc += int(r["created_cost_e16"] or 0) - int(r["destroyed_cost_e16"])
        price = prices.get(b)
        if b < first_priced_b:
            flags.append("pre_market")
            price = None
        elif price is None:
            flags.append("price_missing")
        elif daily_price_before_b is not None and b < daily_price_before_b:
            flags.append("daily_price")
        if not valid and "price_missing" not in flags:
            flags.append("price_missing")
        ok = valid and price is not None
        mc_e16 = supply * int((price * 10**8).to_integral_value()) if ok else None
        row = {
            "bucket": b * step, "price_usd": price,
            "supply_sats": supply, "market_cap_usd": _usd(mc_e16),
            "realized_cap_usd": _usd(rc) if valid else None,
            "realized_price_usd": (Decimal(rc) / Decimal(supply) / 10**8).quantize(Q8)
            if valid and supply else None,
            "mvrv": float(Decimal(mc_e16) / Decimal(rc)) if ok and rc else None,
            "nupl": float(Decimal(mc_e16 - rc) / Decimal(mc_e16)) if ok and mc_e16 else None,
            "sopr": float(Decimal(int(r["spent_value_e16"]))
                          / Decimal(int(r["destroyed_cost_e16"])))
            if valid and r["destroyed_cost_e16"] else None,
            "asopr": float(Decimal(int(r["a_spent_value_e16"]))
                           / Decimal(int(r["a_destroyed_cost_e16"])))
            if valid and r["a_destroyed_cost_e16"] else None,
            "realized_profit_usd": _usd(r["profit_e16"]) if valid else None,
            "realized_loss_usd": _usd(r["loss_e16"]) if valid else None,
            "cdd_coin_days": (Decimal(int(r["cdd_sat_seconds"])) / 10**8 / 86400).quantize(Q8),
            "dormancy_days": float(Decimal(int(r["cdd_sat_seconds"])) / 86400
                                   / Decimal(int(r["spent_sats"]))) if r["spent_sats"] else None,
            "created_sats": int(r["created_sats"]), "spent_sats": int(r["spent_sats"]),
            "fees_sats": int(r["fees_sats"]), "n_tx": int(r["n_tx"]),
            "n_blocks": int(r["n_blocks"]), "flags": flags,
        }
        if with_z:
            row["mvrv_z"] = None
            if ok:
                # expanding population std of the market cap: sqrt(n*sum(x^2) - sum(x)^2) / n
                z_n, z_sum, z_sq = z_n + 1, z_sum + mc_e16, z_sq + mc_e16 * mc_e16
                spread = z_n * z_sq - z_sum * z_sum
                if z_n > 1 and spread > 0:
                    row["mvrv_z"] = float(Decimal((mc_e16 - rc) * z_n) / Decimal(spread).sqrt())
        out.append(row)
        b += 1
    return out


def _write_series(rows: list[dict], path: Path, with_z: bool) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    usd, f8 = pa.decimal128(38, 8), pa.float64()
    fields = [("bucket_start", pa.timestamp("s", tz="UTC")), ("price_usd", usd),
              ("supply_sats", pa.int64()), ("market_cap_usd", usd), ("realized_cap_usd", usd),
              ("realized_price_usd", usd), ("mvrv", f8), ("nupl", f8), ("sopr", f8),
              ("asopr", f8), ("realized_profit_usd", usd), ("realized_loss_usd", usd),
              ("cdd_coin_days", usd), ("dormancy_days", f8), ("created_sats", pa.int64()),
              ("spent_sats", pa.int64()), ("fees_sats", pa.int64()), ("n_tx", pa.int64()),
              ("n_blocks", pa.int64()), ("flags", pa.list_(pa.string()))]
    if with_z:
        fields.insert(8, ("mvrv_z", f8))
    cols = {}
    for name, typ in fields:
        src = "bucket" if name == "bucket_start" else name
        vals = [r[src] for r in rows]
        if name == "bucket_start":
            vals = [datetime.fromtimestamp(v, UTC) for v in vals]
        cols[name] = pa.array(vals, typ)
    cols["method_version"] = pa.array([METHOD_VERSION] * len(rows), pa.string())
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(pa.table(cols), tmp, compression="zstd")
    os.replace(tmp, path)


def _band_case(col: str) -> str:
    parts = [f"WHEN {col} < {hi} THEN '{name}'" for name, _, hi in AGE_BANDS if hi is not None]
    return "CASE " + " ".join(parts) + f" ELSE '{AGE_BANDS[-1][0]}' END"


def age_band_rows(out: Path, con_args, last_day_n: int, log=print,
                  first_day: int | None = None) -> list[tuple]:
    """(day_n, band, sats, cost_e16) of every age band (and STH / LTH) at the end of each day.

    `first_day`: compute only the days from it on (the follower keeps the earlier, final days in
    a cache). The result for those days is the same as in a full computation: what a created day
    lost before `first_day` enters as one sum instead of the running sum over all earlier days.
    """
    con = _duck(*con_args)
    flows = f"read_parquet('{out / 'block_flows.parquet'}')"
    con.execute(f"""
        CREATE TEMP TABLE created AS
        SELECT day_n AS cd, sum(created_sats)::HUGEINT AS sats,
               sum(created_sats::HUGEINT * price_e8) AS cost FROM {flows} GROUP BY 1""")
    con.execute(f"""
        CREATE TEMP TABLE m AS
        SELECT cd, sd, sum(sats::HUGEINT) AS sats, sum(cost_e16::HUGEINT) AS cost
        FROM read_parquet('{out / 'cohort_matrix_1d.parquet'}') GROUP BY 1, 2""")
    early = con.execute("SELECT count(*), coalesce(sum(sats), 0) FROM m WHERE sd < cd").fetchone()
    log(f"age bands: cohort matrix loaded; spent on an earlier day than created (block clocks "
        f"out of order): {early[0]} day pair(s), {int(early[1])} sat")
    start_day = con.execute("SELECT min(cd) FROM created").fetchone()[0]
    if first_day is not None:
        start_day = max(start_day, int(first_day))
    # Dense (created day, day) grid, equi-joined to the matrix, then a running sum per created
    # day. (An ASOF join here ran for hours on the real data, 2026-11-11.)
    # Block times are not monotonic: an output can be spent in a block dated on an EARLIER day
    # than the block that created it. The daily series subtracts that spend on the spend day and
    # adds the creation on the creation day, so the grid of a created day starts at its earliest
    # spend day: until the creation day the cohort holds a negative amount (age < 0 -> youngest
    # band). That keeps the bands' sum equal to the daily supply and realized cap on every day.
    con.execute(f"""
        CREATE TEMP TABLE rem AS
        SELECT g.t, g.t - g.cd AS age,
               CASE WHEN g.t >= g.cd THEN g.sats ELSE 0 END - g.prior_sats
                   - sum(coalesce(m.sats, 0)) OVER w AS sats,
               CASE WHEN g.t >= g.cd THEN g.cost ELSE 0 END - g.prior_cost
                   - sum(coalesce(m.cost, 0)) OVER w AS cost
        FROM (SELECT c.cd, c.sats, c.cost, c.prior_sats, c.prior_cost, d.t
              FROM (SELECT c.*, least(c.cd, coalesce(f.sd, c.cd)) AS start,
                           coalesce(p.sats, 0) AS prior_sats, coalesce(p.cost, 0) AS prior_cost
                    FROM created c
                    LEFT JOIN (SELECT cd, min(sd) AS sd FROM m GROUP BY 1) f USING (cd)
                    LEFT JOIN (SELECT cd, sum(sats) AS sats, sum(cost) AS cost FROM m
                               WHERE sd < {start_day} GROUP BY 1) p USING (cd)) c,
                   (SELECT range::INTEGER AS t FROM range({start_day}, {last_day_n + 1})) d
              WHERE d.t >= c.start) g
        LEFT JOIN m ON m.cd = g.cd AND m.sd = g.t
        WINDOW w AS (PARTITION BY g.cd ORDER BY g.t)""")
    log("age bands: remaining amounts per created day computed")
    rows = con.execute(f"""
        SELECT t, {_band_case('age')} AS band, sum(sats)::HUGEINT, sum(cost)::HUGEINT
        FROM rem GROUP BY 1, 2
        UNION ALL
        SELECT t, CASE WHEN age < {STH_DAYS} THEN 'sth' ELSE 'lth' END, sum(sats)::HUGEINT,
               sum(cost)::HUGEINT FROM rem GROUP BY 1, 2
        ORDER BY 1, 2""").fetchall()
    con.close()
    return [(int(t), band, int(sv), None if c is None else int(c)) for t, band, sv, c in rows]


def write_age_bands(rows: list[tuple], target: Path, first_unpriced_day: int | None) -> int:
    import pyarrow as pa
    import pyarrow.parquet as pq

    usd = pa.decimal128(38, 8)
    days, bands, supply, cost, rprice = [], [], [], [], []
    negative = [(t, band, int(s)) for t, band, s, _ in rows if s < 0]
    if negative:
        raise OnchainError(f"negative age-band supply on {len(negative)} row(s), first: "
                           f"{negative[:5]}")
    for t, band, s, c in rows:
        valid = first_unpriced_day is None or t < first_unpriced_day
        days.append(datetime.fromtimestamp(t * 86400, UTC))
        bands.append(band)
        supply.append(int(s))
        cost.append(_usd(c) if valid and c is not None else None)
        rprice.append((Decimal(int(c)) / Decimal(int(s)) / 10**8).quantize(Q8)
                      if valid and c is not None and s else None)
    table = pa.table({"day": pa.array(days, pa.timestamp("s", tz="UTC")),
                      "band": pa.array(bands, pa.string()),
                      "supply_sats": pa.array(supply, pa.int64()),
                      "realized_cap_usd": pa.array(cost, usd),
                      "realized_price_usd": pa.array(rprice, usd),
                      "method_version": pa.array([METHOD_VERSION] * len(rows), pa.string())})
    tmp = target.with_name(target.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, target)
    return len(rows)


def build_age_bands(out: Path, con_args, last_day_n: int, first_unpriced_day: int | None,
                    log=print) -> int:
    """Supply and cost of every age band (and STH / LTH) at the end of each UTC day."""
    rows = age_band_rows(out, con_args, last_day_n, log)
    return write_age_bands(rows, out / "indicators" / "age_bands_1d.parquet", first_unpriced_day)


def _bucket_prices(daily_csvs: list[Path], minute_root: Path | None, con_args,
                   minute_from: date) -> tuple[dict, dict]:
    """Close price per UTC day and (from minute_from) per hour: the bucket's last minute."""
    import csv

    daily: dict[int, Decimal] = {}
    for f in daily_csvs:
        with open(f, newline="", encoding="utf-8") as fh:
            for r in csv.DictReader(fh):
                d = _day_n(date.fromisoformat(r["day"]))
                if d < _day_n(minute_from):
                    daily[d] = Decimal(r["price_usd"]).quantize(Q8)
    hourly: dict[int, Decimal] = {}
    months = _minute_months(minute_root)
    if months:
        con = _duck(*con_args)
        for e, price in con.execute(
                f"SELECT epoch(minute)::BIGINT, price FROM read_parquet({_sql_list(months)}) "
                f"WHERE (epoch(minute)::BIGINT + 60) % 3600 = 0").fetchall():
            hourly[(e + 60) // 3600 - 1] = price
            if (e + 60) % 86400 == 0:
                daily[(e + 60) // 86400 - 1] = price
        con.close()
    return daily, hourly


def build_indicators(utxo: Path, out: Path, con_args, daily_csvs: list[Path],
                     minute_root: Path | None, first_priced: date, minute_from: date,
                     log=print, expected_supply: int | None = None, age_bands=None) -> dict:
    """Step 4: daily series for the whole history, hourly from `minute_from`, age bands."""
    ind = out / "indicators"
    ind.mkdir(parents=True, exist_ok=True)
    daily_px, hourly_px = _bucket_prices(daily_csvs, minute_root, con_args, minute_from)
    log(f"indicators: bucket prices read ({len(daily_px)} days, {len(hourly_px)} hours)")
    con = _duck(*con_args)
    flows = f"read_parquet('{out / 'block_flows.parquet'}')"
    last_epoch, first_unpriced_epoch = con.execute(
        f"SELECT max(epoch), min(epoch) FILTER (WHERE price_e8 IS NULL OR n_unpriced > 0) "
        f"FROM {flows}").fetchone()
    day_rows = _bucket_rows(con, flows, "day_n")
    h0 = _day_n(minute_from) * 24
    hour_rows = _bucket_rows(con, flows, "epoch // 3600", f"WHERE epoch >= {h0 * 3600}")
    before = con.execute(f"""
        SELECT coalesce(sum(created_sats::HUGEINT - spent_sats), 0),
               coalesce(sum(created_sats::HUGEINT * price_e8 - destroyed_cost_e16::HUGEINT), 0)
        FROM {flows} WHERE epoch < {h0 * 3600}""").fetchone()
    totals = con.execute(f"""
        SELECT sum(created_sats::HUGEINT - spent_sats), sum(profit_e16::HUGEINT),
               sum(loss_e16::HUGEINT), sum(spent_sats::HUGEINT * price_e8),
               sum(destroyed_cost_e16::HUGEINT), sum(n_unpriced) FROM {flows}
        WHERE price_e8 IS NOT NULL AND n_unpriced = 0""").fetchone()
    supply_all = con.execute(f"SELECT sum(created_sats::HUGEINT - spent_sats) FROM {flows}"
                             ).fetchone()[0]
    con.close()
    log(f"indicators: block flows aggregated ({len(day_rows)} days, {len(hour_rows)} hours)")
    days = _series(day_rows, 86400, (0, 0), daily_px, _day_n(first_priced), _day_n(minute_from),
                   last_epoch // 86400, with_z=True)
    hours = _series(hour_rows, 3600, (int(before[0]), int(before[1])), hourly_px,
                    _day_n(first_priced) * 24, None, last_epoch // 3600, with_z=False,
                    first_b=h0) if last_epoch >= h0 * 3600 else []
    _write_series(days, ind / "onchain_1d.parquet", with_z=True)
    _write_series(hours, ind / "onchain_1h.parquet", with_z=False)
    log(f"indicators: daily ({len(days)}) and hourly ({len(hours)}) series written")
    n_bands = (age_bands or build_age_bands)(
        out, con_args, last_epoch // 86400,
        None if first_unpriced_epoch is None else first_unpriced_epoch // 86400, log=log)
    log(f"indicators: age bands written ({n_bands} rows)")
    if expected_supply is None:  # batch: the PHASE 2 build; the follower passes Core's value
        utxo_done = json.loads((utxo / "_done.json").read_text(encoding="utf-8"))
        expected_supply = utxo_done["unspent"].get("spendable", {}).get("sats", 0)
        supply_check = "final supply = PHASE 2 unspent spendable value"
    else:
        supply_check = "final supply = Bitcoin Core UTXO set value"
    checks = {
        supply_check: int(supply_all) == expected_supply,
        "profit - loss = spent value - destroyed cost (priced blocks)":
            int(totals[1]) - int(totals[2]) == int(totals[3]) - int(totals[4]),
        "daily supply ends at the same value": days[-1]["supply_sats"] == int(supply_all),
        "hourly supply ends at the same value":
            not hours or hours[-1]["supply_sats"] == int(supply_all),
    }
    return {"days": len(days), "hours": len(hours), "age_band_rows": n_bands,
            "first_day": datetime.fromtimestamp(days[0]["bucket"], UTC).date().isoformat(),
            "last_day": datetime.fromtimestamp(days[-1]["bucket"], UTC).date().isoformat(),
            "final_supply_sats": int(supply_all), "checks": checks}


def check_age_bands(out: Path, con_args, log=print) -> bool:
    """Sum of the 12 bands = sth + lth = the daily supply, on every day."""
    con = _duck(*con_args)
    bad = con.execute(f"""
        WITH b AS (SELECT day, sum(supply_sats) FILTER (WHERE band NOT IN ('sth', 'lth')) AS s12,
                          sum(supply_sats) FILTER (WHERE band IN ('sth', 'lth')) AS s2
                   FROM read_parquet('{out / 'indicators' / 'age_bands_1d.parquet'}') GROUP BY 1)
        SELECT strftime(d.bucket_start, '%Y-%m-%d'), (coalesce(b.s12, 0) - d.supply_sats)::BIGINT,
               (coalesce(b.s2, 0) - d.supply_sats)::BIGINT
        FROM read_parquet('{out / 'indicators' / 'onchain_1d.parquet'}') d
        LEFT JOIN b ON b.day = d.bucket_start
        WHERE coalesce(b.s12, 0) <> d.supply_sats OR coalesce(b.s2, 0) <> d.supply_sats
        ORDER BY 1""").fetchall()
    con.close()
    if bad:
        log(f"age band check: {len(bad)} day(s) differ from the daily supply; first "
            f"(day, 12 bands - supply, sth+lth - supply in sat): {bad[:5]}")
    return not bad


def check_realized_cap_direct(utxo: Path, out: Path, con_args, heights: list[int],
                              log=print) -> dict:
    """Realized cap from the flows = sum(value x creation price) over the UTXO set at H.

    The lifecycle is read one range file at a time (bounded memory, visible progress); the partial
    sums are saved to `direct_check.json` so an interrupted check continues where it stopped.
    """
    files = sorted((utxo / "utxo_lifecycle").glob("*.parquet"))
    state_path = out / "direct_check.json"
    state = {"heights": heights, "done": [], "sums": [0] * len(heights)}
    if state_path.exists():
        saved = json.loads(state_path.read_text(encoding="utf-8"))
        if saved.get("heights") == heights:
            state = saved
    done = set(state["done"])
    sums = [int(v) for v in state["sums"]]

    def save() -> None:
        tmp = state_path.with_name(state_path.name + ".tmp")
        tmp.write_text(json.dumps({"heights": heights, "done": sorted(done),
                                   "sums": [str(v) for v in sums]}), encoding="utf-8")
        os.replace(tmp, state_path)

    con = _duck(*con_args)
    con.execute(f"CREATE TEMP TABLE p AS SELECT height, price_e8 FROM "
                f"read_parquet('{out / 'block_prices.parquet'}')")
    direct = ", ".join(
        f"sum(l.value_sats::HUGEINT * p.price_e8) FILTER (WHERE l.created_height <= {h} "
        f"AND (l.spent_height IS NULL OR l.spent_height > {h}))" for h in heights)
    for n, f in enumerate(files):
        if f.name not in done:
            d = con.execute(f"SELECT {direct} FROM read_parquet('{f}') l "
                            f"JOIN p ON p.height = l.created_height WHERE l.unspendable IS NULL"
                            ).fetchone()
            sums = [s + int(v or 0) for s, v in zip(sums, d, strict=True)]
            done.add(f.name)
        if (n + 1) % 50 == 0 or n + 1 == len(files):
            save()
            log(f"direct realized cap check: file {n + 1}/{len(files)}")
    res = {}
    for h, direct_value in zip(heights, sums, strict=True):
        flow = con.execute(
            f"SELECT sum(created_sats::HUGEINT * price_e8 - destroyed_cost_e16::HUGEINT) "
            f"FROM read_parquet('{out / 'block_flows.parquet'}') WHERE height <= {h}"
        ).fetchone()[0]
        res[str(h)] = {"flows_e16": int(flow), "direct_e16": direct_value,
                       "equal": int(flow) == direct_value}
    con.close()
    return res


def build(root: Path, utxo: Path, out: Path, *, daily_csvs: list[Path],
          minute_root: Path | None, first_priced: date = FIRST_PRICED_DAY,
          minute_from: date = MINUTE_FROM, direct_check: bool = True,
          memory_limit: str = "24GB", threads: int = 8, log=print) -> dict:
    t0 = time.monotonic()
    manifests = load_manifests(root)
    out.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(out / "duckdb_tmp", ignore_errors=True)
    for p in list(out.rglob("*.tmp")):
        p.unlink(missing_ok=True)
    con_args = (memory_limit, threads, out / "duckdb_tmp")
    px = build_block_prices(root, out, con_args, daily_csvs, minute_root, first_priced,
                            minute_from)
    log(f"block prices: {px}")
    build_range_flows(utxo, out, con_args, manifests, log)
    merge_flows(root, utxo, out, con_args)
    log("block flows + cohort matrix merged")
    from blockchain.bitcoin.onchain_extras import build_extras  # imports this module

    build_extras(root, utxo, out, con_args, manifests, log=log)
    done = build_indicators(utxo, out, con_args, daily_csvs, minute_root, first_priced,
                            minute_from, log=log)
    done["checks"]["age bands sum to the supply every day"] = check_age_bands(
        out, con_args, log=log)
    log("age band check done")
    if direct_check:
        tip = manifests[-1]["end"] - 1
        last_priced = (px["first_unpriced_height"] or tip + 1) - 1
        heights = sorted({min(h, last_priced) for h in (tip // 4, tip // 2, last_priced)})
        done["realized_cap_direct"] = check_realized_cap_direct(utxo, out, con_args, heights,
                                                                log=log)
        done["checks"]["realized cap from flows = direct UTXO valuation"] = all(
            v["equal"] for v in done["realized_cap_direct"].values())
    from blockchain.bitcoin.onchain_advanced import add_advanced, add_extended

    add_advanced(done, out, con_args, log=log)
    add_extended(done, out, con_args, log=log)
    done.update({"method_version": METHOD_VERSION, "prices": px,
                 "seconds": round(time.monotonic() - t0, 1),
                 "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
    (out / "indicators" / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    failed = [k for k, ok in done["checks"].items() if not ok]
    if failed:
        raise OnchainError(f"checks failed: {failed}")
    return done

