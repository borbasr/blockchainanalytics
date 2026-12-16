"""Follow the chain tip for the on-chain indicators (method `onchain-core/1`, unchanged rules).

The batch build (onchain.py) ends at the last exported block. This module continues from there
with Bitcoin Core's `getblock <hash> 3`, which carries for every input the spent output's value
and creation height – so a block's flow row and its cohort-matrix increments are computed
directly, without updating the 4-billion-row UTXO lifecycle.

Files under `<base>/tail/` (base = a finished batch output directory):
  blocks.parquet   one row per followed block, the schema of the batch block_flows.parquet
  spends.parquet   (height, cd, sats, cost_e16): spent amount per created day, per block
  state.json       last followed block (height, hash, median time past); only moves forward
  view/            base + tail merged, and the indicators built from it (see build_view)

Rules (design decision 2026-11-11):
  * a block is followed only with `confirmations` blocks on top of it, and only when the minute
    reference has a price for its minute – otherwise the run stops there and waits (never 0);
  * the stored tip hash must still be on Core's chain, and every block must build on the previous
    one – otherwise LiveError (a reorg below the confirmation depth needs a human);
  * after a run the supply must equal Core's UTXO set value at that height (coinstats index);
  * an hour / day is FINAL once its end is <= the median time past of the last followed block:
    every later block must have a later timestamp, so no block can fall into it any more.
"""
from __future__ import annotations

import json
import os
import shutil
import time
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path

from blockchain.bitcoin import onchain as oc
from blockchain.bitcoin import script as sc
from blockchain.bitcoin.onchain_advanced import add_advanced, add_extended
from blockchain.bitcoin.onchain_extras import daily_work, write_hash_work
from blockchain.bitcoin.scripts_dataset import _duck, _sql_list
from blockchain.bitcoin.utxo import MAX_SCRIPT_SIZE

SATS = Decimal(10) ** 8
FLOW_FIELDS = ("created_sats", "unspendable_sats", "spent_sats", "destroyed_cost_e16",
               "profit_e16", "loss_e16", "cdd_sat_seconds", "a_spent_sats",
               "a_destroyed_cost_e16", "n_unpriced", "fees_sats")
COLUMNS = ("height", "epoch", "day_n", "price_e8", "flag", "n_tx", *FLOW_FIELDS)
CHECKPOINT_BLOCKS = 50


class LiveError(RuntimeError):
    """The follower must not continue (reorg, inconsistent block, failed check)."""


def _sats(value) -> int:
    scaled = Decimal(str(value)) * SATS
    if scaled != scaled.to_integral_value():
        raise LiveError(f"amount {value} is not a whole number of satoshis")
    return int(scaled)


def block_row(block: dict, price_e8: int, created) -> tuple[dict, dict[int, list[int]]]:
    """Flow row of one decoded block (getblock verbosity 3) and its spends per created day.

    `created(height)` -> (epoch, day_n, price_e8) of an earlier block. The formulas are those of
    onchain.build_range_flows; unspendable outputs are those of utxo.py (OP_RETURN, oversized).
    """
    h, epoch = int(block["height"]), int(block["time"])
    day_n = epoch // 86400
    row = dict.fromkeys(FLOW_FIELDS, 0)
    row.update({"height": h, "epoch": epoch, "day_n": day_n, "price_e8": price_e8, "flag": None,
                "n_tx": len(block["tx"])})
    spends: dict[int, list[int]] = {}
    for ti, tx in enumerate(block["tx"]):
        out_sats = 0
        for o in tx["vout"]:
            v = _sats(o["value"])
            out_sats += v
            script = bytes.fromhex(o["scriptPubKey"]["hex"])
            if (sc.classify(script, with_address=False).script_type == sc.NULL_DATA
                    or len(script) > MAX_SCRIPT_SIZE):
                row["unspendable_sats"] += v
            else:
                row["created_sats"] += v
        if ti == 0:
            if "coinbase" not in tx["vin"][0]:
                raise LiveError(f"block {h}: the first transaction is not a coinbase")
            continue
        in_sats = 0
        for vin in tx["vin"]:
            prev = vin.get("prevout")
            if prev is None or "height" not in prev or "value" not in prev:
                raise LiveError(f"block {h} tx {ti}: input without prevout height / value")
            v, ch = _sats(prev["value"]), int(prev["height"])
            if ch > h:
                raise LiveError(f"block {h} tx {ti}: spends an output of the later block {ch}")
            c_epoch, c_day, pc = (epoch, day_n, price_e8) if ch == h else created(ch)
            in_sats += v
            age = max(epoch - c_epoch, 0)
            row["spent_sats"] += v
            row["destroyed_cost_e16"] += v * pc
            row["profit_e16"] += v * max(price_e8 - pc, 0)
            row["loss_e16"] += v * max(pc - price_e8, 0)
            row["cdd_sat_seconds"] += v * age
            if age >= oc.ADJUSTED_MIN_AGE_S:
                row["a_spent_sats"] += v
                row["a_destroyed_cost_e16"] += v * pc
            acc = spends.setdefault(c_day, [0, 0])
            acc[0] += v
            acc[1] += v * pc
        if in_sats < out_sats:
            raise LiveError(f"block {h} tx {ti}: negative fee")
        row["fees_sats"] += in_sats - out_sats
    return row, spends


class Prices:
    """Price of every base block (block_prices.parquet), of followed blocks, and of minutes."""

    def __init__(self, base: Path, minute_roots: list[Path], con_args):
        import pyarrow.parquet as pq

        t = pq.read_table(base / "block_prices.parquet",
                          columns=["height", "epoch", "day_n", "price_e8"])
        heights = t.column("height").to_pylist()
        if heights != list(range(len(heights))):
            raise LiveError("block_prices.parquet is not a dense 0..N list of heights")
        self.epoch = t.column("epoch").to_pylist()
        self.day_n = t.column("day_n").to_pylist()
        self.price = t.column("price_e8").to_pylist()
        if None in self.price:
            raise LiveError("the base still has unpriced blocks – rebuild it with all prices")
        self.minutes: dict[int, int] = {}
        months = oc._minute_months(minute_roots)
        if months:
            con = _duck(*con_args)
            rows = con.execute(
                f"SELECT epoch(minute)::BIGINT, (price * 100000000)::BIGINT "
                f"FROM read_parquet({_sql_list(months)}) "
                f"WHERE epoch(minute)::BIGINT >= {self.epoch[-1] - 7 * 86400}").fetchall()
            con.close()
            if len({e for e, _ in rows}) != len(rows):
                raise LiveError("a minute appears in more than one minute reference file")
            self.minutes = dict(rows)

    def created(self, height: int) -> tuple[int, int, int]:
        return self.epoch[height], self.day_n[height], self.price[height]

    def add(self, row: dict) -> None:
        if row["height"] != len(self.price):
            raise LiveError(f"block {row['height']} does not follow {len(self.price) - 1}")
        self.epoch.append(row["epoch"])
        self.day_n.append(row["day_n"])
        self.price.append(row["price_e8"])

    def of_minute(self, epoch: int) -> int | None:
        return self.minutes.get(epoch // 60 * 60)


def _schemas():
    import pyarrow as pa

    d38 = pa.decimal128(38, 0)
    blocks = pa.schema([
        ("height", pa.int32()), ("epoch", pa.int64()), ("day_n", pa.int32()),
        ("price_e8", pa.int64()), ("flag", pa.string()), ("n_tx", pa.int32()),
        ("created_sats", pa.int64()), ("unspendable_sats", pa.int64()),
        ("spent_sats", pa.int64()), ("destroyed_cost_e16", d38), ("profit_e16", d38),
        ("loss_e16", d38), ("cdd_sat_seconds", d38), ("a_spent_sats", pa.int64()),
        ("a_destroyed_cost_e16", d38), ("n_unpriced", pa.int64()), ("fees_sats", pa.int64())])
    spends = pa.schema([("height", pa.int32()), ("cd", pa.int32()), ("sats", pa.int64()),
                        ("cost_e16", d38)])
    return blocks, spends


def _write(path: Path, schema, rows: list[dict]) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    cols = {f.name: [Decimal(r[f.name]) if str(f.type).startswith("decimal") else r[f.name]
                     for r in rows] for f in schema}
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(pa.table(cols, schema=schema), tmp, compression="zstd")
    os.replace(tmp, path)


def _read(path: Path, upto: int) -> list[dict]:
    import pyarrow.parquet as pq

    if not path.exists():
        return []
    rows = pq.read_table(path).to_pylist()
    for r in rows:
        for k, v in r.items():
            if isinstance(v, Decimal):
                r[k] = int(v)
    return [r for r in rows if r["height"] <= upto]


class Tail:
    """The followed blocks on disk; every save is atomic and the state file goes last."""

    def __init__(self, base: Path):
        self.dir = base / "tail"
        self.dir.mkdir(parents=True, exist_ok=True)
        path = self.dir / "state.json"
        self.state = json.loads(path.read_text(encoding="utf-8")) if path.exists() else None
        upto = self.state["height"] if self.state else -1
        # rows above the state belong to a save that was interrupted before its last step
        self.blocks = _read(self.dir / "blocks.parquet", upto)
        self.spends = _read(self.dir / "spends.parquet", upto)
        if self.state and (not self.blocks or self.blocks[-1]["height"] != upto):
            raise LiveError("tail/blocks.parquet does not end at the height of tail/state.json")

    def append(self, row: dict, spends: dict[int, list[int]]) -> None:
        self.blocks.append(row)
        self.spends += [{"height": row["height"], "cd": cd, "sats": s, "cost_e16": c}
                        for cd, (s, c) in sorted(spends.items())]

    def save(self, block_hash: str, mediantime: int) -> None:
        new = {"height": self.blocks[-1]["height"], "hash": block_hash,
               "mediantime": int(mediantime),
               "saved_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        if self.state and new["height"] < self.state["height"]:
            raise LiveError("the checkpoint never moves backwards")
        b_schema, s_schema = _schemas()
        _write(self.dir / "blocks.parquet", b_schema, self.blocks)
        _write(self.dir / "spends.parquet", s_schema, self.spends)
        tmp = self.dir / "state.json.tmp"
        tmp.write_text(json.dumps(new), encoding="utf-8")
        os.replace(tmp, self.dir / "state.json")
        self.state = new


def base_tip_hash(export_root: Path, height: int) -> str:
    import pyarrow.parquet as pq

    for f in sorted((export_root / "blocks").glob("*.parquet"), reverse=True):
        t = pq.read_table(f, columns=["height", "hash"], filters=[("height", "=", height)])
        if t.num_rows:
            return t.column("hash")[0].as_py().hex()
    raise LiveError(f"block {height} is not in the export under {export_root}")


def follow(rpc, base: Path, export_root: Path, minute_roots: list[Path], con_args, *,
           confirmations: int = 3, max_blocks: int | None = None, log=print) -> dict:
    """Follow new blocks up to tip - confirmations; returns what happened (files only)."""
    prices = Prices(base, minute_roots, con_args)
    tail = Tail(base)
    for row in tail.blocks:
        prices.add(row)
    if tail.state:
        last, last_hash = tail.state["height"], tail.state["hash"]
    else:
        last = len(prices.price) - 1
        last_hash = base_tip_hash(export_root, last)
    if rpc.block_hash(last) != last_hash:
        raise LiveError(f"block {last} {last_hash} is no longer on Bitcoin Core's chain (reorg)")
    target = rpc.call("getblockcount") - confirmations
    done, waiting, mediantime = 0, None, tail.state["mediantime"] if tail.state else None
    for h in range(last + 1, target + 1):
        if max_blocks is not None and done >= max_blocks:
            break
        block = rpc.call("getblock", rpc.block_hash(h), 3)
        if int(block["height"]) != h or block.get("previousblockhash") != last_hash:
            raise LiveError(f"block {h} does not build on {last_hash} (reorg)")
        price = prices.of_minute(int(block["time"]))
        if price is None:
            waiting = {"height": h, "block_time": int(block["time"])}
            break
        row, spends = block_row(block, price, prices.created)
        prices.add(row)
        tail.append(row, spends)
        last_hash, mediantime = block["hash"], int(block["mediantime"])
        done += 1
        if done % CHECKPOINT_BLOCKS == 0:
            tail.save(last_hash, mediantime)
            log(f"followed {done} block(s), now at {h} of {target}")
    if done % CHECKPOINT_BLOCKS:
        tail.save(last_hash, mediantime)
    return {"followed": done, "height": tail.state["height"] if tail.state else last,
            "target": target, "waiting_for_price": waiting,
            "mediantime": tail.state["mediantime"] if tail.state else None}


def core_supply_sats(rpc, height: int) -> int:
    info = rpc.call("gettxoutsetinfo", "none", height, True)
    if int(info["height"]) != height:
        raise LiveError(f"coinstats answered for height {info['height']}, asked {height}")
    return _sats(info["total_amount"])


def has_extras(base: Path) -> bool:
    return (base / "cohort_value_1d.parquet").exists() and (base / "hash_work_1d.parquet").exists()


def ensure_bits(rpc, base: Path) -> dict[int, int]:
    """tail/bits.parquet: the compact target of every followed block (for the hash rate).

    Heights not stored yet are read with getblockheader – the block's hash comes from Core by
    height, and the follower has already checked that these heights are on Core's chain.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    tail = base / "tail"
    state = json.loads((tail / "state.json").read_text(encoding="utf-8"))
    heights = [h for h in pq.read_table(tail / "blocks.parquet", columns=["height"])
               .column("height").to_pylist() if h <= state["height"]]
    path = tail / "bits.parquet"
    bits: dict[int, int] = {}
    if path.exists():
        t = pq.read_table(path)
        bits = dict(zip(t.column("height").to_pylist(), t.column("bits").to_pylist(),
                        strict=True))
    missing = [h for h in heights if h not in bits]
    for h in missing:
        bits[h] = int(rpc.call("getblockheader", rpc.block_hash(h))["bits"], 16)
    if missing or set(bits) != set(heights):
        bits = {h: bits[h] for h in heights}
        tmp = path.with_name(path.name + ".tmp")
        pq.write_table(pa.table({"height": pa.array(list(bits), pa.int32()),
                                 "bits": pa.array(list(bits.values()), pa.int64())}), tmp)
        os.replace(tmp, path)
    return bits


def _view_extras(base: Path, view: Path, con, state: dict, bits: dict[int, int]) -> None:
    """Continue cohort_value_1d and hash_work_1d (onchain_extras.py) with the followed blocks."""
    import pyarrow.parquet as pq

    tail = base / "tail"
    oc._atomic_copy(con, f"""
        SELECT cd, sd, sum(sats)::BIGINT AS sats, sum(value_e16)::DECIMAL(38, 0) AS value_e16,
               sum(n_unpriced) AS n_unpriced
        FROM (SELECT cd, sd, sats, value_e16, n_unpriced
              FROM read_parquet('{base / 'cohort_value_1d.parquet'}')
              UNION ALL
              SELECT s.cd, b.day_n AS sd, s.sats,
                     (s.sats::HUGEINT * b.price_e8)::DECIMAL(38, 0) AS value_e16, 0 AS n_unpriced
              FROM read_parquet('{tail / 'spends.parquet'}') s
              JOIN read_parquet('{tail / 'blocks.parquet'}') b USING (height)
              WHERE s.height <= {state['height']})
        GROUP BY 1, 2 ORDER BY 1, 2""", view / "cohort_value_1d.parquet")
    days = {r["day_n"]: [int(r["work"]), r["n_blocks"], r["last_bits"]]
            for r in pq.read_table(base / "hash_work_1d.parquet").to_pylist()}
    blocks = [(r["day_n"], bits[r["height"]]) for r in pq.read_table(
        tail / "blocks.parquet", columns=["height", "day_n"]).to_pylist()
        if r["height"] <= state["height"]]
    for day_n, work, n, last in daily_work(blocks):
        acc = days.setdefault(day_n, [0, 0, last])
        acc[0] += work
        acc[1] += n
        acc[2] = last
    write_hash_work([(d, *v) for d, v in sorted(days.items())], view / "hash_work_1d.parquet")


def _base_fingerprint(base: Path) -> dict:
    names = ("block_prices.parquet", "block_flows.parquet", "cohort_matrix_1d.parquet")
    return {"method": oc.METHOD_VERSION, **{n: (base / n).stat().st_size for n in names}}


def cached_age_bands(base: Path, final_day_n: int):
    """Age-band builder for build_indicators that recomputes only the days that can still change.

    The rows of FINAL days (day_n < final_day_n: no later block can be dated into them) never
    change, so they are kept in tail/age_bands_cache.parquet. While the final limit stays the
    same, a run computes just the days from the limit on (onchain.age_band_rows(first_day=...)).
    When the limit moves (once a day) everything is computed in full; that run also checks the
    cache and the short computation against the full result and refreshes the cache.
    """
    import pyarrow as pa
    import pyarrow.parquet as pq

    cache, meta_path = base / "tail" / "age_bands_cache.parquet", base / "tail" / \
        "age_bands_cache.json"
    schema = pa.schema([("day_n", pa.int32()), ("band", pa.string()), ("sats", pa.int64()),
                        ("cost_e16", pa.decimal128(38, 0))])

    def load() -> tuple[int, list[tuple]] | None:
        if not (cache.exists() and meta_path.exists()):
            return None
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        if meta.get("base") != _base_fingerprint(base) or meta["final_day_n"] > final_day_n:
            return None
        t = pq.read_table(cache)
        costs = [None if c is None else int(c) for c in t.column("cost_e16").to_pylist()]
        return meta["final_day_n"], list(zip(t.column("day_n").to_pylist(),
                                             t.column("band").to_pylist(),
                                             t.column("sats").to_pylist(), costs, strict=True))

    def store(rows: list[tuple]) -> None:
        keep = [r for r in rows if r[0] < final_day_n]
        cols = list(zip(*keep, strict=True)) if keep else [[], [], [], []]
        cols[3] = [None if c is None else Decimal(c) for c in cols[3]]
        tmp = cache.with_name(cache.name + ".tmp")
        pq.write_table(pa.table(dict(zip(schema.names, cols, strict=True)), schema=schema), tmp,
                       compression="zstd")
        os.replace(tmp, cache)
        tmp = meta_path.with_name(meta_path.name + ".tmp")
        tmp.write_text(json.dumps({"final_day_n": final_day_n,
                                   "base": _base_fingerprint(base)}), encoding="utf-8")
        os.replace(tmp, meta_path)

    def build(out: Path, con_args, last_day_n: int, first_unpriced_day, log=print) -> int:
        cached = load()
        if cached and cached[0] == final_day_n:
            rows = cached[1] + oc.age_band_rows(out, con_args, last_day_n, log,
                                                first_day=final_day_n)
            log(f"age bands: incremental from day {final_day_n} ({len(cached[1])} cached rows)")
        else:
            rows = oc.age_band_rows(out, con_args, last_day_n, log)
            if cached:
                limit, old = cached
                if [r for r in rows if r[0] < limit] != old:
                    raise LiveError("age-band cache differs from the full computation")
                short = oc.age_band_rows(out, con_args, last_day_n, lambda m: None,
                                         first_day=limit)
                if short != [r for r in rows if r[0] >= limit]:
                    raise LiveError("incremental age bands differ from the full computation")
            store(rows)
            log(f"age bands: full computation, cache now final before day {final_day_n}"
                + (" (cache and incremental result verified)" if cached else ""))
        return oc.write_age_bands(rows, out / "indicators" / "age_bands_1d.parquet",
                                  first_unpriced_day)

    return build


def build_view(base: Path, con_args, daily_csvs: list[Path], minute_roots: list[Path], *,
               expected_supply: int, first_priced: date = oc.FIRST_PRICED_DAY,
               minute_from: date = oc.MINUTE_FROM, log=print, rpc=None) -> dict:
    """base + tail -> tail/view/{block_flows, cohort_matrix_1d}.parquet and the indicators."""
    tail = base / "tail"
    state = json.loads((tail / "state.json").read_text(encoding="utf-8"))
    # Built next to the published view and swapped in at the end, so a reader (the database
    # import, a review) never finds a half-built directory. On 2026-11-14 an import that ran
    # while the timer rebuilt the view in place failed with a missing file.
    published, view = tail / "view", tail / "view.new"
    shutil.rmtree(view, ignore_errors=True)
    shutil.rmtree(tail / "view.old", ignore_errors=True)
    view.mkdir(parents=True)
    con = _duck(*con_args)
    cols = ", ".join(COLUMNS)
    oc._atomic_copy(con, f"""
        SELECT {cols} FROM read_parquet('{base / 'block_flows.parquet'}')
        UNION ALL BY NAME
        SELECT {cols} FROM read_parquet('{tail / 'blocks.parquet'}')
        WHERE height <= {state['height']}
        ORDER BY height""", view / "block_flows.parquet")
    oc._atomic_copy(con, f"""
        SELECT cd, sd, sum(sats)::BIGINT AS sats, sum(cost_e16)::DECIMAL(38, 0) AS cost_e16,
               sum(n_unpriced) AS n_unpriced
        FROM (SELECT cd, sd, sats, cost_e16, n_unpriced
              FROM read_parquet('{base / 'cohort_matrix_1d.parquet'}')
              UNION ALL
              SELECT s.cd, b.day_n AS sd, s.sats, s.cost_e16, 0 AS n_unpriced
              FROM read_parquet('{tail / 'spends.parquet'}') s
              JOIN read_parquet('{tail / 'blocks.parquet'}') b USING (height)
              WHERE s.height <= {state['height']})
        GROUP BY 1, 2 ORDER BY 1, 2""", view / "cohort_matrix_1d.parquet")
    if has_extras(base):  # PHASE 4b inputs; a base built before them simply has no such files
        if rpc is None:
            raise LiveError("the base has PHASE 4b files: build_view needs the RPC for the bits")
        _view_extras(base, view, con, state, ensure_bits(rpc, base))
    dense = con.execute(f"SELECT count(*), min(height), max(height) FROM "
                        f"read_parquet('{view / 'block_flows.parquet'}')").fetchone()
    con.close()
    if dense != (state["height"] + 1, 0, state["height"]):
        raise LiveError(f"the merged block list is not dense 0..{state['height']}: {dense}")
    done = oc.build_indicators(None, view, con_args, daily_csvs, minute_roots, first_priced,
                               minute_from, log=log, expected_supply=expected_supply,
                               age_bands=cached_age_bands(base, state["mediantime"] // 86400))
    done["checks"]["age bands sum to the supply every day"] = oc.check_age_bands(
        view, con_args, log=log)
    add_advanced(done, view, con_args, log=log)
    add_extended(done, view, con_args, log=log)
    mtp = state["mediantime"]
    done.update({"method_version": oc.METHOD_VERSION, "tip": state,
                 "final": {"mediantime": mtp,
                           "day_before": datetime.fromtimestamp(mtp // 86400 * 86400, UTC)
                           .strftime("%Y-%m-%dT%H:%M:%SZ"),
                           "hour_before": datetime.fromtimestamp(mtp // 3600 * 3600, UTC)
                           .strftime("%Y-%m-%dT%H:%M:%SZ")},
                 "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
    failed = [k for k, ok in done["checks"].items() if not ok]
    if failed:
        raise LiveError(f"checks failed: {failed}")
    (view / "indicators" / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    if published.exists():
        os.rename(published, tail / "view.old")
    os.rename(view, published)
    shutil.rmtree(tail / "view.old", ignore_errors=True)
    return done


def verify_range(rpc, base: Path, start: int, end: int, log=print) -> list[str]:
    """Recompute the base rows of [start, end) from Core and compare them (read only)."""
    import pyarrow.parquet as pq

    t = pq.read_table(base / "block_flows.parquet",
                      filters=[("height", ">=", start), ("height", "<", end)]).to_pylist()
    stored = {r["height"]: r for r in t}
    p = pq.read_table(base / "block_prices.parquet", columns=["epoch", "day_n", "price_e8"])
    epoch, day_n, price = (p.column(c).to_pylist() for c in ("epoch", "day_n", "price_e8"))
    diffs: list[str] = []
    for h in range(start, end):
        block = rpc.call("getblock", rpc.block_hash(h), 3)
        row, spends = block_row(block, price[h], lambda c: (epoch[c], day_n[c], price[c]))
        want = stored.get(h)
        if want is None:
            diffs.append(f"{h}: not in the base")
            continue
        for k in COLUMNS:
            if k == "flag":  # the price source label of the batch, not a flow value
                continue
            w = int(want[k]) if isinstance(want[k], Decimal) else want[k]
            if w != row[k]:
                diffs.append(f"{h}.{k}: base {w} follower {row[k]}")
        if sum(s for s, _ in spends.values()) != row["spent_sats"] or \
                sum(c for _, c in spends.values()) != row["destroyed_cost_e16"]:
            diffs.append(f"{h}: spends per created day do not add up")
        if (h - start + 1) % 100 == 0:
            log(f"verified {h - start + 1} block(s), {len(diffs)} difference(s)")
    return diffs
