"""PHASE 5c-1: who owns the entities, and the flows of the owners (`exchange-flows/1`). Files only.

Inputs: a finished clustering run (`<run>/entity_map.npy`, `entity_labels.parquet`,
`entity_sizes.parquet`), `<entities>/tx_inputs/`, `<entities>/output_scripts/`, the PHASE 2
`utxo_lifecycle`, the label registry and the PHASE 3 block prices.

Step 1 – balances and owners
  <run>/entity_balances.parquet  unspent value per entity at the export tip (entities holding
                                 at least BALANCE_KEEP), with the number of unspent outputs
  <run>/owners.parquet           entity -> owner:
      published   `derived`      an entity with published seeds (entity_labels.parquet)
      published   also every entity holding a published address directly – the clustering
                                 pass holds 20 % of the seeds out, the flows must not
      hint        `third_party`  exactly one exchange / custodian / ETF name among the
                                 third-party hints inside it, no published owner, and the
                                 hint is strong enough: the entity has at most HINT_SMALL
                                 scripts or HINT_MIN hinted addresses agree (public_use
                                 false). A weaker hint is only shown in the `hint` column.
      inferred    `inferred`     cold-wallet rule (design decision 2026-11-23): an unnamed
                                 entity that received >= COLD_SHARE of everything from one
                                 named owner (>= COLD_MIN_SATS) is assigned to it after a
                                 first pass; one round only; listed in cold_wallets.parquet
      unknown     `unknown`      no name, but at least UNKNOWN_SCRIPTS scripts or
                                 UNKNOWN_SATS unspent – listed one by one as unknown_<id>,
                                 so that large holders and services are visible without a claim
  Mining-pool and sanction labels are never owners (docs/blockchain/PHASE5_PLAN.md §5).

Step 2 – flows per block and owner (`<run>/exchange_flows/by_block/<range>.parquet`)
  For a transaction with total input T and owner X holding in_X of the inputs and receiving
  out_X of the outputs:
      received = out_X                      sent = in_X
      inflow   = out_X * (T - in_X) / T     (all of out_X when X spent nothing; a coinbase
                                             output counts as inflow)
      internal = out_X - inflow
      outflow  = in_X * (outputs not to X) / T
      between owners of category exchange: x2x_in / x2x_out, the part of inflow / outflow
      whose other side is another exchange
  Divisions round down to whole satoshis; they only occur in transactions whose inputs belong
  to more than one owner or to an owner and strangers (`prorated` counts them).

Step 3 – series (DuckDB, exact integers; USD = satoshi x price_e8, NULL where a block with a
  non-zero amount has no price, never 0)
  flows_1d.parquet, flows_1h.parquet (from 2018-01-01), reserve_1d.parquet (running sum of
  received - sent). Every row: method_version, label_version, restated = true – the entities
  were built with the knowledge of the export tip, so the series are NOT free of look-ahead.
Pairs (`pairs.parquet`): for transactions whose inputs all belong to one owner or to nobody,
  value by (sender, receiver) – where an owner's outflow goes. An unnamed entity that
  receives almost only from one named owner is treated as that owner's cold wallet (see
  `inferred` above); candidates appearing only after that round are listed, not applied.
Net flow and reserve are lower bounds as long as an exchange's cold wallets are separate,
unnamed entities: moving coins there counts as outflow.
Checks: per owner, reserve at the tip = its unspent value from step 1 (independent path);
daily and hourly sums agree from 2018.
"""
from __future__ import annotations

import json
import multiprocessing
import os
import re
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import numpy as np

SCHEMA_VERSION = "exchange-flows/1"
OWNER_TYPES = ("exchange", "custodian", "etf", "government")
COLD_OWNER_TYPES = ("exchange", "custodian", "etf")   # owners whose cold wallets are inferred
BALANCE_KEEP = 100 * 10**8          # entities below 100 BTC are not listed
UNKNOWN_SCRIPTS = 1_000_000
UNKNOWN_SATS = 10_000 * 10**8
HINT_SMALL = 10_000                 # a third-party hint names an entity of at most this size …
HINT_MIN = 3                        # … or one in which this many hinted addresses agree
COLD_SHARE = 0.9                    # share of an unnamed entity's receipts from one owner
COLD_MIN_SATS = 1_000 * 10**8
HOURLY_FROM = 1514764800            # 2018-01-01T00:00:00Z
TX_BITS = 22                        # tx_index < 4 194 304
DOMAIN = re.compile(r"\.(com\.br|com|net|org|io|co|de|cz|at|info|ag|eu|me|cc|ch|jp|kr)$", re.I)
FLOW_COLUMNS = ["received", "sent", "inflow", "outflow", "internal", "x2x_in", "x2x_out",
                "deposits", "withdrawals", "prorated"]


class FlowError(RuntimeError):
    """A consistency check failed; the run stops."""


def _write(table, path: Path) -> None:
    import pyarrow.parquet as pq

    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, path)


def _key(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", DOMAIN.sub("", name.strip()).casefold())


def entity_balances(utxo: Path, ent: Path, run: Path, names: list[str], log=print) -> dict:
    """Unspent, spendable value per entity at the export tip -> entity_balances.parquet."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    target = run / "entity_balances.parquet"
    emap = np.load(run / "entity_map.npy", mmap_mode="r")
    sats = np.zeros(len(emap), dtype=np.int64)
    count = np.zeros(len(emap), dtype=np.int32)
    held = np.zeros(len(emap), dtype=np.int64)      # unspent value per script
    total = 0
    for k, name in enumerate(names, 1):
        life = pq.read_table(utxo / "utxo_lifecycle" / name,
                             columns=["value_sats", "spent_height", "unspendable"])
        keep = pc.and_(pc.is_null(life.column("spent_height")),
                       pc.is_null(life.column("unspendable")))
        ids = pq.read_table(ent / "output_scripts" / name, columns=["script_id"])
        if ids.num_rows != life.num_rows:
            raise FlowError(f"{name}: utxo_lifecycle and output_scripts differ in length")
        value = life.column("value_sats").filter(keep).to_numpy()
        script = ids.column("script_id").filter(keep).to_numpy()
        if len(value):
            roots = np.asarray(emap[script])
            order = np.argsort(roots, kind="stable")
            uniq, start = np.unique(roots[order], return_index=True)
            sats[uniq] += np.add.reduceat(value[order], start)
            count[uniq] += np.diff(np.append(start, len(roots))).astype(np.int32)
            order = np.argsort(script, kind="stable")
            uniq, start = np.unique(script[order], return_index=True)
            held[uniq] += np.add.reduceat(value[order], start)
            total += int(value.sum())
        if k % 100 == 0 or k == len(names):
            log(f"balances: range {k}/{len(names)}")
    big = np.nonzero(sats >= BALANCE_KEEP)[0]
    order = np.argsort(sats[big], kind="stable")[::-1]
    big = big[order]
    funded = np.nonzero(held)[0]                    # the richest script of every entity
    roots = np.asarray(emap[funded])
    order = np.lexsort((-held[funded], roots))
    first = np.ones(len(order), dtype=bool)
    first[1:] = roots[order][1:] != roots[order][:-1]
    top = np.zeros(len(emap), dtype=np.uint32)
    top[roots[order][first]] = funded[order][first]
    _write(pa.table({"entity_id": big.astype(np.uint32), "balance_sats": sats[big],
                     "unspent_outputs": count[big], "top_script_id": top[big],
                     "top_script_sats": held[top[big]]}), target)
    del held, top
    return {"unspent_sats": total, "entities_listed": len(big), "sats": sats}


def build_owners(run: Path, labels_root: Path, balance: np.ndarray,
                 inferred: dict[int, tuple[str, str]] | None = None) -> dict:
    """owners.parquet and the per-script owner index; returns names, categories, report."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    emap = np.load(run / "entity_map.npy", mmap_mode="r")
    sizes = {r["entity_id"]: r["scripts"]
             for r in pq.read_table(run / "entity_sizes.parquet").to_pylist()}
    rows: dict[int, dict] = {}
    known: dict[str, str] = {}
    for r in pq.read_table(run / "entity_labels.parquet").to_pylist():
        if r["entity_type"] in OWNER_TYPES:
            rows[r["entity_id"]] = {"owner": r["entity_name"], "category": r["entity_type"],
                                    "confidence": "derived", "public_use": r["public_use"]}
            known.setdefault(_key(r["entity_name"]), r["entity_name"])
    ids = {r["script_sha256"]: r["script_id"] for r in pq.read_table(
        labels_root / "label_scripts.parquet", columns=["script_sha256", "script_id"]
    ).to_pylist() if r["script_id"] is not None}
    hints: dict[int, dict[str, list]] = {}       # entity -> key -> [name, type, addresses]
    for r in pq.read_table(labels_root / "address_labels.parquet", columns=[
            "script_sha256", "entity_name", "entity_type", "confidence", "conflict",
            "public_use"]).to_pylist():
        if r["entity_type"] not in OWNER_TYPES or r["script_sha256"] not in ids:
            continue
        e = int(emap[ids[r["script_sha256"]]])
        if r["confidence"] == "third_party":
            h = hints.setdefault(e, {}).setdefault(
                _key(r["entity_name"]), [r["entity_name"], r["entity_type"], set()])
            h[2].add(r["script_sha256"])
        elif not r["conflict"]:
            # a published address names its entity directly, held out by the clustering or not
            have = rows.get(e)
            if have and have["confidence"] == "derived" and have["owner"] != r["entity_name"]:
                raise FlowError(f"entity {e} holds published addresses of {have['owner']} "
                                f"and {r['entity_name']}")
            rows[e] = {"owner": r["entity_name"], "category": r["entity_type"],
                       "confidence": "derived",
                       "public_use": bool(r["public_use"]) and (have or r)["public_use"]}
            known.setdefault(_key(r["entity_name"]), r["entity_name"])
    ambiguous, hint_text = [], {}
    for e, names in sorted(hints.items()):
        hint_text[e] = "; ".join(f"{n} ×{len(a)}" for n, _, a in
                                 sorted(names.values(), key=lambda v: -len(v[2])))
        if e in rows:
            continue
        if len(names) > 1:
            ambiguous.append({"entity_id": e, "names": sorted(n for n, _, _ in names.values())})
            continue
        key, (name, kind, addresses) = next(iter(names.items()))
        if sizes.get(e, 1) <= HINT_SMALL or len(addresses) >= HINT_MIN:
            rows[e] = {"owner": known.setdefault(key, name.strip()), "category": kind,
                       "confidence": "third_party", "public_use": False}
    for e, (name, kind) in sorted((inferred or {}).items()):
        if e not in rows:     # cold-wallet rule: receipts almost only from one named owner
            rows[e] = {"owner": name, "category": kind, "confidence": "inferred",
                       "public_use": False}
    large = {e for e, n in sizes.items() if n >= UNKNOWN_SCRIPTS}
    large |= set(np.nonzero(balance >= UNKNOWN_SATS)[0].tolist())
    for e in sorted(large - set(rows)):
        rows[e] = {"owner": f"unknown_{e}", "category": "unknown", "confidence": "unknown",
                   "public_use": False}
    names = [None, *sorted({r["owner"] for r in rows.values()})]
    number = {n: i for i, n in enumerate(names) if n}
    category = [None] * len(names)
    for r in rows.values():
        category[number[r["owner"]]] = r["category"]
    ent_ids = np.array(sorted(rows), dtype=np.uint32)
    _write(pa.table({
        "entity_id": ent_ids,
        "owner": pa.array([rows[int(e)]["owner"] for e in ent_ids], pa.string()),
        "category": pa.array([rows[int(e)]["category"] for e in ent_ids], pa.string()),
        "confidence": pa.array([rows[int(e)]["confidence"] for e in ent_ids], pa.string()),
        "public_use": pa.array([rows[int(e)]["public_use"] for e in ent_ids], pa.bool_()),
        "hint": pa.array([hint_text.get(int(e)) for e in ent_ids], pa.string()),
        "scripts": pa.array([sizes.get(int(e), 1) for e in ent_ids], pa.int64()),
        "balance_sats": balance[ent_ids]}), run / "owners.parquet")
    of_root = np.zeros(len(emap), dtype=np.int16)
    of_root[ent_ids] = [number[rows[int(e)]["owner"]] for e in ent_ids]
    flows = run / "exchange_flows"
    flows.mkdir(exist_ok=True)
    tmp = flows / "owner_script.npy.tmp"
    out = np.lib.format.open_memmap(tmp, mode="w+", dtype=np.int16, shape=(len(emap),))
    step = 1 << 26
    for start in range(0, len(emap), step):
        out[start:start + step] = of_root[np.asarray(emap[start:start + step])]
    out.flush()
    del out
    os.replace(tmp, flows / "owner_script.npy")
    held = np.zeros(len(names), dtype=np.int64)
    np.add.at(held, of_root[ent_ids], balance[ent_ids])
    return {"names": names, "category": category, "ambiguous": ambiguous,
            "balance_by_owner": {n: int(held[i]) for i, n in enumerate(names) if n},
            "by_confidence": {c: sum(1 for r in rows.values() if r["confidence"] == c)
                              for c in ("derived", "third_party", "inferred", "unknown")}}


def tx_flows(key_in, owner_in, value_in, key_out, owner_out, value_out, is_exchange):
    """Flows of the owned side of some transactions.

    key_* = height << TX_BITS | tx_index of every input / output row (any order); owner_* the
    owner number (0 = nobody). Returns a dict of arrays, one entry per (transaction, owner)
    with a non-zero owner: key, owner and the FLOW_COLUMNS amounts.
    """
    def per(keys, owners, values):
        order = np.lexsort((owners, keys))
        k, o, v = keys[order], owners[order], values[order]
        head = np.ones(len(k), dtype=bool)
        head[1:] = (k[1:] != k[:-1]) | (o[1:] != o[:-1])
        start = np.nonzero(head)[0]
        return k[start], o[start], np.add.reduceat(v, start) if len(v) else v

    ki, oi, vi = per(key_in, owner_in.astype(np.int64), value_in)
    ko, oo, vo = per(key_out, owner_out.astype(np.int64), value_out)
    tx = np.unique(np.concatenate([ki, ko]))
    t_in = np.zeros(len(tx), dtype=np.int64)
    t_out = np.zeros(len(tx), dtype=np.int64)
    ex_in = np.zeros(len(tx), dtype=np.int64)      # inputs / outputs of exchange owners
    ex_out = np.zeros(len(tx), dtype=np.int64)
    pi, po = np.searchsorted(tx, ki), np.searchsorted(tx, ko)
    np.add.at(t_in, pi, vi)
    np.add.at(t_out, po, vo)
    np.add.at(ex_in, pi[is_exchange[oi]], vi[is_exchange[oi]])
    np.add.at(ex_out, po[is_exchange[oo]], vo[is_exchange[oo]])
    pair = np.unique(np.concatenate([ki[oi > 0] * 65536 + oi[oi > 0],
                                     ko[oo > 0] * 65536 + oo[oo > 0]]))
    key, owner = pair // 65536, pair % 65536
    at = np.searchsorted(tx, key)
    in_x = np.zeros(len(pair), dtype=np.int64)
    out_x = np.zeros(len(pair), dtype=np.int64)
    in_x[np.searchsorted(pair, ki[oi > 0] * 65536 + oi[oi > 0])] = vi[oi > 0]
    out_x[np.searchsorted(pair, ko[oo > 0] * 65536 + oo[oo > 0])] = vo[oo > 0]
    total, outs = t_in[at], t_out[at]
    mine = is_exchange[owner]
    other_in = ex_in[at] - np.where(mine, in_x, 0)      # exchange inputs that are not X's
    other_out = ex_out[at] - np.where(mine, out_x, 0)

    def share(amount, part, whole, empty_is_all=False):
        """amount * part // whole, exact. A coinbase has whole == part == 0: its outputs are
        inflow for the receiver (empty_is_all) but nobody's outflow or exchange transfer."""
        res = np.where((part >= whole) & ((part > 0) | empty_is_all), amount, 0)
        mixed = np.nonzero((part > 0) & (part < whole) & (amount > 0))[0]
        if len(mixed):
            res[mixed] = [int(a) * int(p) // int(w) for a, p, w in
                          zip(amount[mixed].tolist(), part[mixed].tolist(),
                              whole[mixed].tolist(), strict=True)]
        return res, len(mixed)

    inflow, n1 = share(out_x, total - in_x, total, empty_is_all=True)
    outflow, n2 = share(outs - out_x, in_x, total)
    x2x_in, _ = share(out_x, np.where(mine, other_in, 0), total)
    x2x_out, _ = share(np.where(mine, other_out, 0), in_x, total)
    prorated = ((in_x > 0) & (in_x < total)).astype(np.int64)
    del n1, n2
    # sender of a transaction: the one owner of ALL its inputs, 0 if no input is owned,
    # -1 if owned and other inputs are mixed (those transactions are left out of the pairs)
    sender = np.zeros(len(tx), dtype=np.int64)
    spenders = in_x > 0
    whole = spenders & (in_x == total)
    sender[at[spenders]] = -1
    sender[at[whole]] = owner[whole]
    frm = sender[po]
    use = (frm >= 0) & (frm != oo) & (vo > 0)
    return {"pair_key": ko[use], "pair_from": frm[use], "pair_to": oo[use],
            "pair_value": vo[use],
            "key": key, "owner": owner, "received": out_x, "sent": in_x, "inflow": inflow,
            "outflow": outflow, "internal": out_x - inflow, "x2x_in": x2x_in,
            "x2x_out": x2x_out, "deposits": (inflow > 0).astype(np.int64),
            "withdrawals": (outflow > 0).astype(np.int64), "prorated": prorated}


def _range_flows(args: tuple) -> int:
    """One height range: flows per (height, owner) -> by_block/<range>.parquet."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    utxo, ent, run, name, exchange_owners = args
    target = Path(run) / "exchange_flows" / "by_block" / name
    if target.exists():
        return 0
    own = np.load(Path(run) / "exchange_flows" / "owner_script.npy", mmap_mode="r")
    is_exchange = np.zeros(65536, dtype=bool)
    is_exchange[exchange_owners] = True
    t = pq.read_table(Path(ent) / "tx_inputs" / name,
                      columns=["spent_height", "spent_tx_index", "script_id", "value_sats"])
    key_in = (t.column(0).to_numpy().astype(np.int64) << TX_BITS) | t.column(1).to_numpy()
    owner_in = np.asarray(own[t.column(2).to_numpy()])
    value_in = t.column(3).to_numpy()
    life = pq.read_table(Path(utxo) / "utxo_lifecycle" / name,
                         columns=["created_height", "tx_index", "value_sats"])
    ids = pq.read_table(Path(ent) / "output_scripts" / name, columns=["script_id"])
    if ids.num_rows != life.num_rows:
        raise FlowError(f"{name}: utxo_lifecycle and output_scripts differ in length")
    key_out = (life.column(0).to_numpy().astype(np.int64) << TX_BITS) | life.column(1).to_numpy()
    owner_out = np.asarray(own[ids.column(0).to_numpy()])
    value_out = life.column(2).to_numpy()
    touched = np.unique(np.concatenate([key_in[owner_in > 0], key_out[owner_out > 0]]))
    mi, mo = np.isin(key_in, touched), np.isin(key_out, touched)
    f = tx_flows(key_in[mi], owner_in[mi], value_in[mi], key_out[mo], owner_out[mo],
                 value_out[mo], is_exchange)
    ph = f["pair_key"] >> TX_BITS
    order = np.lexsort((f["pair_to"], f["pair_from"], ph))
    a, b, c = ph[order], f["pair_from"][order], f["pair_to"][order]
    head = np.ones(len(a), dtype=bool)
    head[1:] = (a[1:] != a[:-1]) | (b[1:] != b[:-1]) | (c[1:] != c[:-1])
    start = np.nonzero(head)[0]
    pairs = pa.table({
        "height": a[start].astype(np.int32), "from_id": b[start].astype(np.int16),
        "to_id": c[start].astype(np.int16),
        "sats": np.add.reduceat(f["pair_value"][order], start) if len(start)
        else f["pair_value"][:0],
        "transactions": np.diff(np.append(start, len(a))).astype(np.int32)})
    ptmp = str(target).replace("by_block", "by_block_pairs") + ".tmp"
    pq.write_table(pairs, ptmp, compression="zstd")
    os.replace(ptmp, ptmp[:-4])
    height = f["key"] >> TX_BITS
    order = np.lexsort((f["owner"], height))
    h, o = height[order], f["owner"][order]
    head = np.ones(len(h), dtype=bool)
    head[1:] = (h[1:] != h[:-1]) | (o[1:] != o[:-1])
    start = np.nonzero(head)[0]
    cols = {"height": h[start].astype(np.int32), "owner_id": o[start].astype(np.int16)}
    for c in FLOW_COLUMNS:
        cols[c] = np.add.reduceat(f[c][order], start) if len(start) else f[c][:0]
    tmp = str(target) + ".tmp"
    pq.write_table(pa.table(cols), tmp, compression="zstd")
    os.replace(tmp, target)
    return len(start)


def cold_wallets(flows: Path, owners: dict) -> list[dict]:
    """Unnamed owners (unknown_<entity>) that received almost only from one named owner.

    From the sender -> receiver pairs of the transactions whose inputs all belong to one owner
    or to nobody: an unnamed entity qualifies when one named owner sent at least COLD_SHARE of
    everything it ever received and at least COLD_MIN_SATS. Design decision 2026-11-23: such
    entities are assigned to that owner (confidence `inferred`, never public).
    """
    import duckdb
    import pyarrow as pa

    names = pa.table({"owner_id": pa.array(range(len(owners["names"])), pa.int16()),  # noqa: F841
                      "owner": pa.array(owners["names"], pa.string()),
                      "category": pa.array(owners["category"], pa.string())})
    con = duckdb.connect()
    rows = con.execute(f"""
        WITH p AS (SELECT from_id, to_id, sum(sats)::HUGEINT AS sats
                   FROM read_parquet('{flows}/by_block_pairs/*.parquet') GROUP BY 1, 2),
             got AS (SELECT to_id, sum(sats) AS total FROM p GROUP BY 1)
        SELECT t.owner, f.owner, f.category, p.sats::DECIMAL(38, 0), g.total::DECIMAL(38, 0)
        FROM p JOIN got g USING (to_id)
               JOIN names t ON t.owner_id = p.to_id AND t.category = 'unknown'
               JOIN names f ON f.owner_id = p.from_id AND f.category IN {COLD_OWNER_TYPES}
        WHERE p.sats >= {COLD_MIN_SATS} AND p.sats >= g.total * {COLD_SHARE}
        ORDER BY p.sats DESC""").fetchall()
    con.close()
    return [{"entity_id": int(to.removeprefix("unknown_")), "owner": frm, "category": cat,
             "sats_from_owner": int(sats), "sats_received": int(total)}
            for to, frm, cat, sats, total in rows]


def script_addresses(ent: Path, scripts: Path, script_ids: list[int]) -> dict[int, str]:
    """Address (or script type) of some scripts, read from the scripts dataset (read only)."""
    import pyarrow.parquet as pq

    parts = json.loads((ent / "script_index" / "parts.json").read_text(encoding="utf-8"))["parts"]
    out = {}
    for sid in sorted(set(script_ids)):
        part = next(p for p in parts if p["first_id"] <= sid < p["first_id"] + p["rows"])
        pf = pq.ParquetFile(scripts / "scripts" / part["part"])
        row, group = sid - part["first_id"], 0
        while row >= pf.metadata.row_group(group).num_rows:
            row -= pf.metadata.row_group(group).num_rows
            group += 1
        r = pf.read_row_group(group, columns=["address", "script_type"]).slice(row, 1).to_pylist()
        out[sid] = r[0]["address"] or f"(no address, {r[0]['script_type']})"
    return out


def build_series(run: Path, prices: Path, owners: dict, label_version: str) -> dict:
    """flows_1d / flows_1h / reserve_1d from the per-block files, with exact USD amounts."""
    import duckdb
    import pyarrow as pa

    flows = run / "exchange_flows"
    con = duckdb.connect()
    names = pa.table({"owner_id": pa.array(range(len(owners["names"])), pa.int16()),  # noqa: F841
                      "owner": pa.array(owners["names"], pa.string()),
                      "category": pa.array(owners["category"], pa.string())})
    con.execute(f"""
        CREATE TEMP TABLE b AS
        SELECT f.*, n.owner, n.category, p.epoch, p.day_n, p.price_e8
        FROM read_parquet('{flows}/by_block/*.parquet') f
        JOIN names n USING (owner_id)
        JOIN read_parquet('{prices}') p USING (height)""")
    n_blocks, n_priced = con.execute(
        f"SELECT (SELECT count(*) FROM read_parquet('{flows}/by_block/*.parquet')), "
        "(SELECT count(*) FROM b)").fetchone()
    if n_blocks != n_priced:
        raise FlowError(f"{n_blocks - n_priced} flow rows have no block price row")
    sums = ", ".join(f"sum({c})::BIGINT AS {c}_sats" if c in FLOW_COLUMNS[:7]
                     else f"sum({c})::BIGINT AS {c}" for c in FLOW_COLUMNS)
    usd = ", ".join(
        f"CASE WHEN count(*) FILTER (WHERE price_e8 IS NULL AND {c} <> 0) > 0 THEN NULL "
        f"ELSE sum({c}::HUGEINT * coalesce(price_e8, 0)) END::DECIMAL(38, 0) AS {c}_usd_e16"
        for c in ("inflow", "outflow"))
    tail = (f"'{SCHEMA_VERSION}' AS method_version, '{label_version}' AS label_version, "
            "true AS restated")
    for name, bucket, where in (
            ("flows_1d", "(to_timestamp(0) + to_days(day_n))::TIMESTAMPTZ", ""),
            ("flows_1h", "to_timestamp(epoch // 3600 * 3600)", f"WHERE epoch >= {HOURLY_FROM}")):
        tmp = flows / f"{name}.parquet.tmp"
        con.execute(f"""
            COPY (SELECT {bucket} AS bucket_start, owner, category, {sums}, {usd}, {tail}
                  FROM b {where} GROUP BY 1, 2, 3 ORDER BY 1, 2)
            TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)""")
        os.replace(tmp, flows / f"{name}.parquet")
    tmp = flows / "reserve_1d.parquet.tmp"
    con.execute(f"""
        COPY (SELECT bucket_start, owner, category,
                     sum(received_sats - sent_sats) OVER (PARTITION BY owner ORDER BY bucket_start)
                         ::BIGINT AS reserve_sats, {tail}
              FROM read_parquet('{flows}/flows_1d.parquet') ORDER BY 1, 2)
        TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)""")
    os.replace(tmp, flows / "reserve_1d.parquet")
    tmp = flows / "pairs.parquet.tmp"
    con.execute(f"""
        COPY (WITH p AS (SELECT q.*, r.epoch FROM read_parquet('{flows}/by_block_pairs/*.parquet') q
                         JOIN read_parquet('{prices}') r USING (height)),
                   tip AS (SELECT max(epoch) AS e FROM read_parquet('{prices}'))
              SELECT coalesce(f.owner, '(not an owner)') AS sender,
                     coalesce(f.category, 'none') AS sender_category,
                     coalesce(t.owner, '(not an owner)') AS receiver,
                     coalesce(t.category, 'none') AS receiver_category,
                     sum(sats)::HUGEINT::DECIMAL(38, 0) AS sats,
                     sum(transactions)::BIGINT AS transactions,
                     coalesce(sum(sats) FILTER (WHERE epoch > tip.e - 365 * 86400), 0)
                         ::HUGEINT::DECIMAL(38, 0) AS sats_365d
              FROM p CROSS JOIN tip LEFT JOIN names f ON f.owner_id = p.from_id
                          LEFT JOIN names t ON t.owner_id = p.to_id
              GROUP BY 1, 2, 3, 4 ORDER BY 5 DESC)
        TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)""")
    os.replace(tmp, flows / "pairs.parquet")
    reserve = dict(con.execute(f"""
        SELECT owner, sum(received_sats - sent_sats)::BIGINT
        FROM read_parquet('{flows}/flows_1d.parquet') GROUP BY 1""").fetchall())
    bad_hours = con.execute(f"""
        SELECT count(*) FROM
          (SELECT owner, sum(inflow_sats) a, sum(outflow_sats) b, sum(received_sats) c
           FROM read_parquet('{flows}/flows_1h.parquet') GROUP BY 1) h
        FULL JOIN
          (SELECT owner, sum(inflow) a, sum(outflow) b, sum(received) c FROM b
           WHERE epoch >= {HOURLY_FROM} GROUP BY 1) d USING (owner)
        WHERE h.a IS DISTINCT FROM d.a OR h.b IS DISTINCT FROM d.b
           OR h.c IS DISTINCT FROM d.c""").fetchone()[0]
    rows = {n: con.execute(f"SELECT count(*) FROM read_parquet('{flows}/{n}.parquet')"
                           ).fetchone()[0] for n in ("flows_1d", "flows_1h", "reserve_1d")}
    prorated = con.execute("SELECT coalesce(sum(prorated), 0) FROM b").fetchone()[0]
    tip_epoch = con.execute(f"SELECT epoch FROM read_parquet('{prices}') "
                            "ORDER BY height DESC LIMIT 1").fetchone()[0]
    con.close()
    return {"reserve": reserve, "bad_hours": int(bad_hours), "rows": rows,
            "prorated_tx_owner_pairs": int(prorated),
            "partial_tail": {"tip_epoch": int(tip_epoch),
                             "day_start": int(tip_epoch) // 86400 * 86400,
                             "hour_start": int(tip_epoch) // 3600 * 3600}}


def pa_table_cold(cold: list[dict]):
    import pyarrow as pa

    return pa.table({
        "entity_id": pa.array([c["entity_id"] for c in cold], pa.uint32()),
        "owner": pa.array([c["owner"] for c in cold], pa.string()),
        "sats_from_owner": pa.array([c["sats_from_owner"] for c in cold], pa.int64()),
        "sats_received": pa.array([c["sats_received"] for c in cold], pa.int64())})


def build(root: Path, utxo: Path, ent: Path, run: Path, labels_root: Path, prices: Path, *,
          label_version: str, workers: int = 8, log=print) -> dict:
    from blockchain.bitcoin.utxo import load_manifests

    t0 = time.monotonic()
    names = [Path(m["files"]["outputs"]["file"]).name for m in load_manifests(root)]
    flows = run / "exchange_flows"
    for d in ("by_block", "by_block_pairs"):
        (flows / d).mkdir(parents=True, exist_ok=True)
    for p in flows.rglob("*.tmp"):
        p.unlink()
    # a restarted run must never look finished: drop the previous run's own results first
    for name in ("_done.json", "flows_1d.parquet", "flows_1h.parquet", "reserve_1d.parquet",
                 "pairs.parquet"):
        (flows / name).unlink(missing_ok=True)
    bal = entity_balances(utxo, ent, run, names, log)
    ctx = multiprocessing.get_context("spawn")

    def flows_pass(owners: dict) -> None:
        for d in ("by_block", "by_block_pairs"):          # owners may have changed
            for p in (flows / d).glob("*.parquet"):
                p.unlink()
        exchange = [i for i, c in enumerate(owners["category"]) if c == "exchange"]
        jobs = [(str(utxo), str(ent), str(run), name, exchange) for name in names]
        with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
            for k, _ in enumerate(pool.map(_range_flows, jobs, chunksize=2), 1):
                if k % 100 == 0 or k == len(jobs):
                    log(f"flows: range {k}/{len(jobs)}")

    owners = build_owners(run, labels_root, bal["sats"])
    log(f"owners: {owners['by_confidence']}, {len(owners['ambiguous'])} ambiguous hint entities")
    flows_pass(owners)
    cold = cold_wallets(flows, owners)
    if cold:        # one round only: assign them and compute everything again
        log(f"cold wallets: {len(cold)} unnamed entities assigned to "
            f"{sorted({c['owner'] for c in cold})}; second pass")
        owners = build_owners(run, labels_root, bal["sats"],
                              {c["entity_id"]: (c["owner"], c["category"]) for c in cold})
        flows_pass(owners)
    _write(pa_table_cold(cold), run / "cold_wallets.parquet")
    series = build_series(run, prices, owners, label_version)
    wrong = {n: (series["reserve"].get(n, 0), b) for n, b in owners["balance_by_owner"].items()
             if series["reserve"].get(n, 0) != b}
    checks = {"reserve at the tip = unspent value of the analyst's entities": not wrong,
              "hourly sums = per-block sums from 2018": series["bad_hours"] == 0}
    done = {"schema_version": SCHEMA_VERSION, "label_version": label_version, "restated": True,
            "owners": len(owners["names"]) - 1, "owners_by_confidence": owners["by_confidence"],
            "ambiguous_hint_entities": owners["ambiguous"][:50],
            "cold_wallets_assigned": cold,
            "unspent_sats_total": bal["unspent_sats"],
            "entities_with_100_btc": bal["entities_listed"], "rows": series["rows"],
            "prorated_tx_owner_pairs": series["prorated_tx_owner_pairs"],
            "reserve_sats": dict(sorted(series["reserve"].items(), key=lambda kv: -kv[1])),
            "checks": checks, "seconds": round(time.monotonic() - t0, 1),
            # the batch ends inside a day: its last day and hour are partial. The loader
            # leaves them out and the follower writes them complete (exchange_flows_live.py).
            "partial_tail": series["partial_tail"],
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    if not all(checks.values()):
        raise FlowError(f"checks failed: {checks}; first differences: "
                        f"{dict(list(wrong.items())[:5])}")
    (flows / "owner_script.npy").unlink()
    (flows / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    return done
