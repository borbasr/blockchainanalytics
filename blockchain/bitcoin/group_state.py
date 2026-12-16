"""Redesign step R5: the state of every wallet group and its classification.

One pass over `tx_io` (+ `tx_io_tip`) with the grouping of `wallet_groups/parent.u32` as it is
at the tip – today's grouping applied to the whole history. Files only; no Bitcoin Core, no
database, no names (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.6).

Outputs that can never be spent (`unspendable.py`: OP_RETURN scripts, the genesis coinbase,
the BIP30-overwritten coinbases) are left out and counted apart (`unspendable_sats`), as
Bitcoin Core's UTXO set and the on-chain indicators do – the difference to `/1`, which
counted them (201.19363593 BTC at height 977 999).

Per wallet group (`wallet-group-state/2`):
  balance, unspent outputs, scripts, first block (from the group id = its oldest script),
  last incoming block, last outgoing block,
  cost basis = sum over its unspent outputs of value x price of the block that created them –
      the definition of the realised capitalisation of Phase 3, with the same block prices
      (0 before the first priced day). A transfer between two addresses of one group
      re-prices those coins [A 9]. Exact integers (satoshi x price_e8 = USD x 10^16); coins
      created in a block without a price are counted in `unpriced_sats` and add nothing.
  last 30 / 90 days: received and sent, netted per transaction (change paid back to the group
      is neither), and for a group that spent in the last 30 days how long it had not spent
      before (from its previous spend, else from its first block).

Classification, computed from the state and never stored as a name:
  size      decimal balance bands (`SIZE`);
  activity  by the age of the last outgoing spend at the tip block's time (`ACTIVITY`);
  reactivated  `1y` / `5y`: spent in the last 30 days after not spending for that long;
  direction (`direction/2`)  idle = received and sent both below DIRECTION_MIN_SATS
      (0.001 BTC – dust sent to a wallet is no movement); pass_through = received and sent
      within 10 % of each other; else accumulating / distributing;
  type      the `cluster` of the group's entity in a naming run (R4), `mixed` for a group the
      analyst marked, else `unidentified` – used only to aggregate the cohorts.

Output `<durable>/group_state/<UTC stamp>/`, never overwritten:
  state.parquet    every group with at least PUBLISH_MIN_SATS (0.01 BTC), no name in it
  cohorts.parquet  label_scope x type x size x activity over ALL groups that hold coins
  _done.json       totals, checks, inputs, content hash
Checks (the run fails and publishes nothing otherwise): no negative balance; the balances add
up to everything created minus spent; the cost bases add up to the exact total computed
per creating block; empty groups carry no cost; cohorts add up to the totals.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import time
from pathlib import Path

import numpy as np

from blockchain.bitcoin import unspendable as un
from blockchain.bitcoin.naming import flat_roots

SCHEMA_VERSION = "group-state/1"
METHOD_VERSION = "wallet-group-state/2"
DIRECTION_RULE = "direction/2"
DIRECTION_MIN_SATS = 100_000
PUBLISH_MIN_SATS = 1_000_000
DAY = 86_400
STEP = 1 << 24
SIZE = ("lt_0.001", "0.001_0.01", "0.01_0.1", "0.1_1", "1_10", "10_100", "100_1k", "1k_10k",
        "10k_100k", "ge_100k")
SIZE_EDGES = np.array([10**k for k in range(5, 14)], dtype=np.int64)     # satoshi
ACTIVITY = ("le_30d", "30d_155d", "155d_1y", "1y_2y", "2y_3y", "3y_5y", "5y_7y", "7y_10y",
            "gt_10y", "never_spent")
ACTIVITY_DAYS = np.array([30, 155, 365, 730, 1095, 1825, 2555, 3650], dtype=np.int64)
REACTIVATED = (None, "1y", "5y")
DIRECTION = ("idle", "accumulating", "distributing", "pass_through")
SCOPES = ("all", "public")
LIMB = 16                      # the price is split into three 16-bit limbs
M32 = np.uint64(0xFFFFFFFF)


class StateError(RuntimeError):
    """A check failed; nothing is published (the output directory keeps its .tmp name)."""


def block_table(prices: Path, live: Path | None, height: int) -> tuple[np.ndarray, np.ndarray]:
    """(epoch, price_e8 with -1 = no price) of the blocks 0 … height: the on-chain base
    (`block_prices.parquet`) continued by the blocks of the on-chain follower (`<live>/tail`)."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    def arrays(t):
        return (t.column("height").to_numpy().astype(np.int64),
                t.column("epoch").to_numpy().astype(np.int64),
                pc.fill_null(t.column("price_e8"), -1).to_numpy().astype(np.int64))

    cols = ["height", "epoch", "price_e8"]
    h, e, p = arrays(pq.read_table(prices, columns=cols))
    if not np.array_equal(h, np.arange(len(h))):
        raise StateError(f"{prices} is not a dense 0..N list of heights")
    if len(h) <= height and live is not None and (live / "tail" / "blocks.parquet").exists():
        th, te, tp = arrays(pq.read_table(live / "tail" / "blocks.parquet", columns=cols))
        order = np.argsort(th, kind="stable")
        th, te, tp = th[order], te[order], tp[order]
        keep = (th >= len(h)) & (th <= height)
        if keep.any() and int(th[keep][0]) == len(h):
            e, p = np.r_[e, te[keep]], np.r_[p, tp[keep]]
    if len(e) <= height:
        raise StateError(f"block prices reach height {len(e) - 1}, the wallet groups {height}")
    if int(p.max()) >= 1 << (3 * LIMB):
        raise StateError("a block price does not fit into 48 bits")
    return e[:height + 1], p[:height + 1]


def dense_groups(parent) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """(dense group number per script, wallet group id per number, scripts per group)."""
    dense = flat_roots(parent)
    n = len(dense)
    rank = np.empty(n, dtype=np.uint32)
    ids, seen = [], 0
    for a in range(0, n, STEP):
        b = min(a + STEP, n)
        root = dense[a:b] == np.arange(a, b, dtype=np.uint32)
        rank[a:b] = seen + np.cumsum(root, dtype=np.int64) - 1
        ids.append((a + np.flatnonzero(root)).astype(np.uint32))
        seen += int(root.sum())
    group_ids = np.concatenate(ids) if ids else np.empty(0, np.uint32)
    scripts = np.zeros(seen, dtype=np.uint32)
    for a in range(0, n, STEP):
        dense[a:a + STEP] = rank[dense[a:a + STEP]]
        scripts += np.bincount(dense[a:a + STEP], minlength=seen).astype(np.uint32)
    return dense, group_ids, scripts


def _runs(sorted_keys: np.ndarray) -> np.ndarray:
    return np.flatnonzero(np.r_[True, sorted_keys[1:] != sorted_keys[:-1]])


def _sum_by(keys: np.ndarray, values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(unique keys, column sums per key); `values` has one row per key occurrence."""
    if not len(keys):
        return keys, values
    order = np.argsort(keys, kind="stable")
    k = keys[order]
    first = _runs(k)
    return k[first], np.add.reduceat(values[order], first, axis=0)


def window_starts(epoch: np.ndarray) -> tuple[int, int]:
    """First block of the last 30 and of the last 90 days before the tip block's time."""
    def start(days):
        late = np.flatnonzero(epoch >= int(epoch[-1]) - days * DAY)
        return int(late[0])
    return start(30), start(90)


class Replay:
    """The arrays of every wallet group, advanced file by file in chain order."""

    def __init__(self, dense: np.ndarray, groups: int, epoch: np.ndarray, price: np.ndarray):
        self.dense, self.price = dense, price
        self.balance = np.zeros(groups, dtype=np.int64)
        self.utxos = np.zeros(groups, dtype=np.int32)
        self.last_in = np.zeros(groups, dtype=np.uint32)        # height + 1, 0 = never
        self.last_out = np.zeros(groups, dtype=np.uint32)
        self.cost = [np.zeros(groups, dtype=np.uint64) for _ in range(3)]
        self.unspent_of_height = np.zeros(len(epoch), dtype=np.int64)
        self.cut30, self.cut90 = window_starts(epoch)
        self.unpriced: list[tuple[np.ndarray, np.ndarray]] = []
        self.recent: list[tuple[np.ndarray, np.ndarray]] = []
        self.spent30: list[tuple[np.ndarray, np.ndarray]] = []
        self.rows = 0

    def add(self, table, name: str = "tx_io", before=None) -> np.ndarray:
        """Apply the rows; returns the dense numbers of the groups they touch (sorted).
        `before(groups)` is called with them just before their state changes."""
        import pyarrow.compute as pc

        height = table.column("height").to_numpy().astype(np.int64)
        if not len(height):
            return np.empty(0, np.int64)
        if int(height.max()) >= len(self.price):
            raise StateError(f"{name}: a block beyond the wallet groups' tip")
        ins = table.column("side").to_numpy() == 0
        sid = table.column("script_id").to_numpy()
        if int(sid.max()) >= len(self.dense):
            raise StateError(f"{name}: a script id beyond the wallet groups")
        sats = table.column("sats").to_numpy().astype(np.int64)
        prev = pc.fill_null(table.column("prev_height"), 0).to_numpy().astype(np.int64)
        d = self.dense[sid].astype(np.int64)
        signed = np.where(ins, -sats, sats)
        made = np.where(ins, prev, height)              # the block that created the coins
        np.add.at(self.unspent_of_height, made, signed)
        p = self.price[made]
        missing = p < 0
        if missing.any():
            self.unpriced.append(_sum_by(d[missing], signed[missing]))
        p = np.where(missing, 0, p).astype(np.uint64)
        sign = np.where(ins, np.uint64(2**64 - 1), np.uint64(1))        # -1 modulo 2^64
        order = np.argsort(d, kind="stable")
        ds = d[order]
        first = _runs(ds)
        u = ds[first]
        if before is not None:
            before(u)
        prev_out = self.last_out[u].copy()
        self.balance[u] += np.add.reduceat(signed[order], first)
        self.utxos[u] += np.add.reduceat(np.where(ins, -1, 1)[order], first).astype(np.int32)
        usats = sats.astype(np.uint64)
        for k in range(3):
            limb = (p >> np.uint64(LIMB * k)) & np.uint64(0xFFFF)
            self.cost[k][u] += np.add.reduceat((usats * limb * sign)[order], first)
        h1 = (height + 1)[order]
        io = ins[order]
        self.last_in[u] = np.maximum(self.last_in[u], np.maximum.reduceat(
            np.where(io, 0, h1), first).astype(np.uint32))
        self.last_out[u] = np.maximum(self.last_out[u], np.maximum.reduceat(
            np.where(io, h1, 0), first).astype(np.uint32))
        self.rows += len(height)
        if int(height.max()) >= self.cut90:
            self._recent(table, height, ins, d, signed, order, first, u, prev_out)
        return u

    def _recent(self, table, height, ins, d, signed, order, first, u, prev_out) -> None:
        # the first spend inside the 30-day window, and the last spend before the window
        ho, io = height[order], ins[order]
        top = np.int64(2**40)
        spend = np.maximum.reduceat(np.where(io & (ho >= self.cut30), top - ho, 0), first)
        before = np.maximum.reduceat(np.where(io & (ho < self.cut30), ho + 1, 0), first)
        hit = spend > 0
        if hit.any():
            self.spent30.append((u[hit], np.stack(
                [top - spend[hit], np.maximum(prev_out[hit], before[hit])], axis=1)))
        m = height >= self.cut90
        key = (height[m] << 32) | table.column("tx_index").to_numpy().astype(np.int64)[m]
        dm, sm, hm = d[m], signed[m], height[m]
        o = np.lexsort((dm, key))
        key, dm, sm, hm = key[o], dm[o], sm[o], hm[o]
        f = np.flatnonzero(np.r_[True, (key[1:] != key[:-1]) | (dm[1:] != dm[:-1])])
        net, g, late = np.add.reduceat(sm, f), dm[f], hm[f] >= self.cut30
        recv, sent = np.maximum(net, 0), np.maximum(-net, 0)
        self.recent.append(_sum_by(g, np.stack(
            [recv, sent, np.where(late, recv, 0), np.where(late, sent, 0)], axis=1)))

    def windows(self) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """(groups, [recv90, sent90, recv30, sent30]) and (groups, [first spend height in the
        30-day window, last spend before it as height + 1 or 0])."""
        if self.recent:
            g, m = _sum_by(np.concatenate([x[0] for x in self.recent]),
                           np.concatenate([x[1] for x in self.recent]))
        else:
            g, m = np.empty(0, np.int64), np.empty((0, 4), np.int64)
        if self.spent30:
            sg = np.concatenate([x[0] for x in self.spent30])
            sv = np.concatenate([x[1] for x in self.spent30])
            order = np.argsort(sg, kind="stable")       # the first file a group spent in wins
            sg, sv = sg[order], sv[order]
            first = _runs(sg)
            sg, sv = sg[first], sv[first]
        else:
            sg, sv = np.empty(0, np.int64), np.empty((0, 2), np.int64)
        return g, m, sg, sv

    def unpriced_sats(self) -> tuple[np.ndarray, np.ndarray]:
        if not self.unpriced:
            return np.empty(0, np.int64), np.empty(0, np.int64)
        return _sum_by(np.concatenate([x[0] for x in self.unpriced]),
                       np.concatenate([x[1] for x in self.unpriced]))


def cost_ints(limbs: list[np.ndarray]) -> np.ndarray:
    """Exact cost (USD x 10^16) as Python integers from the three limb sums."""
    out = np.zeros(len(limbs[0]), dtype=object)
    for k, limb in enumerate(limbs):
        out += limb.astype(object) * (1 << (LIMB * k))
    return out


def size_band(balance: np.ndarray) -> np.ndarray:
    return np.searchsorted(SIZE_EDGES, balance, side="right").astype(np.int8)


def activity_band(last_out: np.ndarray, epoch: np.ndarray) -> np.ndarray:
    """`last_out` = height + 1, 0 = never. The age is measured at the tip block's time."""
    age = int(epoch[-1]) - epoch[np.maximum(last_out.astype(np.int64) - 1, 0)]
    band = np.searchsorted(ACTIVITY_DAYS * DAY, np.maximum(age, 0), side="left").astype(np.int8)
    band[last_out == 0] = len(ACTIVITY) - 1
    return band


def direction(recv: np.ndarray, sent: np.ndarray,
              min_sats: int = DIRECTION_MIN_SATS) -> np.ndarray:
    """0 idle, 1 accumulating, 2 distributing, 3 pass_through (direction/2)."""
    hi, lo = np.maximum(recv, sent), np.minimum(recv, sent)
    out = np.where(recv > sent, 1, 2).astype(np.int8)
    out[lo * 10 >= hi * 9] = 3
    out[hi < max(min_sats, 1)] = 0
    return out


def reactivated(first_spend: np.ndarray, before: np.ndarray, first_height: np.ndarray,
                epoch: np.ndarray) -> np.ndarray:
    """0 no, 1 after >= 1 year, 2 after >= 5 years without a spend (see module docstring)."""
    since = np.where(before > 0, before - 1, first_height)
    idle = epoch[first_spend] - epoch[since]
    return ((idle >= 365 * DAY).astype(np.int8) + (idle >= 5 * 365 * DAY).astype(np.int8))


def naming_types(naming: Path | None, dense: np.ndarray, height: int) -> tuple[dict, dict]:
    """({scope: (sorted dense groups, type index)}, type names) from a naming run."""
    import pyarrow.parquet as pq

    names = ["unidentified", "mixed"]
    out = {s: (np.empty(0, np.int64), np.empty(0, np.int16)) for s in SCOPES}
    if naming is None:
        return out, {"types": names, "naming": None}
    done = json.loads((naming / "_done.json").read_text(encoding="utf-8"))
    if int(done["height"]) != height:
        raise StateError(f"the naming run {naming.name} is at height {done['height']}, the "
                         f"wallet groups at {height} – build a new naming run first")
    rows = pq.read_table(naming / "group_entities.parquet",
                         columns=["label_scope", "wallet_group", "entity_name", "cluster"]
                         ).to_pylist()
    for scope in SCOPES:
        pairs = {}
        for r in rows:
            if r["label_scope"] != scope:
                continue
            kind = r["cluster"] if r["entity_name"] is not None else "mixed"
            if kind not in names:
                names.append(kind)
            pairs[int(dense[r["wallet_group"]])] = names.index(kind)
        g = np.array(sorted(pairs), dtype=np.int64)
        out[scope] = (g, np.array([pairs[int(x)] for x in g], dtype=np.int16))
    return out, {"types": names, "naming": naming.name, "naming_version_at": done["built_at"]}


def _spread(groups: np.ndarray, values: np.ndarray, into: np.ndarray, fill=0) -> np.ndarray:
    """Values of a sparse (sorted `groups`) list for the sorted dense numbers `into`."""
    out = np.full((len(into), *values.shape[1:]), fill, dtype=values.dtype)
    if len(groups):
        at = np.minimum(np.searchsorted(groups, into), len(groups) - 1)
        hit = groups[at] == into
        out[hit] = values[at[hit]]
    return out


def content_sha256(cohorts: list[dict], totals: dict) -> str:
    h = hashlib.sha256()
    h.update(json.dumps(totals, sort_keys=True).encode())
    for r in cohorts:
        h.update(json.dumps(r, sort_keys=True, default=str).encode())
    return h.hexdigest()


def build(durable: Path, prices: Path, out: Path, *, live: Path | None = None,
          naming: Path | None = None, publish_min_sats: int = PUBLISH_MIN_SATS,
          log=print) -> dict:
    import pyarrow as pa
    import pyarrow.parquet as pq

    t0 = time.monotonic()
    tmp = out.with_name(out.name + ".tmp")
    if out.exists():
        raise StateError(f"{out} exists already – a state run is never overwritten")
    if tmp.exists():                                   # left by an interrupted run
        shutil.rmtree(tmp)
    cp = json.loads((durable / "wallet_groups" / "_checkpoint.json").read_text(encoding="utf-8"))
    ids_cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
    if cp["height"] != ids_cp["height"] or cp["scripts"] != ids_cp["scripts"]:
        raise StateError("the wallet groups are not at the tip of the durable ids")
    if (durable / "wallet_groups" / "_dirty").exists():
        raise StateError("the wallet groups are being changed (_dirty exists)")
    height, scripts = int(cp["height"]), int(cp["scripts"])
    epoch, price = block_table(prices, live, height)
    mask = un.load(durable, height, scripts)
    parent = np.memmap(durable / "wallet_groups" / "parent.u32", dtype="<u4", mode="r",
                       shape=(scripts,))
    dense, group_ids, n_scripts = dense_groups(parent)
    del parent
    groups = len(group_ids)
    if groups != scripts - int(cp["merges"]):
        raise StateError(f"{groups} wallet groups in parent.u32, the checkpoint says "
                         f"{scripts - int(cp['merges'])}")
    types, type_info = naming_types(naming, dense, height)
    log(f"state: {scripts} scripts in {groups} wallet groups at height {height}; prices to "
        f"block {len(price) - 1} ({int((price < 0).sum())} without a price); naming run "
        f"{type_info['naming']}; {round(time.monotonic() - t0)} s")

    rp = Replay(dense, groups, epoch, price)
    files = [*sorted((durable / "tx_io").glob("*.parquet")),
             *sorted((durable / "tx_io_tip").glob("*.parquet"))]
    columns = ["height", "tx_index", "side", "n", "script_id", "sats", "prev_height"]
    dead_outputs = dead_sats = 0
    for n, path in enumerate(files, 1):
        t = pq.read_table(path, columns=columns)
        dead = mask.rows(*(t.column(c).to_numpy() for c in ("height", "tx_index", "side", "n",
                                                            "script_id")))
        if dead.any():
            dead_outputs += int(dead.sum())
            dead_sats += int(t.column("sats").to_numpy()[dead].astype(np.int64).sum())
            t = t.filter(pa.array(~dead))
        rp.add(t, path.name)
        if n % 50 == 0 or n == len(files):
            log(f"state: tx_io {n}/{len(files)} files, {rp.rows} rows, "
                f"{round(time.monotonic() - t0)} s")
    del dense

    # ---- checks on all groups
    if (dead_outputs, dead_sats) != (mask.done["total_outputs"], mask.done["total_sats"]):
        raise StateError(f"{dead_outputs} unspendable outputs with {dead_sats} sat left out, "
                         f"the unspendable file lists {mask.done['total_outputs']} with "
                         f"{mask.done['total_sats']}")
    if int(rp.balance.min(initial=0)) < 0 or int(rp.utxos.min(initial=0)) < 0:
        raise StateError("a wallet group has a negative balance or output count")
    supply = int(rp.balance.sum())
    if supply != int(rp.unspent_of_height.sum()) or int(rp.unspent_of_height.min(initial=0)) < 0:
        raise StateError("the balances do not add up to the unspent coins per creating block")
    if int(rp.balance.max(initial=0)) >= (1 << 64) // (1 << LIMB):
        raise StateError("a wallet group is too large for the cost limbs")
    held = np.flatnonzero(rp.balance > 0)
    for a in range(0, groups, STEP):
        b = slice(a, a + STEP)
        if np.any((rp.balance[b] == 0) & ((rp.cost[0][b] | rp.cost[1][b] | rp.cost[2][b]) != 0)):
            raise StateError("an empty wallet group carries a cost basis")
    cost_total = sum(s * p for s, p in zip(rp.unspent_of_height.tolist(), price.tolist(),
                                           strict=True) if p > 0)
    unpriced_total = int(rp.unspent_of_height[price < 0].sum())

    # ---- everything below only for the groups that hold coins
    bal, utx = rp.balance[held], rp.utxos[held]
    limbs = [c[held] for c in rp.cost]
    last_in, last_out = rp.last_in[held], rp.last_out[held]
    gid = group_ids[held]
    first_height = (np.searchsorted(np.fromfile(durable / "height_first_id.u32", dtype="<u4"),
                                    gid, side="right") - 1).astype(np.int64)
    wg, wm, sg, sv = rp.windows()
    ug, uv = rp.unpriced_sats()
    win = _spread(wg, wm, held)
    spent = _spread(sg, sv, held, fill=-1)
    unpriced = _spread(ug, uv, held)
    size, act = size_band(bal), activity_band(last_out, epoch)
    react = np.zeros(len(held), dtype=np.int8)
    has = spent[:, 0] >= 0
    react[has] = reactivated(spent[has, 0], spent[has, 1], first_height[has], epoch)
    dir90, dir30 = direction(win[:, 0], win[:, 1]), direction(win[:, 2], win[:, 3])

    # ---- cohorts: scope x type x size x activity, exact sums
    n_types, cohorts = len(type_info["types"]), []
    parts = [x for limb in limbs for x in (limb & M32, limb >> np.uint64(32))]
    for scope in SCOPES:
        kind = _spread(*types[scope], held).astype(np.int64)
        cell = (kind * len(SIZE) + size) * len(ACTIVITY) + act
        cells = n_types * len(SIZE) * len(ACTIVITY)
        count = np.bincount(cell, minlength=cells)
        sums = np.zeros((cells, 3), dtype=np.int64)
        np.add.at(sums, cell, np.stack([bal, utx.astype(np.int64), unpriced], axis=1))
        csum = np.zeros((cells, 6), dtype=np.uint64)
        np.add.at(csum, cell, np.stack(parts, axis=1))
        for c in np.flatnonzero(count):
            k, rest = divmod(int(c), len(SIZE) * len(ACTIVITY))
            s, a = divmod(rest, len(ACTIVITY))
            cost = sum((int(csum[c, 2 * j]) + (int(csum[c, 2 * j + 1]) << 32)) << (LIMB * j)
                       for j in range(3))
            cohorts.append({"label_scope": scope, "type": type_info["types"][k],
                            "size_band": SIZE[s], "activity_band": ACTIVITY[a],
                            "wallet_groups": int(count[c]), "balance_sats": int(sums[c, 0]),
                            "utxos": int(sums[c, 1]), "cost_e16": cost,
                            "unpriced_sats": int(sums[c, 2])})
    for scope in SCOPES:
        mine = [r for r in cohorts if r["label_scope"] == scope]
        if (sum(r["balance_sats"] for r in mine) != supply
                or sum(r["cost_e16"] for r in mine) != cost_total
                or sum(r["wallet_groups"] for r in mine) != len(held)
                or sum(r["unpriced_sats"] for r in mine) != unpriced_total):
            raise StateError(f"the cohorts of scope {scope} do not add up to the totals")

    # ---- the published groups
    pub = np.flatnonzero(bal >= publish_min_sats)
    dec = pa.decimal128(38, 0)
    ts = lambda h1: pa.array(np.where(h1 > 0, epoch[np.maximum(h1.astype(np.int64) - 1, 0)], 0),  # noqa: E731
                             pa.int64(), mask=h1 == 0)
    state = pa.table({
        "wallet_group": pa.array(gid[pub].astype(np.int64)),
        "balance_sats": pa.array(bal[pub]), "utxos": pa.array(utx[pub]),
        "scripts": pa.array(n_scripts[held][pub].astype(np.int64)),
        "first_height": pa.array(first_height[pub].astype(np.int32)),
        "first_epoch": pa.array(epoch[first_height[pub]]),
        "last_in_height": pa.array(last_in[pub].astype(np.int64) - 1, pa.int32(),
                                   mask=last_in[pub] == 0),
        "last_in_epoch": ts(last_in[pub]),
        "last_out_height": pa.array(last_out[pub].astype(np.int64) - 1, pa.int32(),
                                    mask=last_out[pub] == 0),
        "last_out_epoch": ts(last_out[pub]),
        "cost_e16": pa.array(cost_ints([x[pub] for x in limbs]).tolist(), dec),
        "unpriced_sats": pa.array(unpriced[pub]),
        "recv_30d_sats": pa.array(win[pub, 2]), "sent_30d_sats": pa.array(win[pub, 3]),
        "recv_90d_sats": pa.array(win[pub, 0]), "sent_90d_sats": pa.array(win[pub, 1]),
        "size_band": pa.array([SIZE[i] for i in size[pub]]),
        "activity_band": pa.array([ACTIVITY[i] for i in act[pub]]),
        "reactivated": pa.array([REACTIVATED[i] for i in react[pub]], pa.string()),
        "direction_30d": pa.array([DIRECTION[i] for i in dir30[pub]]),
        "direction_90d": pa.array([DIRECTION[i] for i in dir90[pub]]),
    })
    tmp.mkdir(parents=True)
    pq.write_table(state, tmp / "state.parquet", compression="zstd")
    pq.write_table(pa.table({
        **{k: pa.array([r[k] for r in cohorts])
           for k in ("label_scope", "type", "size_band", "activity_band", "wallet_groups",
                     "balance_sats", "utxos", "unpriced_sats")},
        "cost_e16": pa.array([r["cost_e16"] for r in cohorts], dec)}),
        tmp / "cohorts.parquet", compression="zstd")

    bands = []
    for i, name in enumerate(SIZE):
        m = size == i
        bands.append({"size_band": name, "wallet_groups": int(m.sum()),
                      "balance_sats": int(bal[m].sum()),
                      "at_or_above": int((size >= i).sum())})
    totals = {"height": height, "tip_epoch": int(epoch[-1]), "supply_sats": supply,
              "cost_e16": str(cost_total), "unpriced_sats": unpriced_total,
              "wallet_groups": groups, "groups_with_coins": len(held),
              "published_groups": len(pub), "publish_min_sats": publish_min_sats,
              "unspendable_sats": dead_sats}
    done = {"schema_version": SCHEMA_VERSION, "method_version": METHOD_VERSION,
            "direction_rule": DIRECTION_RULE, "direction_min_sats": DIRECTION_MIN_SATS,
            "version_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            **totals, **type_info, "tip_hash": cp.get("hash"), "scripts": scripts,
            "tx_io_rows": rp.rows + dead_outputs,
            "unspendable_outputs": dead_outputs,
            "window_30d_from": rp.cut30, "window_90d_from": rp.cut90,
            "reactivated_1y": int((react >= 1).sum()), "reactivated_5y": int((react == 2).sum()),
            "size_bands": bands, "cohort_rows": len(cohorts),
            "content_sha256": content_sha256(
                cohorts, {**totals, "direction_rule": DIRECTION_RULE,
                          "direction_min_sats": DIRECTION_MIN_SATS}),
            "checks": {"balances = created - spent": True, "cost bases = exact total": True,
                       "cohorts = totals (both scopes)": True, "no negative balance": True,
                       "unspendable outputs = the unspendable file": True},
            "seconds": round(time.monotonic() - t0, 1)}
    (tmp / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    tmp.rename(out)
    log(f"state: {len(held)} wallet groups hold {supply / 1e8:.8f} BTC, cost basis "
        f"{cost_total // 10**16} USD ({unpriced_total} sats without a price); "
        f"{dead_outputs} unspendable outputs with {dead_sats / 1e8:.8f} BTC left out; "
        f"{len(pub)} published (>= {publish_min_sats} sats); reactivated "
        f"{done['reactivated_1y']} (of them >= 5 y: {done['reactivated_5y']})")
    for b in bands:
        log(f"  {b['size_band']:>11}  {b['wallet_groups']:>11} groups  "
            f"{b['balance_sats'] / 1e8:>18.8f} BTC  at or above {b['at_or_above']}")
    log(f"state DONE: {out} in {done['seconds']} s")
    return done
