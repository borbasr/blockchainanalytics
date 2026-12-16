"""Redesign step R6b-3: the daily history of the wallet group cohorts (`group-cohorts-1d/1`).

For every final UTC day and both label scopes: type x size band x activity band -> the wallet
groups that hold coins, their coins and their cost basis. One pass over `tx_io` (+ `tx_io_tip`)
with the replay of `group_state.py`, fed day by day. Files only; no Bitcoin Core, no
database, no names (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.7b).

HINDSIGHT: the grouping (`wallet_groups/parent.u32`) and the type of a group (the `cluster`
of its entity in the naming run) are TODAY's, applied to the whole past. A group that merged
in 2024 is one group in 2015 as well. The rows say what today's groups held then, not what
could have been known then.

Three definitions:
  day end   Block times may step back. The state "at the end of day D" is the state after
            the last block up to which the latest block day seen is <= D (`seen`, as in
            `entity_series.monotonic_days`) – a real state of the chain. The on-chain
            indicators sum by each block's own day, so their daily supply can differ on the
            few days around such a block.
  activity  whole days between D and the `seen` day of the group's last spend, into the
            bands of `group_state.ACTIVITY` (<= 30 days = `le_30d` …); `never_spent` for a
            group that never spent. The state run measures the same age in seconds at the tip
            block's time, so a group next to a band edge can fall into the neighbouring band
            there; the split by activity is therefore not compared with the state run.
  cost      as in the state run: value x price of the creating block, exact integers. A
            block without a price stops the run.

How: next to the per-group arrays of the replay a small table "type pair (all, public) x
size band x day of the last spend" holds count, coins and cost. A block changes only the
cells of the groups it touches (old values out, new values in); the activity bands of a day
are range sums over the last-spend-day axis, so ageing costs nothing per group.

Unspendable outputs are left out as in `wallet-group-state/2`. Rows exist for final days
only (before the day of the tip); the tip itself is checked against the state run.

Output `<durable>/cohort_history/<UTC stamp>/`, never overwritten:
  cohorts_1d.parquet  bucket_start, label_scope, type, size_band, activity_band,
                      wallet_groups, balance_sats, cost_e16
  _done.json          totals, checks, inputs, content hash
Checks (the run fails and publishes nothing otherwise): on every day the rows add up to all
coins that exist, no negative count or balance; the cost adds up to the exact total per
creating block (every COST_CHECK_DAYS days and at the tip); at the tip count, coins and cost
per scope x type x size band equal the cohorts of the state run, and supply, cost and the
number of groups with coins equal its totals.
It also counts the wallet groups that held at least EVER_MIN_SATS at the end of any day.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import time
from pathlib import Path

import numpy as np

from blockchain.bitcoin import unspendable as un
from blockchain.bitcoin.group_state import (
    ACTIVITY,
    ACTIVITY_DAYS,
    DAY,
    LIMB,
    M32,
    SCOPES,
    SIZE,
    Replay,
    StateError,
    _spread,
    block_table,
    dense_groups,
    naming_types,
    size_band,
)

SCHEMA_VERSION = "group-cohorts/1"
METHOD_VERSION = "group-cohorts-1d/1"
STATE_METHOD = "wallet-group-state/2"
EVER_MIN_SATS = 100 * 10**8
COST_CHECK_DAYS = 365
COLS = 8                       # groups, satoshi, and the three cost limbs in 32-bit halves


class CohortError(RuntimeError):
    """A check failed; nothing is published (the output directory keeps its .tmp name)."""


def seen_days(epoch: np.ndarray) -> np.ndarray:
    """The latest block day seen up to every block (never steps back)."""
    return np.maximum.accumulate(epoch // DAY).astype(np.int64)


def band_ranges(d: int) -> list[tuple[int, int]]:
    """For day index `d` (1 = the first day): the half-open range of last-spend day indexes of
    every activity band. Index 0 holds the groups that never spent."""
    edges = [0, *ACTIVITY_DAYS.tolist()]
    out = []
    for k in range(len(ACTIVITY) - 2):                       # le_30d … 7y_10y
        hi = d - edges[k] - (1 if k else 0)                  # the youngest day of the band
        lo = d - edges[k + 1]                                # the oldest
        out.append((max(lo, 1), max(hi + 1, 1)))
    out.append((1, max(d - edges[-1], 1)))                   # gt_10y
    out.append((0, 1))                                       # never_spent
    return out


def _cost(parts) -> int:
    """Exact cost (USD x 10^16) from the six half-limb sums."""
    return sum((int(parts[2 * j]) + (int(parts[2 * j + 1]) << 32)) << (LIMB * j)
               for j in range(3))


class Cells:
    """count, coins and cost per (type in scope all, type in scope public, size band, day
    index of the last spend) of the groups that hold coins."""

    def __init__(self, rp: Replay, types: dict, n_types: int, seen: np.ndarray):
        self.rp, self.types, self.n, self.seen = rp, types, n_types, seen
        self.day0 = int(seen[0])
        self.slots = int(seen[-1]) - self.day0 + 2
        self.t = np.zeros((COLS, n_types * n_types * len(SIZE) * self.slots), dtype=np.int64)
        self.held = None

    def _take(self, u: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """(cell, values) of the groups `u` that hold coins now."""
        bal = self.rp.balance[u]
        if len(bal) and int(bal.min()) < 0:
            raise CohortError("a wallet group has a negative balance – tx_io is not in chain "
                              "order")
        keep = bal > 0
        u, bal = u[keep], bal[keep]
        last = self.rp.last_out[u].astype(np.int64)
        slot = np.where(last > 0, self.seen[np.maximum(last - 1, 0)] - self.day0 + 1, 0)
        pair = (_spread(*self.types["all"], u).astype(np.int64) * self.n
                + _spread(*self.types["public"], u))
        cell = (pair * len(SIZE) + size_band(bal)) * self.slots + slot
        vals = np.empty((len(u), COLS), dtype=np.int64)
        vals[:, 0], vals[:, 1] = 1, bal
        for j, limb in enumerate(self.rp.cost):
            x = limb[u]
            vals[:, 2 + 2 * j] = (x & M32).astype(np.int64)
            vals[:, 3 + 2 * j] = (x >> np.uint64(32)).astype(np.int64)
        return cell, vals

    def before(self, u: np.ndarray) -> None:
        self.held = self._take(u)

    def after(self, u: np.ndarray) -> None:
        cell, vals = self.held
        new_cell, new_vals = self._take(u)
        for c in range(COLS):                          # one column at a time is the fast path
            np.subtract.at(self.t[c], cell, vals[:, c])
            np.add.at(self.t[c], new_cell, new_vals[:, c])
        self.held = None

    def bands(self, day: int) -> np.ndarray:
        """[type all, type public, size, activity, COLS] at the end of `day`."""
        t = self.t.reshape(COLS, self.n, self.n, len(SIZE), self.slots)
        d = day - self.day0 + 1
        b = np.stack([t[..., lo:hi].sum(axis=4) for lo, hi in band_ranges(d)], axis=4)
        return np.moveaxis(b, 0, -1)

    def total(self) -> np.ndarray:
        return self.t.sum(axis=1)


def _state(state: Path, height: int, naming: Path) -> tuple[dict, dict]:
    """(summary, {(scope, type, size band): [groups, satoshi, cost]}) of the state run."""
    import pyarrow.parquet as pq

    st = json.loads((state / "_done.json").read_text(encoding="utf-8"))
    if st.get("method_version") != STATE_METHOD:
        raise CohortError(f"the state run {state.name} is {st.get('method_version')}, "
                          f"{STATE_METHOD} is needed (it leaves the unspendable outputs out)")
    if int(st["height"]) != height:
        raise CohortError(f"the state run {state.name} is at height {st['height']}, the "
                          f"wallet groups at {height} – build a new state run first")
    if st.get("naming") != naming.name:
        raise CohortError(f"the state run {state.name} was built with the naming run "
                          f"{st.get('naming')}, not {naming.name}")
    want = {}
    for r in pq.read_table(state / "cohorts.parquet").to_pylist():
        c = want.setdefault((r["label_scope"], r["type"], r["size_band"]), [0, 0, 0])
        c[0] += r["wallet_groups"]
        c[1] += r["balance_sats"]
        c[2] += int(r["cost_e16"])
    return st, want


def _exact_cost(rp: Replay, price: np.ndarray) -> int:
    return sum(s * p for s, p in zip(rp.unspent_of_height.tolist(), price.tolist(), strict=True)
               if s)


def _date(day: int) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(day * DAY))


def build(durable: Path, naming: Path, state: Path, prices: Path, out: Path, *,
          live: Path | None = None, ever_min_sats: int = EVER_MIN_SATS, log=print) -> dict:
    import pyarrow as pa
    import pyarrow.parquet as pq

    t0 = time.monotonic()
    tmp = out.with_name(out.name + ".tmp")
    if out.exists():
        raise CohortError(f"{out} exists already – a run is never overwritten")
    if tmp.exists():                                   # left by an interrupted run
        shutil.rmtree(tmp)
    cp = json.loads((durable / "wallet_groups" / "_checkpoint.json").read_text(encoding="utf-8"))
    ids_cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
    if cp["height"] != ids_cp["height"] or cp["scripts"] != ids_cp["scripts"]:
        raise CohortError("the wallet groups are not at the tip of the durable ids")
    if (durable / "wallet_groups" / "_dirty").exists():
        raise CohortError("the wallet groups are being changed (_dirty exists)")
    height, scripts = int(cp["height"]), int(cp["scripts"])
    st, want = _state(state, height, naming)
    epoch, price = block_table(prices, live, height)
    if int((price < 0).sum()):
        raise CohortError(f"{int((price < 0).sum())} block(s) without a price – the cost basis "
                          "of a day would be incomplete")
    seen = seen_days(epoch)
    day0, tip_day = int(seen[0]), int(seen[-1])
    mask = un.load(durable, height, scripts)
    parent = np.memmap(durable / "wallet_groups" / "parent.u32", dtype="<u4", mode="r",
                       shape=(scripts,))
    dense, group_ids, _n_scripts = dense_groups(parent)
    del parent, _n_scripts
    groups = len(group_ids)
    del group_ids
    types, type_info = naming_types(naming, dense, height)
    names = type_info["types"]
    log(f"cohorts: {scripts} scripts in {groups} wallet groups at height {height}; days "
        f"{_date(day0)} … {_date(tip_day)} ({int((seen != epoch // DAY).sum())} block(s) dated "
        f"before a day already seen); naming run {naming.name}, state run {state.name}; "
        f"{round(time.monotonic() - t0)} s")

    rp = Replay(dense, groups, epoch, price)
    rp.cut90 = len(epoch) + 1                          # the 30 / 90 day windows are not needed
    cells = Cells(rp, types, len(names), seen)
    ever = np.zeros(groups, dtype=bool)
    touched: list[np.ndarray] = []
    rows: list[np.ndarray] = []
    daily = {"days": 0, "cost_checks": 0}

    def close(day: int) -> None:
        """The rows of `day`, from the state as it is now."""
        if touched:
            g = np.unique(np.concatenate(touched))
            ever[g[rp.balance[g] >= ever_min_sats]] = True
            touched.clear()
        b = cells.bands(day)
        supply = int(rp.unspent_of_height.sum())
        if int(b[..., 0].min()) < 0 or int(b[..., 1].min()) < 0:
            raise CohortError(f"{_date(day)}: a cohort with a negative count or balance")
        if int(b[..., 1].sum()) != supply:
            raise CohortError(f"{_date(day)}: the cohorts hold {int(b[..., 1].sum())} sat, "
                              f"{supply} exist")
        daily["days"] += 1
        if daily["days"] % COST_CHECK_DAYS == 0:
            if _cost(cells.total()[2:]) != _exact_cost(rp, price):
                raise CohortError(f"{_date(day)}: the cost bases do not add up to the exact "
                                  "total per creating block")
            daily["cost_checks"] += 1
        for s, by_scope in enumerate((b.sum(axis=1), b.sum(axis=0))):
            k, size, act = np.nonzero(by_scope[..., 0])
            if not len(k):
                continue
            head = np.stack([np.full(len(k), day), np.full(len(k), s), k, size, act], axis=1)
            rows.append(np.concatenate([head, by_scope[k, size, act]], axis=1))

    files = [*sorted((durable / "tx_io").glob("*.parquet")),
             *sorted((durable / "tx_io_tip").glob("*.parquet"))]
    columns = ["height", "tx_index", "side", "n", "script_id", "sats", "prev_height"]
    dead_outputs = dead_sats = 0
    current = day0
    for n, path in enumerate(files, 1):
        t = pq.read_table(path, columns=columns)
        dead = mask.rows(*(t.column(c).to_numpy() for c in ("height", "tx_index", "side", "n",
                                                            "script_id")))
        if dead.any():
            dead_outputs += int(dead.sum())
            dead_sats += int(t.column("sats").to_numpy()[dead].astype(np.int64).sum())
            t = t.filter(pa.array(~dead))
        h = t.column("height").to_numpy().astype(np.int64)
        if len(h) and int(h.max()) > height:
            raise CohortError(f"{path.name}: a block beyond the wallet groups' tip")
        if len(h) > 1 and bool((h[1:] < h[:-1]).any()):
            order = np.argsort(h, kind="stable")
            t, h = t.take(pa.array(order)), h[order]
        t = t.combine_chunks()
        row_day = seen[h]
        cuts = [0, *(np.flatnonzero(row_day[1:] != row_day[:-1]) + 1).tolist(), len(h)]
        for a, b in zip(cuts[:-1], cuts[1:], strict=True):
            if a == b:
                continue
            day = int(row_day[a])
            if day < current:
                raise CohortError(f"{path.name}: block {int(h[a])} comes after a later block – "
                                  "tx_io is not in chain order")
            while current < day:
                close(current)
                current += 1
            u = rp.add(t.slice(a, b - a), path.name, before=cells.before)
            cells.after(u)
            touched.append(u)
        if n % 50 == 0 or n == len(files):
            log(f"cohorts: tx_io {n}/{len(files)} files, {rp.rows} rows, day {_date(current)}, "
                f"{sum(len(r) for r in rows)} cohort rows, {round(time.monotonic() - t0)} s")
    while current < tip_day:
        close(current)
        current += 1
    del dense

    # ---- the tip against the state run
    if (dead_outputs, dead_sats) != (mask.done["total_outputs"], mask.done["total_sats"]):
        raise CohortError(f"{dead_outputs} unspendable outputs with {dead_sats} sat left out, "
                          f"the unspendable file lists {mask.done['total_outputs']} with "
                          f"{mask.done['total_sats']}")
    if int(rp.balance.min(initial=0)) < 0:
        raise CohortError("a wallet group has a negative balance")
    total = cells.total()
    supply, cost_total = int(rp.unspent_of_height.sum()), _exact_cost(rp, price)
    if int(total[1]) != supply or supply != int(rp.balance.sum()):
        raise CohortError("the cohorts do not add up to the balances at the tip")
    if _cost(total[2:]) != cost_total:
        raise CohortError("the cost bases do not add up to the exact total per creating block")
    if (supply, cost_total, int(total[0])) != (int(st["supply_sats"]), int(st["cost_e16"]),
                                               int(st["groups_with_coins"])):
        raise CohortError(
            f"the tip differs from the state run {state.name}: {supply} sat, cost {cost_total}, "
            f"{int(total[0])} groups here; {st['supply_sats']}, {st['cost_e16']}, "
            f"{st['groups_with_coins']} there")
    tip = cells.bands(tip_day)
    got = {}
    for s, by_scope in enumerate((tip.sum(axis=(1, 3)), tip.sum(axis=(0, 3)))):
        for k, size in zip(*np.nonzero(by_scope[..., 0]), strict=True):
            v = by_scope[k, size]
            got[(SCOPES[s], names[k], SIZE[size])] = [int(v[0]), int(v[1]), _cost(v[2:])]
    if got != want:
        bad = sorted(k for k in got.keys() | want.keys() if got.get(k) != want.get(k))
        raise CohortError(f"{len(bad)} cohort(s) differ from the state run {state.name} at the "
                          f"tip, first {bad[0]}: {got.get(bad[0])} here, {want.get(bad[0])} "
                          "there")
    for g in touched:                                  # the tip day counts for "ever" as well
        ever[g[rp.balance[g] >= ever_min_sats]] = True
    ever_groups = int(ever.sum())
    now_groups = int((rp.balance >= ever_min_sats).sum())

    # ---- the rows
    m = np.concatenate(rows) if rows else np.empty((0, 5 + COLS), dtype=np.int64)
    rows.clear()
    cost = np.zeros(len(m), dtype=object)
    for j in range(3):
        cost += ((m[:, 7 + 2 * j].astype(object) + (m[:, 8 + 2 * j].astype(object) << 32))
                 << (LIMB * j))
    h = hashlib.sha256()
    h.update(np.ascontiguousarray(m).tobytes())
    h.update(json.dumps({"method_version": METHOD_VERSION, "types": names, "height": height,
                         "block_hash": cp.get("block_hash"),
                         "state_content_sha256": st["content_sha256"]},
                        sort_keys=True).encode())
    tmp.mkdir(parents=True)
    pq.write_table(pa.table({
        "bucket_start": pa.array(m[:, 0] * DAY * 1_000_000, pa.timestamp("us", tz="UTC")),
        "label_scope": pa.array(np.array(SCOPES, dtype=object)[m[:, 1]].tolist(), pa.string()),
        "type": pa.array(np.array(names, dtype=object)[m[:, 2]].tolist(), pa.string()),
        "size_band": pa.array(np.array(SIZE, dtype=object)[m[:, 3]].tolist(), pa.string()),
        "activity_band": pa.array(np.array(ACTIVITY, dtype=object)[m[:, 4]].tolist(),
                                  pa.string()),
        "wallet_groups": pa.array(m[:, 5]), "balance_sats": pa.array(m[:, 6]),
        "cost_e16": pa.array(cost.tolist(), pa.decimal128(38, 0)),
    }), tmp / "cohorts_1d.parquet", compression="zstd")
    per_scope = {s: int((m[:, 1] == i).sum()) for i, s in enumerate(SCOPES)}
    last = m[m[:, 0] == m[:, 0].max()] if len(m) else m
    last_all = last[last[:, 1] == 0]
    done = {"schema_version": SCHEMA_VERSION, "method_version": METHOD_VERSION,
            "computed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "height": height, "tip_epoch": int(epoch[-1]), "block_hash": cp.get("block_hash"),
            "naming": naming.name, "naming_version_at": type_info["naming_version_at"],
            "state": state.name, "state_version_at": st["version_at"], "types": names,
            "rows": int(len(m)), "rows_per_scope": per_scope, "days": daily["days"],
            "first_day": _date(int(m[:, 0].min())) if len(m) else None,
            "last_day": _date(int(m[:, 0].max())) if len(m) else None,
            "final_day_before": _date(tip_day),
            "blocks_dated_before_a_seen_day": int((seen != epoch // DAY).sum()),
            "supply_sats": supply, "cost_e16": str(cost_total),
            "groups_with_coins": int(total[0]), "wallet_groups": groups,
            "last_day_groups": int(last_all[:, 5].sum()),
            "last_day_sats": int(last_all[:, 6].sum()),
            "ever_min_sats": ever_min_sats, "groups_ever_at_or_above": ever_groups,
            "groups_now_at_or_above": now_groups,
            "tx_io_rows": rp.rows + dead_outputs, "unspendable_sats": dead_sats,
            "cost_checks": daily["cost_checks"] + 1,
            "content_sha256": h.hexdigest(),
            "checks": {"every day: cohorts = all coins, nothing negative": True,
                       "cost bases = exact total (yearly and at the tip)": True,
                       "tip = state run (totals and scope x type x size)": True,
                       "unspendable outputs = the unspendable file": True},
            "seconds": round(time.monotonic() - t0, 1)}
    (tmp / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    tmp.rename(out)
    log(f"cohorts: {done['rows']} rows ({per_scope}) for {done['days']} days "
        f"{done['first_day']} … {done['last_day']}; at the tip {int(total[0])} wallet groups "
        f"hold {supply / 1e8:.8f} BTC, cost basis {cost_total // 10**16} USD = state run "
        f"{state.name}")
    log(f"cohorts: {ever_groups} wallet groups held >= {ever_min_sats / 1e8:g} BTC at the end "
        f"of some day ({now_groups} hold that much at the tip)")
    log(f"cohorts DONE: {out} in {done['seconds']} s; final days before "
        f"{done['final_day_before']}")
    return done


__all__ = ["CohortError", "StateError", "build", "band_ranges", "seen_days"]
