"""Redesign step R3: wallet groups on disk – the scripts ever spent together (rule L1).

Reads only the durable files of R2 (`durable_ids`: `tx_io/`, `tx_io_tip/`, its checkpoint).
Files only; no Bitcoin Core, no database, no names (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.2).

Rules, unchanged from `exchange-flows/1`:
  L0 (`coinjoin-shape/1`)  a transaction is left out when its most frequent output value occurs
      n_equal >= 3 times, it has at least n_equal different input scripts and at most
      2 * n_equal outputs; or when it has at least 50 inputs and at least 50 outputs.
      Computed from tx_io itself, so history and tip use one code path.
  L1  all input scripts of any other transaction belong to one wallet group.

Files under `<durable>/wallet_groups/`:
  parent.u32              little-endian uint32 per script id: a root points to itself. On a merge
                          the HIGHER root is linked under the LOWER one, so the id of a wallet
                          group is its oldest script and never changes while the group lives.
                          Path compression keeps the trees flat.
  merge_log/<range>.parquet   append-only, per finished height range:
                          height, tx_index, absorbed_id, survivor_id – tx_index is the first
                          transaction of the block that joined the absorbed group
  merge_log_tip/<height>.parquet  the blocks of the unfinished range, folded in at its end
  _checkpoint.json        last block, scripts, merges; written after the log
  _dirty                  exists while parent.u32 is being changed

The merge log is the durable truth, parent.u32 a cache of it: every id is absorbed at most
once, so `parent[absorbed] = survivor` over the log rebuilds the array. After an interruption
(`_dirty` exists) the log is cut back to the checkpoint and the array is rebuilt from it; the
checkpoint only moves forward. `parent_at` gives the membership at any past height the same way.

Entity guard (step R4, optional): `WalletGroups(durable, guard=EntityGuard(...))`. A
transaction whose input scripts lie in wallet groups of two different entities is not merged
at all – no union is made from it, whatever the order of its inputs – and it is appended to
`refused_merges.jsonl` (height, tx_index, the two groups and entities). Without a guard the
grouping depends on no name. The file is cut back to the checkpoint after an interruption.
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import numpy as np

from blockchain.bitcoin import durable_ids as di
from blockchain.bitcoin.entity_cluster import _components, tx_edges

SCHEMA_VERSION = "wallet-groups/1"
L0_RULE = "coinjoin-shape/1"
MIN_EQUAL = 3
MANY = 50
STEP = 1 << 24


class GroupError(RuntimeError):
    """A check failed; the run stops. The checkpoint is not moved."""


def _log_schema():
    import pyarrow as pa

    return pa.schema([("height", pa.int32()), ("tx_index", pa.int32()),
                      ("absorbed_id", pa.uint32()), ("survivor_id", pa.uint32())])


def _write_log(rows: list[np.ndarray], path: Path) -> int:
    """rows: arrays (k, 4) of height, tx_index, absorbed, survivor. One way to write a log."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    m = np.concatenate(rows) if rows else np.empty((0, 4), dtype=np.int64)
    m = m[np.lexsort((m[:, 2], m[:, 1], m[:, 0]))]
    table = pa.table({"height": m[:, 0], "tx_index": m[:, 1], "absorbed_id": m[:, 2],
                      "survivor_id": m[:, 3]}).cast(_log_schema())
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd", row_group_size=1 << 20)
    os.replace(tmp, path)
    return len(m)


def _read_log(path: Path) -> np.ndarray:
    import pyarrow.parquet as pq

    t = pq.read_table(path)
    return np.stack([t.column(c).to_numpy().astype(np.int64) for c in t.column_names], axis=1)


def coinjoin_keys(in_key: np.ndarray, in_script: np.ndarray, out_key: np.ndarray,
                  out_sats: np.ndarray) -> np.ndarray:
    """L0: the transactions (keys, sorted) that are left out of merging.

    `in_key` / `out_key` name the transaction of every input / output row."""
    keys, n_in = np.unique(in_key, return_counts=True)
    if not len(keys):
        return keys
    tx, _ = _runs(np.searchsorted(keys, in_key), in_script)
    n_scripts = np.bincount(tx, minlength=len(keys))
    mine = np.isin(out_key, keys)
    at = np.searchsorted(keys, out_key[mine])
    n_out = np.bincount(at, minlength=len(keys))
    n_equal = np.zeros(len(keys), dtype=np.int64)
    tx, counts = _runs(at, out_sats[mine])
    np.maximum.at(n_equal, tx, counts)
    flagged = (((n_equal >= MIN_EQUAL) & (n_scripts >= n_equal) & (n_out <= 2 * n_equal))
               | ((n_in >= MANY) & (n_out >= MANY)))
    return keys[flagged]


def _runs(first: np.ndarray, second: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The distinct (first, second) pairs: `first` of each pair and how often it occurs."""
    order = np.lexsort((second, first))
    f, s2 = first[order], second[order]
    new = np.ones(len(f), dtype=bool)
    new[1:] = (f[1:] != f[:-1]) | (s2[1:] != s2[:-1])
    at = np.nonzero(new)[0]
    return f[at], np.diff(np.append(at, len(f)))


class EntityGuard:
    """Which wallet group belongs to which entity, kept current while the groups merge."""

    def __init__(self, groups: dict[int, str]):
        self.entity = {int(g): e for g, e in groups.items()}
        self.refused: list[dict] = []
        self._index()

    @classmethod
    def from_naming(cls, naming: Path) -> EntityGuard:
        """The named wallet groups of a naming run (label scope `all`)."""
        import pyarrow.parquet as pq

        rows = pq.read_table(naming / "group_entities.parquet").to_pylist()
        return cls({r["wallet_group"]: r["entity_name"] for r in rows
                    if r["label_scope"] == "all" and r["entity_name"]})

    def _index(self) -> None:
        self.names = sorted(set(self.entity.values()))
        number = {e: k for k, e in enumerate(self.names, 1)}
        self.named = np.array(sorted(self.entity), dtype=np.uint32)
        self.code = np.array([number[self.entity[g]] for g in self.named.tolist()],
                             dtype=np.int64)

    def rebase(self, find) -> None:
        """Move the names to today's roots (groups absorbed since the naming was built)."""
        now: dict[int, str] = {}
        if self.entity:
            keys = np.array(sorted(self.entity), dtype=np.uint32)
            for g, r in zip(keys.tolist(), find(keys).tolist(), strict=True):
                if now.setdefault(r, self.entity[g]) != self.entity[g]:
                    raise GroupError(
                        f"wallet group {r} already holds {now[r]} and {self.entity[g]}: the "
                        "groups were advanced without the guard – build the naming again")
        self.entity = now
        self._index()

    def codes(self, roots: np.ndarray) -> np.ndarray:
        """Entity number (> 0) of each root, 0 for a group without an entity."""
        if not len(self.named):
            return np.zeros(len(roots), dtype=np.int64)
        at = np.searchsorted(self.named, roots)
        at[at == len(self.named)] = 0
        return np.where(self.named[at] == roots, self.code[at], 0)

    def absorb(self, absorbed: np.ndarray, survivor: np.ndarray) -> None:
        """The survivor of a merge inherits the entity of what it absorbed."""
        named = self.codes(absorbed) > 0
        if named.any():
            for a, s in zip(absorbed[named].tolist(), survivor[named].tolist(), strict=True):
                self.entity[s] = self.entity.pop(a)
            self._index()


class WalletGroups:
    """The wallet groups at their checkpoint; `advance` follows the durable files."""

    def __init__(self, durable: Path, log=print, guard: EntityGuard | None = None):
        self.guard = guard
        self.durable = durable
        self.dir = durable / "wallet_groups"
        self.log = log
        self.ids = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
        self.range_size = int(self.ids["range_size"])
        for d in ("merge_log", "merge_log_tip"):
            (self.dir / d).mkdir(parents=True, exist_ok=True)
        cp_file = self.dir / "_checkpoint.json"
        if cp_file.exists():
            self.cp = json.loads(cp_file.read_text(encoding="utf-8"))
            if self.cp["schema_version"] != SCHEMA_VERSION:
                raise GroupError(f"schema {self.cp['schema_version']} != {SCHEMA_VERSION}")
        else:
            self.cp = {"schema_version": SCHEMA_VERSION, "l0_rule": L0_RULE, "height": -1,
                       "scripts": 0, "merges": 0, "skipped_coinjoin_txs": 0}
        if self.cp["height"] > self.ids["height"]:
            raise GroupError(f"the wallet groups are at {self.cp['height']}, the durable ids "
                             f"only at {self.ids['height']}")
        self.height = int(self.cp["height"])
        self._recover()
        if guard is not None:
            guard.rebase(self.find)
            if len(self.parent):
                self.parent.flush()

    # ------------------------------------------------------------ files

    def _recover(self) -> None:
        for p in self.dir.rglob("*.tmp"):
            p.unlink()
        for p in (self.dir / "merge_log").glob("*.parquet"):
            if int(p.stem.split("_")[1]) - 1 > self.height:
                p.unlink()
        kept = [r for r in self._refused() if r["height"] <= self.height]
        if len(kept) != len(self._refused()):
            self._write_refused(kept)
        open_range = (self.height + 1) // self.range_size * self.range_size
        for p in (self.dir / "merge_log_tip").glob("*.parquet"):
            if not open_range <= int(p.stem) <= self.height:
                p.unlink()
        path = self.dir / "parent.u32"
        scripts = int(self.cp["scripts"])
        stale = ((self.dir / "_dirty").exists() or not path.exists()
                 or path.stat().st_size != 4 * scripts)
        if stale:
            (self.dir / "_dirty").touch()
            self.log(f"wallet groups: rebuilding parent.u32 from the merge log "
                     f"({scripts} scripts, height {self.height})")
            _identity(path, 0, scripts)
            parent = self._map(scripts)
            for rows in _logs(self.dir, self.height):
                parent[rows[:, 2]] = rows[:, 3]
            if scripts:
                parent.flush()
            (self.dir / "_dirty").unlink()
        self.parent = self._map(scripts)

    def _refused(self) -> list[dict]:
        path = self.dir / "refused_merges.jsonl"
        if not path.exists():
            return []
        return [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x]

    def _write_refused(self, rows: list[dict]) -> None:
        path = self.dir / "refused_merges.jsonl"
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows),
                       encoding="utf-8")
        os.replace(tmp, path)

    def _map(self, scripts: int):
        if not scripts:
            return np.zeros(0, dtype="<u4")
        return np.memmap(self.dir / "parent.u32", dtype="<u4", mode="r+", shape=(scripts,))

    def _grow(self, scripts: int) -> None:
        have = len(self.parent)
        if scripts < have:
            raise GroupError("the durable ids shrank")
        if scripts > have:
            if have:
                self.parent.flush()
            del self.parent
            _identity(self.dir / "parent.u32", have, scripts)
            self.parent = self._map(scripts)

    # ------------------------------------------------------------ the rule

    def find(self, x: np.ndarray) -> np.ndarray:
        """Roots of the given ids (vectorised; compresses the paths of the ids asked)."""
        parent = self.parent
        root = parent[x]
        while True:
            up = parent[root]
            if np.array_equal(up, root):
                break
            root = up
        parent[x] = root
        return root

    def _union(self, a: np.ndarray, b: np.ndarray, tx: np.ndarray, height: int = -1,
               one_tx: bool = False) -> np.ndarray:
        """Merge along the edges of one block; returns rows (tx_index, absorbed, survivor)."""
        ra, rb = self.find(a), self.find(b)
        live = ra != rb
        if not live.any():
            return np.empty((0, 3), dtype=np.int64)
        a, b = a[live], b[live]
        ra, rb, tx = ra[live], rb[live], tx[live].astype(np.int64)
        roots, inv = np.unique(np.concatenate([ra, rb]), return_inverse=True)
        ia, ib = inv[:len(ra)], inv[len(ra):]
        head = _components(len(roots), ia, ib)
        survivor = roots[head]                                # the lowest id of the component
        if self.guard is not None:
            code = self.guard.codes(roots)
            named = code > 0
            if named.any():
                low = np.full(len(roots), np.iinfo(np.int64).max, dtype=np.int64)
                high = np.zeros(len(roots), dtype=np.int64)
                np.minimum.at(low, head[named], code[named])
                np.maximum.at(high, head[named], code[named])
                clash = (high > 0) & (low != high)
                if clash.any():
                    if one_tx:              # this transaction joins two entities: no union at all
                        at = np.flatnonzero(named & clash[head])
                        first = at[0]
                        other = at[code[at] != code[first]][0]
                        self.guard.refused.append({
                            "height": int(height), "tx_index": int(tx[0]),
                            "wallet_group_a": int(roots[first]),
                            "entity_a": self.guard.names[int(code[first]) - 1],
                            "wallet_group_b": int(roots[other]),
                            "entity_b": self.guard.names[int(code[other]) - 1]})
                        return np.empty((0, 3), dtype=np.int64)
                    rows = [self._union(a[tx == t], b[tx == t], tx[tx == t], height, True)
                            for t in np.unique(tx).tolist()]   # in the order of the block
                    return np.concatenate(rows)
        first_tx = np.full(len(roots), np.iinfo(np.int64).max, dtype=np.int64)
        np.minimum.at(first_tx, ia, tx)
        np.minimum.at(first_tx, ib, tx)
        moved = survivor != roots
        self.parent[roots[moved]] = survivor[moved]
        if self.guard is not None:
            self.guard.absorb(roots[moved], survivor[moved])
        return np.stack([first_tx[moved], roots[moved].astype(np.int64),
                         survivor[moved].astype(np.int64)], axis=1)

    def _blocks(self, table) -> tuple[dict[int, np.ndarray], int]:
        """The merges of whole blocks (a tx_io table) -> rows per height, skipped transactions."""
        height = table.column("height").to_numpy().astype(np.int64)
        tx = table.column("tx_index").to_numpy().astype(np.int64)
        side = table.column("side").to_numpy()
        script = table.column("script_id").to_numpy()
        sats = table.column("sats").to_numpy()
        key = (height << 32) | tx
        ins = side == 0
        skip = coinjoin_keys(key[ins], script[ins], key[~ins], sats[~ins])
        a, b, edge_key = tx_edges(key[ins], script[ins], skip)
        out: dict[int, np.ndarray] = {}
        edge_h = edge_key >> 32
        blocks, starts = np.unique(edge_h, return_index=True)
        ends = np.append(starts[1:], len(edge_h))[:len(starts)]
        for h, lo, hi in zip(blocks.tolist(), starts.tolist(), ends.tolist(), strict=True):
            rows = self._union(a[lo:hi], b[lo:hi], edge_key[lo:hi] & 0xFFFFFFFF, h)
            if len(rows):
                out[h] = np.concatenate([np.full((len(rows), 1), h, dtype=np.int64), rows],
                                        axis=1)
        return out, len(skip)

    # ------------------------------------------------------------ following

    def advance(self, max_ranges: int | None = None) -> dict:
        """Follow the durable files from the checkpoint to their tip (or `max_ranges` steps)."""
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        target = int(self.ids["height"])
        if self.height >= target:
            return self.cp
        (self.dir / "_dirty").touch()
        self._grow(int(self.ids["scripts"]))
        columns = ["height", "tx_index", "side", "script_id", "sats"]
        size, steps, t0 = self.range_size, 0, time.monotonic()
        while self.height < target and (max_ranges is None or steps < max_ranges):
            nxt = self.height + 1
            start = nxt // size * size
            name = f"{di.range_name(start, start + size)}.parquet"
            whole = self.durable / "tx_io" / name
            tip_dir = self.dir / "merge_log_tip"
            if whole.exists():
                table = pq.read_table(whole, columns=columns)
                if nxt > start:
                    table = table.filter(pc.greater_equal(table.column("height"), nxt))
                rows, skipped = self._blocks(table)
                kept = [_read_log(tip_dir / f"{h:07d}.parquet") for h in range(start, nxt)]
                merges = sum(len(r) for r in rows.values())
                _write_log([*kept, *rows.values()], self.dir / "merge_log" / name)
                upto, done_tip = start + size - 1, True
            else:
                table = pq.read_table(self.durable / "tx_io_tip" / f"{nxt:07d}.parquet",
                                      columns=columns)
                rows, skipped = self._blocks(table)
                merges = _write_log(list(rows.values()), tip_dir / f"{nxt:07d}.parquet")
                upto, done_tip = nxt, False
            if self.guard is not None and self.guard.refused:
                self._write_refused([*self._refused(), *self.guard.refused])
                self.guard.refused = []
            self.cp = {**self.cp, "height": upto, "scripts": len(self.parent),
                       "merges": self.cp["merges"] + merges,
                       "skipped_coinjoin_txs": self.cp["skipped_coinjoin_txs"] + skipped,
                       "block_hash": self.ids["block_hash"] if upto == target else None,
                       "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
            di._write_json(self.dir / "_checkpoint.json", self.cp)
            self.height = upto
            if done_tip:
                for p in tip_dir.glob("*.parquet"):
                    p.unlink()
            steps += 1
            if steps % 50 == 0:
                self.log(f"wallet groups: block {upto}, {self.cp['merges']} merges, "
                         f"{round(time.monotonic() - t0)} s")
        if len(self.parent):
            self.parent.flush()
        (self.dir / "_dirty").unlink()
        return self.cp

    def roots(self) -> np.ndarray:
        """The wallet group (= its oldest script id) of every script; flattens the array."""
        for a in range(0, len(self.parent), STEP):
            self.find(np.arange(a, min(a + STEP, len(self.parent)), dtype=np.uint32))
        return self.parent

    def groups(self) -> int:
        return len(self.parent) - int(self.cp["merges"])


def _identity(path: Path, have: int, scripts: int) -> None:
    """parent.u32 = its first `have` entries + every later id pointing to itself."""
    with open(path, "r+b" if path.exists() and have else "wb") as f:
        f.truncate(4 * have)
        f.seek(4 * have)
        for a in range(have, scripts, STEP):
            f.write(np.arange(a, min(a + STEP, scripts), dtype="<u4").tobytes())
        f.flush()
        os.fsync(f.fileno())


def _logs(groups: Path, height: int):
    """The merge-log rows up to `height`, file by file."""
    for p in sorted((groups / "merge_log").glob("*.parquet")):
        start, end = (int(x) for x in p.stem.split("_"))
        if start > height:
            break
        rows = _read_log(p)
        yield rows if end - 1 <= height else rows[rows[:, 0] <= height]
    for p in sorted((groups / "merge_log_tip").glob("*.parquet")):
        if int(p.stem) <= height:
            yield _read_log(p)


def parent_at(durable: Path, height: int) -> np.ndarray:
    """The wallet group of every script that existed after block `height` (in memory)."""
    cp = json.loads((durable / "wallet_groups" / "_checkpoint.json").read_text(encoding="utf-8"))
    if not 0 <= height <= cp["height"]:
        raise GroupError(f"height {height} is outside 0 … {cp['height']}")
    first = np.fromfile(durable / "height_first_id.u32", dtype="<u4")
    parent = np.arange(int(first[height + 1]), dtype=np.uint32)
    for rows in _logs(durable / "wallet_groups", height):
        parent[rows[:, 2]] = rows[:, 3]
    while True:
        up = parent[parent]
        if np.array_equal(up, parent):
            return parent
        parent = up


def compare(durable: Path, cluster: Path, log=print) -> dict:
    """The acceptance test of R2 + R3: the partition against an `entity_cluster` result.

    `cluster` holds entity_map.npy (old ids) and _cluster_done.json of the SAME export tip.
    The old run refused merges between two published owners; the new grouping has no names, so
    the old partition must be a refinement of the new one (no script of an old group in two new
    groups) and the new one has at most `refused_merges` fewer groups."""
    done = json.loads((cluster / "_cluster_done.json").read_text(encoding="utf-8"))
    build = json.loads((durable / "_build.json").read_text(encoding="utf-8"))
    wg = WalletGroups(durable, log)
    if wg.height != build["tip_height"]:
        raise GroupError(f"the wallet groups are at {wg.height}, the history was built to "
                         f"{build['tip_height']} – compare before following the tip")
    old = np.load(cluster / "entity_map.npy", mmap_mode="r")
    perm = np.load(durable / "new_of_old.npy", mmap_mode="r")
    if not len(old) == len(perm) == len(wg.parent) == done["scripts"]:
        raise GroupError("the two runs do not hold the same scripts")
    new = wg.roots()
    split = 0
    for a in range(0, len(old), STEP):
        o = np.asarray(old[a:a + STEP])
        mine = np.asarray(new[np.asarray(perm[a:a + STEP])])
        of_root = np.asarray(new[np.asarray(perm[o])])
        split += int(np.count_nonzero(mine != of_root))
    groups = 0
    for a in range(0, len(new), STEP):
        part = np.asarray(new[a:a + STEP])
        groups += int(np.count_nonzero(part == np.arange(a, a + len(part), dtype=np.uint32)))
    fewer = done["entities"] - groups
    result = {"scripts": len(new), "old_groups": done["entities"], "new_groups": groups,
              "old_refused_merges": done["refused_merges"],
              "scripts_of_an_old_group_in_another_new_group": split,
              "groups_fewer_than_old": fewer,
              "checks": {
                  "no old group is split": split == 0,
                  "groups = scripts - merges": groups == wg.groups(),
                  "groups differ only by the old refused merges":
                      0 <= fewer <= done["refused_merges"],
                  "coinjoin transactions = the old run's":
                      wg.cp["skipped_coinjoin_txs"] == done["skipped_coinjoin_txs"]}}
    di._write_json(durable / "wallet_groups" / "_compare.json", {**result, "cluster": str(cluster)})
    return result
