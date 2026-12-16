"""PHASE 5b-1: entities from scripts – CoinJoin filter (L0) and the common-input rule (L1).

Files only. Inputs (docs/blockchain/PHASE5_PLAN.md §5):
  <entities>/tx_inputs/<range>.parquet      spent outputs by spending transaction, with script_id
                                            (blockchain/bitcoin/entity_inputs.py)
  <entities>/coinjoin_flags/<range>.parquet transactions excluded from merging (L0)
  the label registry (label_scripts.parquet + address_labels.parquet)
Rule L1: all input scripts of a transaction that is not flagged by L0 belong to one entity.

The union-find lives in numpy arrays indexed by script_id (dense, uint32):
  parent  the representative chain; a root points to itself
  size    scripts in the entity (valid at roots)
  label   id of the published owner inside the entity (0 = none; valid at roots)
One step per block, vectorised: find the roots of both ends of every edge, label the connected
components of the block's root graph, hang every root under the LARGEST root of its component
(union by size; ties -> the smaller id), so trees stay shallow; `find` also compresses the
paths it walks. An entity id is the script id of its root – stable only within one run's files.

Guard: a component that would join two DIFFERENT published owners (exchange / custodian / ETF;
`seed_types` can widen it for a diagnostic run)
is not merged as a whole; its edges are replayed one by one and every edge that would join two
owners is refused and logged. A registry label flagged `conflict` is never a seed.
Merge log: (height, old_root, new_root) per absorbed root – replaying it up to a height gives
the membership at that height (no look-ahead).
Bridges: every edge that joins two entities which both already hold BRIDGE_MIN scripts is
written to big_merges.parquet with its transaction and the two sizes before the block – the
audit trail for judging whether a large entity grew by legitimate merges.
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

import numpy as np

SCHEMA_VERSION = "entity-cluster/1"
SEED_TYPES = ("exchange", "custodian", "etf")
HOLDOUT_CONFIDENCE = ("signed", "self_published")
BRIDGE_MIN = 10_000   # an edge joining two entities of at least this many scripts is logged


class ClusterError(RuntimeError):
    """A consistency check failed; nothing half-written is kept."""


class UnionFind:
    def __init__(self, n: int, labels: dict[int, int] | None = None):
        self.parent = np.arange(n, dtype=np.uint32)
        self.size = np.ones(n, dtype=np.uint32)
        self.label = np.zeros(n, dtype=np.int16)
        for script_id, owner in (labels or {}).items():
            self.label[script_id] = owner

    def find(self, x: np.ndarray) -> np.ndarray:
        """Roots of the given ids (vectorised, with path compression for the ids asked)."""
        parent = self.parent
        root = parent[x]
        while True:
            up = parent[root]
            if np.array_equal(up, root):
                break
            root = up
        parent[x] = root
        return root

    def union_edges(self, a: np.ndarray, b: np.ndarray):
        """Merge along the edges (a[i], b[i]).

        Returns (old_roots, new_roots, refused): absorbed roots with the root they now hang
        under, and the indices of edges refused by the analyst guard.
        """
        empty = np.empty(0, dtype=np.uint32)
        if len(a) == 0:
            return empty, empty, np.empty(0, dtype=np.int64)
        ra, rb = self.find(a), self.find(b)
        live = np.nonzero(ra != rb)[0]
        if len(live) == 0:
            return empty, empty, np.empty(0, dtype=np.int64)
        ra, rb = ra[live], rb[live]
        roots, inv = np.unique(np.concatenate([ra, rb]), return_inverse=True)
        ia, ib = inv[:len(ra)], inv[len(ra):]
        comp = _components(len(roots), ia, ib)
        lab = self.label[roots].astype(np.int32)
        lo = np.full(len(roots), np.iinfo(np.int32).max, dtype=np.int32)
        hi = np.zeros(len(roots), dtype=np.int32)
        owned = lab > 0
        np.minimum.at(lo, comp[owned], lab[owned])
        np.maximum.at(hi, comp[owned], lab[owned])
        clash = (hi > 0) & (lo != hi)            # per component representative
        refused = np.empty(0, dtype=np.int64)
        # representative of a component: its largest root (ties: the smaller id)
        order = np.lexsort((roots, -self.size[roots].astype(np.int64), comp))
        head = np.ones(len(roots), dtype=bool)
        head[1:] = comp[order][1:] != comp[order][:-1]
        rep_of = np.empty(len(roots), dtype=np.uint32)
        rep_of[comp[order][head]] = roots[order][head]
        if clash.any():
            bad = clash[comp]                    # roots inside a clashing component
            slow = np.nonzero(bad[ia])[0]
            olds, news, refused_local = self._union_guarded(ra[slow], rb[slow])
            refused = live[slow[refused_local]]
            keep = ~bad
            roots, comp_roots = roots[keep], rep_of[comp[keep]]
            hi_roots = hi[comp[keep]]
        else:
            olds = news = empty
            comp_roots, hi_roots = rep_of[comp], hi[comp]
        moved = comp_roots != roots
        old, new = roots[moved], comp_roots[moved]
        np.add.at(self.size, new, self.size[old])
        self.parent[old] = new
        self.label[comp_roots] = hi_roots.astype(np.int16)
        if len(olds):
            old, new = np.concatenate([old, olds]), np.concatenate([new, news])
        return old, new, refused

    def _union_guarded(self, ra: np.ndarray, rb: np.ndarray):
        """Edge by edge (rare): refuse an edge that would join two different owners."""
        olds, news, refused = [], [], []
        parent, label, size = self.parent, self.label, self.size
        for i, (x, y) in enumerate(zip(ra.tolist(), rb.tolist(), strict=True)):
            while parent[x] != x:
                x = int(parent[x])
            while parent[y] != y:
                y = int(parent[y])
            if x == y:
                continue
            lx, ly = int(label[x]), int(label[y])
            if lx and ly and lx != ly:
                refused.append(i)
                continue
            new, old = (x, y) if (int(size[x]), -x) > (int(size[y]), -y) else (y, x)
            parent[old] = new
            size[new] += size[old]
            label[new] = lx or ly
            olds.append(old)
            news.append(new)
        return (np.array(olds, dtype=np.uint32), np.array(news, dtype=np.uint32),
                np.array(refused, dtype=np.int64))

    def roots(self, chunk: int = 1 << 26) -> np.ndarray:
        """Final entity id (= root script id) of every script; fully compresses `parent`."""
        parent = self.parent
        for start in range(0, len(parent), chunk):
            x = np.arange(start, min(start + chunk, len(parent)), dtype=np.uint32)
            self.find(x)
        return parent


def _components(n: int, ia: np.ndarray, ib: np.ndarray) -> np.ndarray:
    """Smallest node index of the connected component of every node 0..n-1."""
    comp = np.arange(n, dtype=np.int64)
    while True:
        low = np.minimum(comp[ia], comp[ib])
        before = comp.copy()
        np.minimum.at(comp, ia, low)
        np.minimum.at(comp, ib, low)
        while True:                               # pointer jumping
            jump = comp[comp]
            if np.array_equal(jump, comp):
                break
            comp = jump
        if np.array_equal(comp, before):
            return comp


def tx_edges(tx: np.ndarray, script: np.ndarray, skip: np.ndarray | None = None):
    """L1 edges of one block: (first input script of the transaction, every other one).

    `tx` (transaction index of every input, sorted) and `script` (its script id) are parallel;
    `skip` = transaction indices excluded by L0. Returns (a, b, tx_of_edge).
    """
    if len(tx) == 0:
        e = np.empty(0, dtype=np.uint32)
        return e, e, np.empty(0, dtype=tx.dtype)
    first = np.ones(len(tx), dtype=bool)
    first[1:] = tx[1:] != tx[:-1]
    anchor = script[np.nonzero(first)[0][np.cumsum(first) - 1]]
    keep = ~first & (script != anchor)
    if skip is not None and len(skip):
        keep &= ~np.isin(tx, skip)
    return anchor[keep], script[keep], tx[keep]


def load_seeds(labels_root: Path, seed_types: tuple[str, ...] = SEED_TYPES) -> dict:
    """Published owners of scripts from the label registry (needs labels_match to have run).

    A script is a seed when all its exchange / custodian / ETF labels agree on one name and none
    is flagged `conflict`; third-party hints (confidence `third_party`) are never seeds.
    Mining-pool labels are NOT seeds: the diagnostic run of 2026-11-18 with pools as owners
    refused 69 751 merges, almost all between two pools' reward addresses spent together from
    block ~705 000 on – such addresses are evidently held by one wallet operator (an exchange
    or custodian), so a pool name must not be propagated to an entity.
    20 % of the seeds with signed / self-published confidence are held out (chosen by the first
    byte of the script hash) to measure what the rules recover.
    Returns {"owners": [None, name, …], "meta": {name: {type, public_use}},
             "seed": {script_id: owner id}, "held_out": {script_id: owner id}}.
    """
    import pyarrow.parquet as pq

    ids = {r["script_sha256"]: r["script_id"]
           for r in pq.read_table(labels_root / "label_scripts.parquet",
                                  columns=["script_sha256", "script_id"]).to_pylist()
           if r["script_id"] is not None}
    names: dict[bytes, set] = {}
    strong: set[bytes] = set()
    bad: set[bytes] = set()
    meta: dict[str, dict] = {}
    for r in pq.read_table(labels_root / "address_labels.parquet", columns=[
            "script_sha256", "entity_name", "entity_type", "confidence", "conflict",
            "public_use"]).to_pylist():
        if r["entity_type"] not in seed_types or r["confidence"] == "third_party":
            continue
        sha = r["script_sha256"]
        names.setdefault(sha, set()).add(r["entity_name"])
        if r["conflict"]:
            bad.add(sha)
        if r["confidence"] in HOLDOUT_CONFIDENCE:
            strong.add(sha)
        m = meta.setdefault(r["entity_name"], {"type": r["entity_type"], "public_use": True})
        m["public_use"] = m["public_use"] and bool(r["public_use"])
    owners = [None, *sorted(meta)]
    number = {n: i for i, n in enumerate(owners) if n}
    seed, held = {}, {}
    for sha, ns in names.items():
        if sha in bad or len(ns) != 1 or sha not in ids:
            continue
        target = held if sha in strong and sha[0] < 51 else seed
        target[ids[sha]] = number[next(iter(ns))]
    return {"owners": owners, "meta": meta, "seed": seed, "held_out": held,
            "seed_types": list(seed_types)}


def _write(table, path: Path) -> None:
    import pyarrow.parquet as pq

    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, path)


def cluster(ent: Path, seeds: dict, *, out: Path | None = None, log=print) -> dict:
    """L1 over every range of <ent>/tx_inputs in height order; writes the entity files.

    `out` (default: <ent>) receives entity_merges/, refused_merges/, entity_map.npy,
    entity_sizes.parquet, entity_labels.parquet and _cluster_done.json – a second run with
    other rules goes to its own directory and leaves the first one untouched."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    t0 = time.monotonic()
    n = json.loads((ent / "script_index" / "parts.json").read_text(encoding="utf-8"))["scripts"]
    owners = seeds["owners"]
    uf = UnionFind(n, seeds["seed"])
    out = out or ent
    out.mkdir(parents=True, exist_ok=True)
    merges_dir = out / "entity_merges"
    merges_dir.mkdir(exist_ok=True)
    files = sorted(p for p in (ent / "tx_inputs").glob("*.parquet"))
    refused_dir = out / "refused_merges"
    refused_dir.mkdir(exist_ok=True)
    n_refused = 0
    totals = {"edges": 0, "merges": 0, "skipped_coinjoin_txs": 0}
    bridges: list[np.ndarray] = []      # rows: height, tx_index, root_a, size_a, root_b, size_b
    for k, path in enumerate(files, 1):
        t = pq.read_table(path, columns=["spent_height", "spent_tx_index", "script_id"])
        height = t.column(0).to_numpy()
        tx = t.column(1).to_numpy()
        script = t.column(2).to_numpy().astype(np.uint32)
        f = pq.read_table(ent / "coinjoin_flags" / path.name, columns=["height", "tx_index"])
        f_height, f_tx = f.column(0).to_numpy(), f.column(1).to_numpy()
        totals["skipped_coinjoin_txs"] += len(f_height)
        log_h, log_old, log_new = [], [], []
        refused_rows: list[tuple] = []
        blocks, starts = np.unique(height, return_index=True)
        ends = np.append(starts[1:], len(height))[:len(starts)]   # a range without spends
        f_lo = np.searchsorted(f_height, blocks, "left")
        f_hi = np.searchsorted(f_height, blocks, "right")
        for h, lo, hi, flo, fhi in zip(blocks.tolist(), starts.tolist(), ends.tolist(),
                                       f_lo.tolist(), f_hi.tolist(), strict=True):
            a, b, edge_tx = tx_edges(tx[lo:hi], script[lo:hi], f_tx[flo:fhi])
            totals["edges"] += len(a)
            if len(a):
                ea, eb = uf.find(a), uf.find(b)
                sa, sb = uf.size[ea], uf.size[eb]
                hit = np.nonzero((ea != eb) & (sa >= BRIDGE_MIN) & (sb >= BRIDGE_MIN))[0]
                if len(hit):
                    rows = np.stack([np.full(len(hit), h, dtype=np.int64),
                                     edge_tx[hit].astype(np.int64), ea[hit].astype(np.int64),
                                     sa[hit].astype(np.int64), eb[hit].astype(np.int64),
                                     sb[hit].astype(np.int64)], axis=1)
                    bridges.append(np.unique(rows, axis=0))
            old, new, refused = uf.union_edges(a, b)
            if len(old):
                log_h.append(np.full(len(old), h, dtype=np.int32))
                log_old.append(old)
                log_new.append(new)
            if len(refused):
                la = uf.label[uf.find(a[refused])].tolist()
                lb = uf.label[uf.find(b[refused])].tolist()
                refused_rows.extend(
                    (h, t, owners[x], owners[y])
                    for t, x, y in zip(edge_tx[refused].tolist(), la, lb, strict=True))
        cat = lambda xs, dt: np.concatenate(xs) if xs else np.empty(0, dtype=dt)  # noqa: E731
        merged = cat(log_old, np.uint32)
        totals["merges"] += len(merged)
        _write(pa.table({"height": cat(log_h, np.int32), "old_root": merged,
                         "new_root": cat(log_new, np.uint32)}), merges_dir / path.name)
        n_refused += len(refused_rows)
        _write(pa.table({"height": pa.array([r[0] for r in refused_rows], pa.int32()),
                         "tx_index": pa.array([r[1] for r in refused_rows], pa.int32()),
                         "owner_a": pa.array([r[2] for r in refused_rows], pa.string()),
                         "owner_b": pa.array([r[3] for r in refused_rows], pa.string())}),
               refused_dir / path.name)
        if k % 50 == 0 or k == len(files):
            log(f"cluster: range {k}/{len(files)}, {totals['merges']} merges, "
                f"{n_refused} refused")
    t1 = time.monotonic()
    roots = uf.roots()
    tmp = out / "entity_map.npy.tmp"
    with open(tmp, "wb") as fh:
        np.save(fh, roots)
    os.replace(tmp, out / "entity_map.npy")
    br = np.concatenate(bridges) if bridges else np.empty((0, 6), dtype=np.int64)
    _write(pa.table({"height": br[:, 0].astype(np.int32), "tx_index": br[:, 1].astype(np.int32),
                     "root_a": br[:, 2].astype(np.uint32), "size_a": br[:, 3],
                     "root_b": br[:, 4].astype(np.uint32), "size_b": br[:, 5],
                     "entity_id": roots[br[:, 2]]}), out / "big_merges.parquet")
    is_root = np.zeros(n, dtype=bool)
    step = 1 << 26
    for start in range(0, n, step):
        end = min(start + step, n)
        is_root[start:end] = roots[start:end] == np.arange(start, end, dtype=np.uint32)
    n_entities = int(is_root.sum())
    big = np.nonzero(is_root & (uf.size > 1))[0].astype(np.uint32)
    sizes = uf.size[big]
    order = np.argsort(sizes, kind="stable")[::-1]
    labels = uf.label[big]
    _write(pa.table({"entity_id": big[order], "scripts": sizes[order],
                     "owner": pa.array([owners[int(x)] for x in labels[order]], pa.string())}),
           out / "entity_sizes.parquet")
    owned = np.nonzero(is_root & (uf.label > 0))[0].astype(np.uint32)
    meta = seeds["meta"]
    _write(pa.table({
        "entity_id": owned, "scripts": uf.size[owned],
        "entity_name": pa.array([owners[int(x)] for x in uf.label[owned]], pa.string()),
        "entity_type": pa.array([meta[owners[int(x)]]["type"] for x in uf.label[owned]],
                                pa.string()),
        "confidence": pa.array(["derived"] * len(owned), pa.string()),
        "public_use": pa.array([meta[owners[int(x)]]["public_use"] for x in uf.label[owned]],
                               pa.bool_())}), out / "entity_labels.parquet")
    per_owner: dict[str, dict] = {}
    for name in owners:
        if name:
            per_owner[name] = {"published_seeds": 0, "entities": 0, "scripts": 0,
                               "held_out": 0, "held_out_found": 0, "held_out_elsewhere": 0}
    for owner in seeds["seed"].values():
        per_owner[owners[owner]]["published_seeds"] += 1
    for root, size in zip(owned.tolist(), uf.size[owned].tolist(), strict=True):
        o = per_owner[owners[int(uf.label[root])]]
        o["entities"] += 1
        o["scripts"] += int(size)
    for sid, owner in seeds["held_out"].items():
        o = per_owner[owners[owner]]
        got = int(uf.label[roots[sid]])
        o["held_out"] += 1
        o["held_out_found"] += got == owner
        o["held_out_elsewhere"] += got not in (0, owner)
    edges = [2, 3, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000]
    hist = {"1": n_entities - len(big)}
    for lo_, hi_ in zip(edges, [*edges[1:], None], strict=True):
        m = sizes >= lo_ if hi_ is None else (sizes >= lo_) & (sizes < hi_)
        hist[f"{lo_}+" if hi_ is None else f"{lo_}-{hi_ - 1}"] = int(m.sum())
    elsewhere = sum(o["held_out_elsewhere"] for o in per_owner.values())
    checks = {"merges = scripts - entities": totals["merges"] == n - n_entities,
              "entity sizes sum to the scripts": int(sizes.sum(dtype=np.int64))
              + n_entities - len(big) == n,
              "no held-out script landed in another owner's entity": elsewhere == 0}
    done = {"schema_version": SCHEMA_VERSION,
            "guard_types": seeds.get("seed_types", list(SEED_TYPES)),
            "scripts": n, "entities": n_entities,
            **totals, "refused_merges": n_refused, "bridges": len(br),
            "bridge_min_scripts": BRIDGE_MIN,
            "largest_entities": [{"entity_id": int(e), "scripts": int(c), "owner": owners[int(lb)]}
                                 for e, c, lb in zip(big[order][:20], sizes[order][:20],
                                                     labels[order][:20], strict=True)],
            "size_histogram": hist, "owners": per_owner, "checks": checks,
            "cluster_seconds": round(t1 - t0, 1),
            "finish_seconds": round(time.monotonic() - t1, 1),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    failed = [c for c, ok in checks.items() if not ok]
    if failed:
        raise ClusterError(f"checks failed: {failed}; numbers: {json.dumps(done)[:2000]}")
    (out / "_cluster_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    return done


def replay(ent: Path, n: int, height: int) -> np.ndarray:
    """Entity of every script as it was after block `height`, from the merge log alone."""
    import pyarrow.parquet as pq

    parent = np.arange(n, dtype=np.uint32)
    for path in sorted((ent / "entity_merges").glob("*.parquet")):
        t = pq.read_table(path)
        keep = t.column("height").to_numpy() <= height
        parent[t.column("old_root").to_numpy()[keep]] = t.column("new_root").to_numpy()[keep]
    while True:
        up = parent[parent]
        if np.array_equal(up, parent):
            return parent
        parent = up
