"""PHASE 5.0: a dense integer id for every distinct script, and the id of every exported output.

Inputs: the verified export (`parquet_export`, ranges with a manifest) and the PHASE 1e scripts
dataset built from the same export (`<scripts>/scripts/part-XX.parquet`, `_done.json`).
Output under `<out>/` (docs/blockchain/PHASE5_PLAN.md §3):
  script_index/parts.json        part file -> first id, rows (ids are dense, from 0)
  script_index/prefix.npy        uint64, the first 8 bytes of every script sha256 (big endian),
                                 sorted ascending
  script_index/ids.npy           uint32, the script id at the same position
  script_index/collisions.json   prefixes shared by more than one script -> [sha256 hex, id]
  output_scripts/<range>.parquet one row per exported output: created_height, tx_index, vout,
                                 script_id (same rows and order as the export's outputs file)
  _done.json                     totals, check results, timings

script_id = first id of the script's part (parts in hex order) + the row's position inside the
part file (rows there are ordered by first_seen_height, script_sha256), so ids are deterministic
for a given scripts dataset. 1 588 358 655 scripts (20261106) fit uint32.
Lookup: sha256(script) -> 8-byte prefix -> binary search in the sorted prefix array; the rare
prefixes shared by two scripts are resolved with the full hash. Memory: prefix + ids ~12 bytes
per script (~19 GB), memory-mapped and shared by the worker processes.
Checks: every output finds its script; per script, the number of outputs that got its id equals
the script's n_outputs in the scripts dataset; total = exported outputs.
Resumable: index files and range files are written as `.tmp` and renamed; finished ones are kept.
"""
from __future__ import annotations

import json
import multiprocessing
import os
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

SCHEMA_VERSION = "bitcoin-script-ids/1"
UINT32_MAX = 2**32 - 1


class ScriptIdError(RuntimeError):
    """A check failed; the run stops and nothing half-written is kept."""


def _np():
    import numpy as np

    return np


def sha_matrix(arr):
    """A pyarrow binary array of 32-byte values -> numpy (n, 32) uint8 without a Python loop."""
    import pyarrow as pa

    np = _np()
    if isinstance(arr, pa.ChunkedArray):
        arr = arr.combine_chunks()
    n = len(arr)
    if arr.null_count:
        raise ScriptIdError("NULL script hash")
    if pa.types.is_fixed_size_binary(arr.type):
        if arr.type.byte_width != 32:
            raise ScriptIdError(f"hash width {arr.type.byte_width} != 32")
        buf = np.frombuffer(arr.buffers()[1], dtype=np.uint8)
        return buf[arr.offset * 32:(arr.offset + n) * 32].reshape(n, 32)
    if not (pa.types.is_binary(arr.type) or pa.types.is_large_binary(arr.type)):
        raise ScriptIdError(f"unexpected hash type {arr.type}")
    off_type = np.int64 if pa.types.is_large_binary(arr.type) else np.int32
    offsets = np.frombuffer(arr.buffers()[1], dtype=off_type)[arr.offset:arr.offset + n + 1]
    if n and not (np.all(np.diff(offsets) == 32)):
        raise ScriptIdError("a script hash is not 32 bytes long")
    if n == 0:
        return np.zeros((0, 32), dtype=np.uint8)
    buf = np.frombuffer(arr.buffers()[2], dtype=np.uint8)
    return buf[offsets[0]:offsets[0] + 32 * n].reshape(n, 32)


def prefixes(m):
    """(n, 32) uint8 -> uint64 of the first 8 bytes read big endian (sorts like the bytes)."""
    np = _np()
    return np.ascontiguousarray(m[:, :8]).view(">u8").ravel().astype(np.uint64)


def _parts(scripts: Path) -> list[Path]:
    parts = sorted((scripts / "scripts").glob("part-*.parquet"))
    if not parts:
        raise ScriptIdError(f"no scripts dataset under {scripts}")
    return parts


def build_index(scripts: Path, out: Path, log=print) -> dict:
    """script_index/: sorted 8-byte prefixes with their ids, collisions, part offsets."""
    import pyarrow.parquet as pq

    np = _np()
    idx = out / "script_index"
    done_marker = idx / "parts.json"
    if done_marker.exists():
        return json.loads(done_marker.read_text(encoding="utf-8"))
    idx.mkdir(parents=True, exist_ok=True)
    parts = _parts(scripts)
    sizes = [pq.ParquetFile(p).metadata.num_rows for p in parts]
    total = sum(sizes)
    if total - 1 > UINT32_MAX:
        raise ScriptIdError(f"{total} scripts do not fit uint32 ids")
    ptmp, itmp = idx / "prefix.npy.tmp", idx / "ids.npy.tmp"
    pre = np.lib.format.open_memmap(ptmp, mode="w+", dtype=np.uint64, shape=(total,))
    ids = np.lib.format.open_memmap(itmp, mode="w+", dtype=np.uint32, shape=(total,))
    collisions: dict[str, list[list]] = {}
    table = []
    first = 0
    for n, (p, size) in enumerate(zip(parts, sizes, strict=True)):
        col = pq.read_table(p, columns=["script_sha256"]).column("script_sha256")
        m = sha_matrix(col)
        if len(m) != size:
            raise ScriptIdError(f"{p.name}: row count changed while reading")
        q = prefixes(m)
        order = np.argsort(q, kind="stable")
        qs = q[order]
        if first and size and qs[0] < pre[first - 1]:
            raise ScriptIdError(f"{p.name}: parts are not in hash order")
        pre[first:first + size] = qs
        ids[first:first + size] = (order + first).astype(np.uint32)
        for i in np.nonzero(qs[1:] == qs[:-1])[0]:
            for j in (i, i + 1):
                key = str(int(qs[j]))
                entry = [bytes(m[order[j]]).hex(), int(order[j] + first)]
                if entry not in collisions.setdefault(key, []):
                    collisions[key].append(entry)
        table.append({"part": p.name, "first_id": first, "rows": size})
        first += size
        if (n + 1) % 16 == 0 or n + 1 == len(parts):
            log(f"index: part {n + 1}/{len(parts)}")
    pre.flush()
    ids.flush()
    del pre, ids
    os.replace(ptmp, idx / "prefix.npy")
    os.replace(itmp, idx / "ids.npy")
    (idx / "collisions.json").write_text(json.dumps(collisions, indent=1), encoding="utf-8")
    info = {"scripts": total, "parts": table, "prefix_collisions": len(collisions)}
    tmp = done_marker.with_name(done_marker.name + ".tmp")
    tmp.write_text(json.dumps(info, indent=1), encoding="utf-8")
    os.replace(tmp, done_marker)
    return info


class Index:
    """The memory-mapped lookup structure (read only; shared between processes by the OS)."""

    def __init__(self, out: Path):
        np = _np()
        idx = out / "script_index"
        self.prefix = np.load(idx / "prefix.npy", mmap_mode="r")
        self.ids = np.load(idx / "ids.npy", mmap_mode="r")
        raw = json.loads((idx / "collisions.json").read_text(encoding="utf-8"))
        self.collisions = {int(k): {bytes.fromhex(h): i for h, i in v} for k, v in raw.items()}
        self.coll_keys = np.array(sorted(self.collisions), dtype=np.uint64)

    def lookup(self, m):
        """(n, 32) script hashes -> int64 script ids; ScriptIdError if one is unknown."""
        np = _np()
        q = prefixes(m)
        pos = np.searchsorted(self.prefix, q)
        pos_c = np.minimum(pos, len(self.prefix) - 1)
        found = (pos < len(self.prefix)) & (self.prefix[pos_c] == q)
        if not found.all():
            bad = int(np.nonzero(~found)[0][0])
            raise ScriptIdError(f"script {bytes(m[bad]).hex()} is not in the scripts dataset")
        out = self.ids[pos_c].astype(np.int64)
        if len(self.coll_keys):
            for i in np.nonzero(np.isin(q, self.coll_keys))[0]:
                full = bytes(m[i])
                sid = self.collisions[int(q[i])].get(full)
                if sid is None:
                    raise ScriptIdError(f"script {full.hex()} is not in the scripts dataset")
                out[i] = sid
        return out


_INDEX: dict[str, Index] = {}


def map_range(src: str, dst: str, out: str) -> int:
    """One exported outputs file -> output_scripts/<range>.parquet (same rows, same order)."""
    import duckdb
    import pyarrow as pa
    import pyarrow.parquet as pq

    index = _INDEX.get(out)
    if index is None:
        index = _INDEX[out] = Index(Path(out))
    con = duckdb.connect()
    con.execute("SET threads = 1")
    t = con.execute(
        "SELECT height, tx_index, vout, unhex(sha256(script_pubkey)) AS h "
        f"FROM read_parquet('{src}') ORDER BY height, tx_index, vout").fetch_arrow_table()
    con.close()
    sid = index.lookup(sha_matrix(t.column("h")))
    table = pa.table({"created_height": t.column("height"), "tx_index": t.column("tx_index"),
                      "vout": t.column("vout"), "script_id": pa.array(sid, pa.int64())})
    tmp = dst + ".tmp"
    pq.write_table(table, tmp, compression="zstd", row_group_size=1 << 20)
    os.replace(tmp, dst)
    return table.num_rows


def verify_counts(out: Path, scripts: Path, info: dict, log=print) -> dict:
    """Per script: outputs that got its id = n_outputs of the scripts dataset."""
    import pyarrow.parquet as pq

    np = _np()
    counts = np.zeros(info["scripts"], dtype=np.uint32)
    files = sorted((out / "output_scripts").glob("*.parquet"))
    total = 0
    for f in files:
        ids = pq.read_table(f, columns=["script_id"]).column("script_id").to_numpy()
        np.add.at(counts, ids, 1)
        total += len(ids)
    mismatched = 0
    for part in info["parts"]:
        n_out = pq.read_table(scripts / "scripts" / part["part"],
                              columns=["n_outputs"]).column("n_outputs").to_numpy()
        got = counts[part["first_id"]:part["first_id"] + part["rows"]]
        mismatched += int(np.count_nonzero(got.astype(np.int64) != n_out))
    log(f"verify: {total} outputs, {mismatched} script(s) with a different output count")
    return {"outputs": total, "scripts_with_wrong_count": mismatched}


def build(root: Path, scripts: Path, out: Path, *, workers: int = 8, log=print) -> dict:
    from blockchain.bitcoin.utxo import load_manifests

    t0 = time.monotonic()
    manifests = load_manifests(root)
    expected = sum(m["files"]["outputs"]["rows"] for m in manifests)
    sdone = json.loads((scripts / "_done.json").read_text(encoding="utf-8"))
    if sdone["outputs"] != expected:
        raise ScriptIdError(f"scripts dataset covers {sdone['outputs']} outputs, the export "
                            f"{expected} – they were not built from the same export")
    for p in out.rglob("*.tmp"):
        p.unlink()
    info = build_index(scripts, out, log)
    if info["scripts"] != sdone["distinct_scripts"]:
        raise ScriptIdError("scripts dataset row count differs from its _done.json")
    t1 = time.monotonic()
    target = out / "output_scripts"
    target.mkdir(parents=True, exist_ok=True)
    jobs = [(str(root / m["files"]["outputs"]["file"]),
             str(target / Path(m["files"]["outputs"]["file"]).name), str(out))
            for m in manifests]
    todo = [j for j in jobs if not Path(j[1]).exists()]
    if todo:
        ctx = multiprocessing.get_context("spawn")
        with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
            for n, _ in enumerate(pool.map(map_range, *zip(*todo, strict=True)), 1):
                if n % 50 == 0 or n == len(todo):
                    log(f"outputs: range {n}/{len(todo)}")
    t2 = time.monotonic()
    v = verify_counts(out, scripts, info, log)
    checks = {"outputs mapped = exported outputs": v["outputs"] == expected,
              "every script has its n_outputs": v["scripts_with_wrong_count"] == 0}
    done = {"schema_version": SCHEMA_VERSION, "tip_height": manifests[-1]["end"] - 1,
            "scripts": info["scripts"], "outputs": v["outputs"],
            "prefix_collisions": info["prefix_collisions"], "ranges": len(manifests),
            "scripts_dataset": str(scripts), "checks": checks,
            "index_seconds": round(t1 - t0, 1), "map_seconds": round(t2 - t1, 1),
            "verify_seconds": round(time.monotonic() - t2, 1),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    failed = [k for k, ok in checks.items() if not ok]
    if failed:
        raise ScriptIdError(f"checks failed: {failed}; numbers: {json.dumps(done)}")
    (out / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    return done
