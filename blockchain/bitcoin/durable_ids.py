"""Redesign step R2: durable script ids and the one dataset every later step replays.

`script_id` = rank of the script's FIRST OUTPUT in chain order (height, tx_index, vout). A script
that appears later always gets a higher id, so the id space only grows and an id never changes
(docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.1). Files only; no Bitcoin Core, no database.

Files under `<durable>/` (one root, not under a run stamp):
  new_of_old.npy         uint32: the new id of every id of the run it was built from
  script_sha.bin         the full 32-byte sha256 of the script at byte offset 32 * id
  height_first_id.u32    little-endian uint32 per height: scripts that existed BEFORE the block;
                         one more entry at the end = all scripts (so an id tells its block)
  script_index/index.json -> base-<n>/prefix.npy, ids.npy
                         first 8 bytes of the sha256 (sorted) -> id, for the first <n> scripts.
                         Scripts above <n> are read from script_sha.bin when the index is opened,
                         so nothing else has to be kept in step; `fold` writes a new base.
  tx_io/<range>.parquet  finished height ranges: one row per input spent and output created –
                         height, tx_index, side (0 = input, 1 = output), n (input index / vout),
                         script_id, sats, prev_height (inputs: the block of the spent output)
                         – sorted by (height, tx_index, side, n)
  tx_io_tip/<height>.parquet  the blocks of the unfinished range, folded into tx_io/ at its end
  _checkpoint.json       last block (height, hash) and number of scripts; written LAST

Every lookup is confirmed against the whole hash: two scripts that share an 8-byte prefix are
told apart, and a script that is not known is reported as unknown (it never gets the id of
its prefix neighbour).

Two ways to the same files:
  build()            the whole history from an existing id run (`script_ids`, its
                     `output_scripts/`), the scripts dataset and the UTXO run. No block is read.
  Durable.append()   one block at the tip, from the script hashes of its inputs and outputs.
A restart opens the checkpoint and drops whatever was written after it; the checkpoint only
moves forward.
"""
from __future__ import annotations

import json
import multiprocessing
import os
import shutil
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from blockchain.bitcoin.script_ids import prefixes, sha_matrix

SCHEMA_VERSION = "durable-script-ids/1"
MAX_SCRIPTS = 4_000_000_000     # uint32 holds 4.29 billion; stop well before
UNSET = 2**32 - 1
CHUNK = 10                      # created ranges shuffled together
KEYS = ("created_height", "tx_index", "vout")
COLUMNS = ("height", "tx_index", "side", "n", "script_id", "sats", "prev_height")
STEP = 1 << 24


class DurableError(RuntimeError):
    """A check failed; the run stops. The checkpoint is not moved."""


def _np():
    import numpy as np

    return np


def _schema():
    import pyarrow as pa

    return pa.schema([("height", pa.int32()), ("tx_index", pa.int32()), ("side", pa.int8()),
                      ("n", pa.int32()), ("script_id", pa.uint32()), ("sats", pa.int64()),
                      ("prev_height", pa.int32())])


def _write_json(path: Path, data: dict) -> None:
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(data, indent=1), encoding="utf-8")
    os.replace(tmp, path)


def _write_table(table, path: Path) -> None:
    """The one way a tx_io file is written (build and append must give the same bytes)."""
    import pyarrow.parquet as pq

    table = table.cast(_schema()).sort_by([(c, "ascending") for c in COLUMNS[:4]])
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table.combine_chunks(), tmp, compression="zstd", row_group_size=1 << 20)
    os.replace(tmp, path)


def range_name(start: int, end: int) -> str:
    return f"{start:07d}_{end:07d}"


# ---------------------------------------------------------------- the index

class Index:
    """sha256 -> id: sorted 8-byte prefixes of the base, the newer scripts from script_sha.bin."""

    def __init__(self, durable: Path, scripts: int):
        np = _np()
        info = json.loads((durable / "script_index" / "index.json").read_text(encoding="utf-8"))
        base = durable / "script_index" / info["base"]
        self.base_scripts = int(info["scripts"])
        if self.base_scripts > scripts:
            raise DurableError(f"the index holds {self.base_scripts} scripts, the checkpoint "
                               f"{scripts}")
        self.prefix = np.load(base / "prefix.npy", mmap_mode="r")
        self.ids = np.load(base / "ids.npy", mmap_mode="r")
        self.sha_path = durable / "script_sha.bin"
        self.scripts = scripts
        self._map()
        new = np.asarray(self.sha[self.base_scripts:scripts])
        q = prefixes(new)
        order = np.argsort(q, kind="stable")
        self.new_prefix = q[order]
        self.new_ids = (order + self.base_scripts).astype(np.uint32)

    def _map(self) -> None:
        np = _np()
        self.sha = (np.memmap(self.sha_path, dtype=np.uint8, mode="r",
                              shape=(self.scripts, 32))
                    if self.scripts else np.zeros((0, 32), dtype=np.uint8))

    def _find(self, prefix, ids, m, q, out) -> None:
        np = _np()
        todo = np.nonzero(out < 0)[0]
        if not len(todo) or not len(prefix):
            return
        pos = np.searchsorted(prefix, q[todo])
        while len(todo):
            ok = pos < len(prefix)
            ok[ok] = prefix[pos[ok]] == q[todo[ok]]
            todo, pos = todo[ok], pos[ok]
            if not len(todo):
                return
            cand = np.asarray(ids[pos]).astype(np.int64)
            same = (np.asarray(self.sha[cand]) == m[todo]).all(axis=1)
            out[todo[same]] = cand[same]
            todo, pos = todo[~same], pos[~same] + 1     # the next script of the same prefix

    def lookup(self, m):
        """(n, 32) script hashes -> int64 ids, -1 where the script is not known."""
        np = _np()
        out = np.full(len(m), -1, dtype=np.int64)
        if len(m):
            q = prefixes(m)
            self._find(self.prefix, self.ids, m, q, out)
            self._find(self.new_prefix, self.new_ids, m, q, out)
        return out

    def add(self, m, first_id: int) -> None:
        """New scripts (already appended to script_sha.bin) with the ids first_id, first_id+1, …"""
        np = _np()
        self.scripts = first_id + len(m)
        self._map()
        q = prefixes(m)
        order = np.argsort(q, kind="stable")
        at = np.searchsorted(self.new_prefix, q[order])
        self.new_prefix = np.insert(self.new_prefix, at, q[order])
        self.new_ids = np.insert(self.new_ids, at, (order + first_id).astype(np.uint32))


def _write_base(durable: Path, scripts: int, fill) -> None:
    """script_index/base-<scripts>/ written by `fill(prefix, ids)`, then index.json points at it."""
    np = _np()
    idx = durable / "script_index"
    name = f"base-{scripts}"
    tmp = idx / (name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    pre = np.lib.format.open_memmap(tmp / "prefix.npy", mode="w+", dtype=np.uint64,
                                    shape=(scripts,))
    ids = np.lib.format.open_memmap(tmp / "ids.npy", mode="w+", dtype=np.uint32, shape=(scripts,))
    fill(pre, ids)
    pre.flush()
    ids.flush()
    del pre, ids
    shutil.rmtree(idx / name, ignore_errors=True)
    os.replace(tmp, idx / name)
    _write_json(idx / "index.json", {"base": name, "scripts": scripts})
    for old in idx.glob("base-*"):
        if old.name != name:
            shutil.rmtree(old, ignore_errors=True)


def fold(durable: Path) -> int:
    """Rewrite the index base so that it holds every script of the checkpoint."""
    np = _np()
    cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
    index = Index(durable, cp["scripts"])
    if index.base_scripts == cp["scripts"]:
        return cp["scripts"]

    def fill(pre, ids):
        n_old, n_new = len(index.prefix), len(index.new_prefix)
        at = np.searchsorted(index.prefix, index.new_prefix, side="right") + np.arange(n_new)
        keep = np.ones(n_old + n_new, dtype=bool)
        keep[at] = False
        pre[at], ids[at] = index.new_prefix, index.new_ids
        dst = np.nonzero(keep)[0]
        for a in range(0, n_old, STEP):
            pre[dst[a:a + STEP]] = index.prefix[a:a + STEP]
            ids[dst[a:a + STEP]] = index.ids[a:a + STEP]

    _write_base(durable, cp["scripts"], fill)
    return cp["scripts"]


# ---------------------------------------------------------------- the tip

class Durable:
    """The durable files at their checkpoint; `append` adds the next block."""

    def __init__(self, durable: Path, range_size: int | None = None):
        np = _np()
        self.dir = durable
        cp_file = durable / "_checkpoint.json"
        if not cp_file.exists():
            raise DurableError(f"no checkpoint under {durable} – build the history first")
        self.cp = json.loads(cp_file.read_text(encoding="utf-8"))
        if self.cp["schema_version"] != SCHEMA_VERSION:
            raise DurableError(f"schema {self.cp['schema_version']} != {SCHEMA_VERSION}")
        self.range_size = int(self.cp["range_size"])
        if range_size not in (None, self.range_size):
            raise DurableError(f"range size {range_size} != {self.range_size} of the files")
        self.height, self.scripts = int(self.cp["height"]), int(self.cp["scripts"])
        self._recover()
        self.index = Index(durable, self.scripts)
        self.first_id = np.fromfile(durable / "height_first_id.u32", dtype="<u4")

    def _recover(self) -> None:
        """Drop everything written after the checkpoint (an interrupted append)."""
        for p in self.dir.rglob("*.tmp"):
            shutil.rmtree(p) if p.is_dir() else p.unlink()
        for name, size in (("script_sha.bin", 32 * self.scripts),
                           ("height_first_id.u32", 4 * (self.height + 2))):
            path = self.dir / name
            have = path.stat().st_size
            if have < size:
                raise DurableError(f"{name} is shorter than the checkpoint says")
            if have > size:
                os.truncate(path, size)
        for p in (self.dir / "tx_io").glob("*.parquet"):
            if int(p.stem.split("_")[1]) - 1 > self.height:
                p.unlink()
        tip = self.dir / "tx_io_tip"
        tip.mkdir(exist_ok=True)
        open_range = (self.height + 1) // self.range_size * self.range_size
        for p in tip.glob("*.parquet"):
            if not open_range <= int(p.stem) <= self.height:
                p.unlink()

    def append(self, height: int, block_hash: str, prev_hash: str | None,
               inputs: list[tuple], outputs: list[tuple]) -> dict:
        """One block. inputs: (tx_index, input_index, script sha256, sats, prev_height);
        outputs: (tx_index, vout, script sha256, sats). Returns the counts of the block."""
        import pyarrow as pa

        np = _np()
        if height != self.height + 1:
            raise DurableError(f"block {height} does not follow the checkpoint {self.height}")
        if prev_hash is not None and self.cp.get("block_hash") not in (None, prev_hash):
            raise DurableError(f"block {height} does not build on {self.cp['block_hash']} "
                               "(reorganisation below the checkpoint)")
        outputs = sorted(outputs, key=lambda r: (r[0], r[1]))
        inputs = sorted(inputs, key=lambda r: (r[0], r[1]))
        out_m = np.frombuffer(b"".join(r[2] for r in outputs), dtype=np.uint8).reshape(-1, 32)
        out_ids = self.index.lookup(out_m)
        fresh: dict[bytes, int] = {}
        for i in np.nonzero(out_ids < 0)[0]:
            out_ids[i] = fresh.setdefault(outputs[i][2], self.scripts + len(fresh))
        if self.scripts + len(fresh) > MAX_SCRIPTS:
            raise DurableError(f"more than {MAX_SCRIPTS} scripts: the id space needs a decision")
        in_m = np.frombuffer(b"".join(r[2] for r in inputs), dtype=np.uint8).reshape(-1, 32)
        in_ids = self.index.lookup(in_m)
        for i in np.nonzero(in_ids < 0)[0]:
            sid = fresh.get(inputs[i][2])
            if sid is None:
                raise DurableError(f"block {height}: an input spends the unknown script "
                                   f"{inputs[i][2].hex()}")
            in_ids[i] = sid
        table = pa.table({
            "height": pa.array([height] * (len(inputs) + len(outputs)), pa.int32()),
            "tx_index": [r[0] for r in inputs] + [r[0] for r in outputs],
            "side": [0] * len(inputs) + [1] * len(outputs),
            "n": [r[1] for r in inputs] + [r[1] for r in outputs],
            "script_id": np.concatenate([in_ids, out_ids]),
            "sats": [r[3] for r in inputs] + [r[3] for r in outputs],
            "prev_height": [r[4] for r in inputs] + [None] * len(outputs)})
        # data first, checkpoint last
        new_m = np.frombuffer(b"".join(fresh), dtype=np.uint8).reshape(-1, 32)
        with open(self.dir / "script_sha.bin", "ab") as f:
            f.write(new_m.tobytes())
            f.flush()
            os.fsync(f.fileno())
        scripts = self.scripts + len(fresh)
        with open(self.dir / "height_first_id.u32", "ab") as f:
            f.write(np.array([scripts], dtype="<u4").tobytes())
            f.flush()
            os.fsync(f.fileno())
        tip = self.dir / "tx_io_tip"
        _write_table(table, tip / f"{height:07d}.parquet")
        start = height // self.range_size * self.range_size
        closed = height + 1 == start + self.range_size
        if closed:
            self._close_range(start)
        self.cp = {**self.cp, "height": height, "block_hash": block_hash, "scripts": scripts,
                   "updated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
        _write_json(self.dir / "_checkpoint.json", self.cp)
        if closed:
            for p in tip.glob("*.parquet"):
                p.unlink()
        self.index.add(new_m, self.scripts)
        self.height, self.scripts = height, scripts
        self.first_id = np.append(self.first_id, np.uint32(scripts)).astype("<u4")
        return {"height": height, "inputs": len(inputs), "outputs": len(outputs),
                "new_scripts": len(fresh), "scripts": scripts}

    def _close_range(self, start: int) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        tip = self.dir / "tx_io_tip"
        files = [tip / f"{h:07d}.parquet" for h in range(start, start + self.range_size)]
        missing = [f.name for f in files if not f.exists()]
        if missing:
            raise DurableError(f"range {start}: blocks missing at the tip: {missing[:3]}")
        (self.dir / "tx_io").mkdir(exist_ok=True)
        _write_table(pa.concat_tables([pq.read_table(f) for f in files]),
                     self.dir / "tx_io" / f"{range_name(start, start + self.range_size)}.parquet")

    def first_height(self, script_ids):
        """The block in which each script first appeared."""
        np = _np()
        return np.searchsorted(self.first_id[1:], script_ids, side="right")


# ---------------------------------------------------------------- the history

def _permutation(ent: Path, names: list[str], scripts: int, durable: Path, size: int, log):
    """new_of_old.npy and height_first_id.u32 from one pass over output_scripts (chain order)."""
    import pyarrow.parquet as pq

    np = _np()
    target, heights = durable / "new_of_old.npy", durable / "height_first_id.u32"
    if target.exists() and heights.exists():
        return np.load(target, mmap_mode="r")
    tmp = durable / "new_of_old.npy.tmp"
    perm = np.lib.format.open_memmap(tmp, mode="w+", dtype=np.uint32, shape=(scripts,))
    for a in range(0, scripts, STEP):
        perm[a:a + STEP] = UNSET
    first_id = np.zeros(len(names) * size + 1, dtype="<u4")
    assigned = 0
    for k, name in enumerate(names):
        t = pq.read_table(ent / "output_scripts" / name, columns=["created_height", "script_id"])
        old = t.column("script_id").to_numpy()
        height = t.column("created_height").to_numpy()
        if len(old) and (np.any(np.diff(height) < 0) or height[0] < k * size
                         or height[-1] >= (k + 1) * size):
            raise DurableError(f"{name}: output_scripts is not in chain order")
        uniq, at = np.unique(old, return_index=True)
        new = perm[uniq] == UNSET
        at = np.sort(at[new])                      # first outputs of unseen scripts, in order
        perm[old[at]] = np.arange(assigned, assigned + len(at), dtype=np.uint32)
        per_block = np.bincount(height[at] - k * size, minlength=size)
        first_id[k * size + 1:(k + 1) * size + 1] = assigned + np.cumsum(per_block)
        assigned += len(at)
        if (k + 1) % 50 == 0 or k + 1 == len(names):
            log(f"ids: range {k + 1}/{len(names)}, {assigned} scripts")
    if assigned != scripts:
        raise DurableError(f"{assigned} scripts appear as an output, the id run has {scripts}")
    seen = np.zeros(scripts, dtype=bool)
    for a in range(0, scripts, STEP):
        seen[perm[a:a + STEP]] = True
    if not seen.all():
        raise DurableError("the new ids are not a permutation of the old ones")
    perm.flush()
    del perm
    first_id.tofile(str(heights) + ".tmp")
    os.replace(str(heights) + ".tmp", heights)
    os.replace(tmp, target)
    return np.load(target, mmap_mode="r")


def _hashes(scripts_ds: Path, parts: list[dict], perm, durable: Path, log) -> None:
    """script_sha.bin: the hash of every script at its new id."""
    import pyarrow.parquet as pq

    np = _np()
    target = durable / "script_sha.bin"
    if target.exists():
        return
    tmp = durable / "script_sha.bin.tmp"
    sha = np.memmap(tmp, dtype=np.uint8, mode="w+", shape=(len(perm), 32))
    for k, part in enumerate(parts):
        m = sha_matrix(pq.read_table(scripts_ds / "scripts" / part["part"],
                                     columns=["script_sha256"]).column("script_sha256"))
        if len(m) != part["rows"]:
            raise DurableError(f"{part['part']}: rows differ from the id run's index")
        sha[np.asarray(perm[part["first_id"]:part["first_id"] + part["rows"]])] = m
        if (k + 1) % 16 == 0 or k + 1 == len(parts):
            log(f"hashes: part {k + 1}/{len(parts)}")
    sha.flush()
    del sha
    os.replace(tmp, target)


def _verify_lookup(scripts_ds: Path, parts: list[dict], perm, durable: Path, log) -> int:
    """Every script of the scripts dataset is found by its whole hash under its new id."""
    import pyarrow.parquet as pq

    np = _np()
    index = Index(durable, len(perm))
    wrong = 0
    for part in parts:
        m = sha_matrix(pq.read_table(scripts_ds / "scripts" / part["part"],
                                     columns=["script_sha256"]).column("script_sha256"))
        want = np.asarray(perm[part["first_id"]:part["first_id"] + part["rows"]])
        wrong += int(np.count_nonzero(index.lookup(m) != want))
    log(f"verify: {len(perm)} scripts looked up, {wrong} wrong")
    return wrong


def _shuffle_chunk(utxo: str, ent: str, durable: str, names: list[str], size: int,
                   target: str) -> int:
    """Spent outputs of some created ranges -> <target>/sr=<spending range>/*.parquet."""
    import duckdb
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    np = _np()
    perm = np.load(Path(durable) / "new_of_old.npy", mmap_mode="r")
    parts = []
    for name in names:
        life = pq.read_table(Path(utxo) / "utxo_lifecycle" / name, columns=[
            *KEYS, "value_sats", "spent_height", "spent_tx_index", "spent_input_index"])
        ids = pq.read_table(Path(ent) / "output_scripts" / name)
        if life.num_rows != ids.num_rows or not all(
                pc.all(pc.equal(life.column(k), ids.column(k))).as_py() is not False
                for k in KEYS):
            raise DurableError(f"{name}: utxo_lifecycle and output_scripts rows do not pair up")
        new = np.asarray(perm[ids.column("script_id").to_numpy()])
        t = life.append_column("script_id", pa.array(new, pa.uint32()))
        parts.append(t.filter(pc.is_valid(t.column("spent_height"))))
    spent = pa.concat_tables(parts)  # noqa: F841  (read by DuckDB below)
    tmp = Path(target + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    con = duckdb.connect()
    con.execute("SET threads = 2")
    con.execute(f"""
        COPY (SELECT spent_height AS height, spent_tx_index AS tx_index,
                     spent_input_index AS n, script_id, value_sats AS sats,
                     created_height AS prev_height, spent_height // {size} AS sr FROM spent)
        TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (sr))""")
    con.close()
    tmp.mkdir(parents=True, exist_ok=True)       # a chunk without any spent output
    os.replace(tmp, target)
    return spent.num_rows


def _finish_range(args: tuple) -> dict:
    """One height range: its outputs and the inputs spent in it -> tx_io/<range>.parquet."""
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    np = _np()
    utxo, ent, durable, work, name, sr = args
    target = Path(durable) / "tx_io" / name
    if not target.exists():
        perm = np.load(Path(durable) / "new_of_old.npy", mmap_mode="r")
        life = pq.read_table(Path(utxo) / "utxo_lifecycle" / name, columns=[*KEYS, "value_sats"])
        ids = pq.read_table(Path(ent) / "output_scripts" / name)
        if life.num_rows != ids.num_rows or not all(
                pc.all(pc.equal(life.column(k), ids.column(k))).as_py() is not False
                for k in KEYS):
            raise DurableError(f"{name}: utxo_lifecycle and output_scripts rows do not pair up")
        n = life.num_rows
        outs = pa.table({
            "height": life.column("created_height"), "tx_index": life.column("tx_index"),
            "side": pa.array(np.ones(n, dtype=np.int8)), "n": life.column("vout"),
            "script_id": pa.array(np.asarray(perm[ids.column("script_id").to_numpy()]),
                                  pa.uint32()),
            "sats": life.column("value_sats"), "prev_height": pa.nulls(n, pa.int32())})
        tables = [outs.cast(_schema())]
        for f in sorted(Path(work).glob(f"chunk=*/sr={sr}/*.parquet")):
            t = pq.read_table(f, columns=["height", "tx_index", "n", "script_id", "sats",
                                          "prev_height"])
            t = t.append_column("side", pa.array(np.zeros(t.num_rows, dtype=np.int8)))
            tables.append(t.select(list(COLUMNS)).cast(_schema()))
        _write_table(pa.concat_tables(tables), target)
    t = pq.read_table(target, columns=["side", "sats"])
    side = t.column("side").to_numpy()
    sats = t.column("sats").to_numpy()
    return {"range": name, "outputs": int((side == 1).sum()), "inputs": int((side == 0).sum()),
            "output_sats": int(sats[side == 1].sum()), "input_sats": int(sats[side == 0].sum())}


def build(root: Path, scripts_ds: Path, utxo: Path, ent: Path, durable: Path, *,
          workers: int = 8, log=print) -> dict:
    """The whole history up to the export tip of the id run `ent`. Resumable; files only."""
    from blockchain.bitcoin.utxo import load_manifests

    np = _np()
    cp_file = durable / "_checkpoint.json"
    if cp_file.exists():
        raise DurableError(f"{durable} already has a checkpoint – the history is built once")
    t0 = time.monotonic()
    manifests = load_manifests(root)
    size = manifests[0]["end"] - manifests[0]["start"]
    names = [Path(m["files"]["outputs"]["file"]).name for m in manifests]
    ent_done = json.loads((ent / "_done.json").read_text(encoding="utf-8"))
    in_done = json.loads((ent / "tx_inputs" / "_done.json").read_text(encoding="utf-8"))
    utxo_done = json.loads((utxo / "_done.json").read_text(encoding="utf-8"))
    parts = json.loads((ent / "script_index" / "parts.json").read_text(encoding="utf-8"))
    tip = manifests[-1]["end"] - 1
    if ent_done["tip_height"] != tip or ent_done["ranges"] != len(manifests):
        raise DurableError(f"the id run ends at {ent_done['tip_height']}, the export at {tip}")
    scripts = int(parts["scripts"])
    if scripts > MAX_SCRIPTS:
        raise DurableError(f"more than {MAX_SCRIPTS} scripts: the id space needs a decision")
    durable.mkdir(parents=True, exist_ok=True)
    for p in durable.rglob("*.tmp"):
        if p.parent.name != "tx_io_work":
            shutil.rmtree(p) if p.is_dir() else p.unlink()
    perm = _permutation(ent, names, scripts, durable, size, log)
    t1 = time.monotonic()
    _hashes(scripts_ds, parts["parts"], perm, durable, log)
    if not (durable / "script_index" / "index.json").exists():
        old_prefix = np.load(ent / "script_index" / "prefix.npy", mmap_mode="r")
        old_ids = np.load(ent / "script_index" / "ids.npy", mmap_mode="r")

        def fill(pre, ids):                       # the prefix order does not depend on the ids
            for a in range(0, scripts, STEP):
                pre[a:a + STEP] = old_prefix[a:a + STEP]
                ids[a:a + STEP] = perm[np.asarray(old_ids[a:a + STEP])]

        _write_base(durable, scripts, fill)
    wrong = _verify_lookup(scripts_ds, parts["parts"], perm, durable, log)
    t2 = time.monotonic()
    (durable / "tx_io").mkdir(exist_ok=True)
    work = durable / "tx_io_work"
    work.mkdir(exist_ok=True)
    for p in work.glob("*.tmp"):
        shutil.rmtree(p, ignore_errors=True)
    chunks = [names[i:i + CHUNK] for i in range(0, len(names), CHUNK)]
    finished = all((durable / "tx_io" / n).exists() for n in names)
    todo = [] if finished else [(n, c) for n, c in enumerate(chunks)
                                if not (work / f"chunk={n:04d}").exists()]
    ctx = multiprocessing.get_context("spawn")    # DuckDB threads and fork do not mix
    with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
        futures = [pool.submit(_shuffle_chunk, str(utxo), str(ent), str(durable), c, size,
                               str(work / f"chunk={n:04d}")) for n, c in todo]
        for k, f in enumerate(futures, 1):
            f.result()
            if k % 10 == 0 or k == len(futures):
                log(f"tx_io: shuffled chunk {k}/{len(futures)}")
        jobs = [(str(utxo), str(ent), str(durable), str(work), name, m["start"] // size)
                for name, m in zip(names, manifests, strict=True)]
        stats = []
        for k, s in enumerate(pool.map(_finish_range, jobs, chunksize=4), 1):
            stats.append(s)
            if k % 50 == 0 or k == len(jobs):
                log(f"tx_io: range {k}/{len(jobs)}")
    total = {k: sum(s[k] for s in stats) for k in ("outputs", "inputs", "output_sats",
                                                   "input_sats")}
    first_id = np.fromfile(durable / "height_first_id.u32", dtype="<u4")
    unspent = sum(v["sats"] for v in utxo_done["unspent"].values())
    checks = {
        "every script is found by its whole hash under its new id": wrong == 0,
        "outputs = outputs of the id run": total["outputs"] == ent_done["outputs"],
        "inputs = inputs of the id run": total["inputs"] == in_done["inputs"],
        "input value = input value of the id run": total["input_sats"] == in_done["input_sats"],
        "outputs - inputs = unspent value of the UTXO run":
            total["output_sats"] - total["input_sats"] == unspent,
        "first ids per block end at the number of scripts":
            len(first_id) == tip + 2 and int(first_id[-1]) == scripts
            and bool(np.all(np.diff(first_id.astype(np.int64)) >= 0)),
    }
    done = {"schema_version": SCHEMA_VERSION, "tip_height": tip, "scripts": scripts,
            "ranges": len(names), "range_size": size, **total, "built_from": str(ent),
            "scripts_dataset": str(scripts_ds), "utxo": str(utxo), "checks": checks,
            "ids_seconds": round(t1 - t0, 1), "hash_index_seconds": round(t2 - t1, 1),
            "tx_io_seconds": round(time.monotonic() - t2, 1),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    failed = [k for k, ok in checks.items() if not ok]
    if failed:
        raise DurableError(f"checks failed: {failed}; numbers: {json.dumps(done)}")
    shutil.rmtree(work)
    (durable / "tx_io_tip").mkdir(exist_ok=True)
    _write_json(durable / "_build.json", done)
    _write_json(cp_file, {"schema_version": SCHEMA_VERSION, "height": tip,
                          "block_hash": manifests[-1]["block_hashes"][-1], "scripts": scripts,
                          "range_size": size, "updated_at": done["finished_at"]})
    return done
