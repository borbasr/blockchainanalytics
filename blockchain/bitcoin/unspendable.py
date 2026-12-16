"""Redesign step R6a: which outputs of `tx_io` can never be spent. FILES ONLY.

`tx_io` holds every output of the chain; supply and balances count only spendable ones (as
Bitcoin Core's UTXO set and the on-chain indicators do). This step reads the `unspendable`
column of the UTXO run the durable ids were built from and writes, next to the durable data,

  <durable>/unspendable/h<height>/op_return.bits   one bit per script id: the script starts
                                                   with OP_RETURN, so every output paying it
                                                   is unspendable
  <durable>/unspendable/h<height>/_done.json       the few other unspendable outputs one by one
                                                   (genesis coinbase, BIP30-overwritten
                                                   coinbases, oversized scripts) and the totals

For blocks followed after the history (`group_follow`), `extend` writes the file of the new
height from the previous one and the script log: a new script is unspendable when it starts
with OP_RETURN (script-wide bit) or is longer than 10 000 bytes (its outputs are listed).

`tx_io` itself is not changed. Checks while building: the outputs of a range pair up row by
row with `utxo_lifecycle`; an OP_RETURN script never has a spendable output; no unspendable
output is spent.
"""
from __future__ import annotations

import json
import shutil
import time
from pathlib import Path

import numpy as np

SCHEMA_VERSION = "unspendable/1"
KEYS = ("created_height", "tx_index", "vout")
SCRIPT_WIDE = ("op_return",)            # reasons that hold for the whole script
MAX_SCRIPT_SIZE = 10_000                # as utxo.py / Bitcoin Core
OP_RETURN = 0x6A


def dead_script(script: bytes) -> bool:
    """An output paying this script can never be spent (the rule of utxo.py for new blocks)."""
    return (len(script) > 0 and script[0] == OP_RETURN) or len(script) > MAX_SCRIPT_SIZE


class UnspendableError(RuntimeError):
    """A check failed; nothing is published."""


def _bit(bits: np.ndarray, ids: np.ndarray) -> np.ndarray:
    ids = ids.astype(np.int64)
    return ((bits[ids >> 3] >> (ids & 7).astype(np.uint8)) & 1).astype(bool)


class Mask:
    """The unspendable outputs at one height."""

    def __init__(self, bits: np.ndarray, outputs: list[dict], done: dict):
        self.bits, self.outputs, self.done = bits, outputs, done

    def rows(self, height: np.ndarray, tx_index: np.ndarray, side: np.ndarray, n: np.ndarray,
             script_id: np.ndarray) -> np.ndarray:
        """True for the `tx_io` rows that create an unspendable output."""
        out = side == 1
        hit = out & _bit(self.bits, script_id)
        for o in self.outputs:
            hit |= out & (height == o["height"]) & (tx_index == o["tx_index"]) & (n == o["n"])
        return hit


def directory(durable: Path, height: int) -> Path:
    return durable / "unspendable" / f"h{height}"


def load(durable: Path, height: int, scripts: int) -> Mask:
    path = directory(durable, height)
    if not (path / "_done.json").exists():
        raise UnspendableError(f"no unspendable-output file for height {height} ({path}) – "
                               "run scripts.bitcoin_entity_series unspendable first")
    done = json.loads((path / "_done.json").read_text(encoding="utf-8"))
    if done["height"] != height or done["scripts"] != scripts:
        raise UnspendableError(f"{path} was built for another checkpoint")
    bits = np.fromfile(path / "op_return.bits", dtype=np.uint8)
    if len(bits) != (scripts + 7) // 8:
        raise UnspendableError(f"{path}/op_return.bits has the wrong length")
    return Mask(bits, done["outputs"], done)


def build(durable: Path, utxo: Path, *, log=print) -> dict:
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    t0 = time.monotonic()
    cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
    height, scripts = int(cp["height"]), int(cp["scripts"])
    out = directory(durable, height)
    tmp = out.with_name(out.name + ".tmp")
    if out.exists():
        raise UnspendableError(f"{out} exists already – it is never overwritten")
    if any((durable / "tx_io_tip").glob("*.parquet")):
        raise UnspendableError("tx_io_tip holds blocks the UTXO run does not know")
    if tmp.exists():
        shutil.rmtree(tmp)
    bits = np.zeros((scripts + 7) // 8, dtype=np.uint8)
    outputs: list[dict] = []
    per_reason: dict[str, list[int]] = {}
    files = sorted((durable / "tx_io").glob("*.parquet"))
    for k, path in enumerate(files, 1):
        life = pq.read_table(utxo / "utxo_lifecycle" / path.name,
                             columns=[*KEYS, "value_sats", "spent_height", "unspendable"])
        t = pq.read_table(path, columns=["height", "tx_index", "side", "n", "script_id", "sats"])
        side = t.column("side").to_numpy()
        made = side == 1
        cols = {c: t.column(c).to_numpy() for c in ("height", "tx_index", "n", "script_id",
                                                    "sats")}
        if int(made.sum()) != life.num_rows or not all(
                np.array_equal(cols[a][made], life.column(b).to_numpy())
                for a, b in (("height", "created_height"), ("tx_index", "tx_index"),
                             ("n", "vout"), ("sats", "value_sats"))):
            raise UnspendableError(f"{path.name}: tx_io outputs and utxo_lifecycle do not "
                                   "pair up")
        reason = life.column("unspendable")
        flagged = pc.fill_null(pc.is_valid(reason), False).to_numpy(zero_copy_only=False)
        if pc.any(pc.and_(pc.is_valid(reason), pc.is_valid(life.column("spent_height")))).as_py():
            raise UnspendableError(f"{path.name}: an unspendable output is spent")
        sid, sats = cols["script_id"][made], cols["sats"][made].astype(np.int64)
        wide = np.zeros(len(sid), dtype=bool)
        for name in SCRIPT_WIDE:
            m = pc.fill_null(pc.equal(reason, name), False).to_numpy(zero_copy_only=False)
            wide |= m
            c = per_reason.setdefault(name, [0, 0])
            c[0] += int(m.sum())
            c[1] += int(sats[m].sum())
        ids = sid[wide].astype(np.int64)
        np.bitwise_or.at(bits, ids >> 3, (1 << (ids & 7)).astype(np.uint8))
        if not np.array_equal(_bit(bits, sid), wide):
            raise UnspendableError(f"{path.name}: an OP_RETURN script has a spendable output")
        if _bit(bits, cols["script_id"][~made]).any():
            raise UnspendableError(f"{path.name}: an OP_RETURN script is spent")
        single = np.flatnonzero(flagged & ~wide)
        if len(single) > 10_000:
            raise UnspendableError(f"{path.name}: {len(single)} single unspendable outputs")
        for i in single.tolist():
            name = reason[i].as_py()
            outputs.append({"reason": name, "height": int(cols["height"][made][i]),
                            "tx_index": int(cols["tx_index"][made][i]),
                            "n": int(cols["n"][made][i]), "script_id": int(sid[i]),
                            "sats": int(sats[i])})
            c = per_reason.setdefault(name, [0, 0])
            c[0] += 1
            c[1] += int(sats[i])
        if k % 100 == 0 or k == len(files):
            log(f"unspendable: {k}/{len(files)} ranges, {round(time.monotonic() - t0)} s")
    if len(outputs) > 10_000:
        raise UnspendableError(f"{len(outputs)} single unspendable outputs – too many to list")
    done = {"schema_version": SCHEMA_VERSION, "height": height, "scripts": scripts,
            "block_hash": cp.get("block_hash"), "utxo": str(utxo), "outputs": outputs,
            "per_reason": {k: {"outputs": v[0], "sats": v[1]}
                           for k, v in sorted(per_reason.items())},
            "total_outputs": sum(v[0] for v in per_reason.values()),
            "total_sats": sum(v[1] for v in per_reason.values()),
            "op_return_scripts": int(np.unpackbits(bits).sum()),
            "seconds": round(time.monotonic() - t0, 1),
            "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    tmp.mkdir(parents=True)
    bits.tofile(tmp / "op_return.bits")
    (tmp / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    tmp.rename(out)
    for name, v in done["per_reason"].items():
        log(f"  {name:<20}{v['outputs']:>12} output(s)  {v['sats']:>16} sat")
    log(f"unspendable DONE: {done['total_outputs']} output(s), {done['total_sats']} sat "
        f"= {done['total_sats'] / 1e8:.8f} BTC at height {height}; {out}")
    return done


def heights(durable: Path) -> list[int]:
    """The heights that have a finished unspendable-output file."""
    return sorted(int(p.name[1:]) for p in (durable / "unspendable").glob("h*")
                  if p.name[1:].isdigit() and (p / "_done.json").exists())


def _later_tables(durable: Path, after: int):
    """`tx_io` rows of the blocks above `after`, file by file."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    cols = ["height", "tx_index", "side", "n", "script_id", "sats"]
    for path in sorted((durable / "tx_io").glob("*.parquet")):
        if int(path.stem.split("_")[1]) - 1 > after:
            t = pq.read_table(path, columns=cols)
            yield t.filter(pc.greater(t.column("height"), after))
    for path in sorted((durable / "tx_io_tip").glob("*.parquet")):
        if int(path.stem) > after:
            yield pq.read_table(path, columns=cols)


def extend(durable: Path, *, log=print) -> dict:
    """The file of the checkpoint's height from the newest older one. Returns its summary."""
    from blockchain.bitcoin.group_follow import ScriptLog

    t0 = time.monotonic()
    cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
    height, scripts = int(cp["height"]), int(cp["scripts"])
    out = directory(durable, height)
    if (out / "_done.json").exists():
        return json.loads((out / "_done.json").read_text(encoding="utf-8"))
    older = [h for h in heights(durable) if h < height]
    if not older:
        raise UnspendableError(f"no unspendable-output file below height {height} – build "
                               "the history's file first")
    before = json.loads((directory(durable, older[-1]) / "_done.json").read_text(
        encoding="utf-8"))
    prev = load(durable, older[-1], int(before["scripts"]))
    slog = ScriptLog(durable, scripts, height)
    if slog.first > prev.done["scripts"]:
        raise UnspendableError(f"the script log starts at script {slog.first}, after the "
                               f"{prev.done['scripts']} scripts of height {older[-1]}")
    bits = np.zeros((scripts + 7) // 8, dtype=np.uint8)
    bits[:len(prev.bits)] = prev.bits
    a = prev.done["scripts"] - slog.first
    new_ids = np.arange(prev.done["scripts"], scripts, dtype=np.int64)
    ids = new_ids[slog.first_bytes()[a:] == OP_RETURN]
    np.bitwise_or.at(bits, ids >> 3, (1 << (ids & 7)).astype(np.uint8))
    big = np.union1d(new_ids[slog.lengths()[a:] > MAX_SCRIPT_SIZE],
                     np.array([o["script_id"] for o in prev.outputs
                               if o["reason"] == "oversized_script"], dtype=np.int64))
    outputs = list(prev.outputs)
    per_reason = {k: [v["outputs"], v["sats"]] for k, v in prev.done["per_reason"].items()}
    seen = 0
    for t in _later_tables(durable, older[-1]):
        col = {c: t.column(c).to_numpy() for c in t.column_names}
        seen += len(np.unique(col["height"]))
        made = col["side"] == 1
        if _bit(bits, col["script_id"][~made]).any() \
                or np.isin(col["script_id"][~made], big).any():
            raise UnspendableError(f"height > {older[-1]}: an unspendable script is spent")
        wide = made & _bit(bits, col["script_id"])
        c = per_reason.setdefault("op_return", [0, 0])
        c[0] += int(wide.sum())
        c[1] += int(col["sats"][wide].astype(np.int64).sum())
        for i in np.flatnonzero(made & ~wide & np.isin(col["script_id"], big)).tolist():
            outputs.append({"reason": "oversized_script", "height": int(col["height"][i]),
                            "tx_index": int(col["tx_index"][i]), "n": int(col["n"][i]),
                            "script_id": int(col["script_id"][i]), "sats": int(col["sats"][i])})
            c = per_reason.setdefault("oversized_script", [0, 0])
            c[0] += 1
            c[1] += int(col["sats"][i])
    if seen != height - older[-1]:
        raise UnspendableError(f"{seen} block(s) found above {older[-1]}, "
                               f"{height - older[-1]} expected")
    if len(outputs) > 10_000:
        raise UnspendableError(f"{len(outputs)} single unspendable outputs – too many to list")
    done = {**prev.done, "height": height, "scripts": scripts,
            "block_hash": cp.get("block_hash"), "outputs": outputs,
            "per_reason": {k: {"outputs": v[0], "sats": v[1]}
                           for k, v in sorted(per_reason.items())},
            "total_outputs": sum(v[0] for v in per_reason.values()),
            "total_sats": sum(v[1] for v in per_reason.values()),
            "op_return_scripts": int(np.unpackbits(bits).sum()),
            "extended_from": older[-1],
            "seconds": round(time.monotonic() - t0, 1),
            "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    tmp = out.with_name(out.name + ".tmp")
    if tmp.exists():
        shutil.rmtree(tmp)
    tmp.mkdir(parents=True)
    bits.tofile(tmp / "op_return.bits")
    (tmp / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    tmp.rename(out)
    log(f"unspendable: height {older[-1]} -> {height}: {done['total_outputs']} output(s), "
        f"{done['total_sats']} sat, {done['op_return_scripts']} OP_RETURN script(s)")
    return done
