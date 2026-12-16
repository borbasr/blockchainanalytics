"""Redesign step R7a: new blocks into the durable files. WRITES FILES ONLY.

Reads decoded blocks from Bitcoin Core (`getblock <hash> 3`, read only) and, per block,

  1. appends the bytes of the scripts the block creates to the script log
     <durable>/follow/script_bytes.bin + script_end.u64   (script id -> its bytes, for every
     id from <durable>/follow/_base.json["scripts"] on; older scripts are in the frozen
     scripts dataset the history was built from),
  2. `durable_ids.Durable.append` – ids for the new scripts, the block's rows into
     `tx_io_tip/` (folded into `tx_io/` when a range is complete), the checkpoint last.

Then the wallet groups advance over the new blocks (`wallet_groups.WalletGroups.advance`)
and the unspendable outputs get their file for the new height (`unspendable.extend`).

It follows only the blocks the on-chain follower (`onchain_live`) already holds: that
follower owns the confirmation depth and the block prices. It STOPS (nothing more written)
when the stored tip is no longer on Bitcoin Core's chain, when a block does not build on
the stored one, or when a block differs from the on-chain follower's block (time, created
and unspendable satoshis). A reorganisation below the checkpoint needs a human.

A crash between 1 and 2 leaves script bytes the checkpoint does not know: they are cut off
at the next start, as `Durable` does with its own files.
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path

import numpy as np

from blockchain.bitcoin import unspendable as un
from blockchain.bitcoin.durable_ids import Durable, DurableError
from blockchain.bitcoin.onchain_live import _sats
from blockchain.bitcoin.wallet_groups import WalletGroups

SCHEMA_VERSION = "group-follow/1"


class FollowError(RuntimeError):
    pass


def block_io(block: dict) -> tuple[list[tuple], list[tuple], dict[bytes, bytes], dict]:
    """A decoded block (verbosity 3) as `Durable.append` takes it.

    Returns (inputs, outputs, script bytes by sha256 of the output scripts, satoshi sums
    {"spendable", "unspendable"} of the outputs by the rule of `unspendable.dead_script`)."""
    h = int(block["height"])
    inputs, outputs, scripts = [], [], {}
    sums = {"spendable": 0, "unspendable": 0}
    for ti, tx in enumerate(block["tx"]):
        coinbase = "coinbase" in tx["vin"][0]
        if coinbase != (ti == 0) or (coinbase and len(tx["vin"]) != 1):
            raise FollowError(f"block {h} tx {ti}: coinbase in the wrong place")
        for ii, vin in enumerate([] if coinbase else tx["vin"]):
            prev = vin.get("prevout")
            if prev is None or "height" not in prev or "value" not in prev:
                raise FollowError(f"block {h} tx {ti}: an input has no prevout "
                                  "(getblock verbosity 3 is required)")
            if int(prev["height"]) > h:
                raise FollowError(f"block {h} tx {ti}: spends an output of a later block")
            script = bytes.fromhex(prev["scriptPubKey"]["hex"])
            inputs.append((ti, ii, hashlib.sha256(script).digest(), _sats(prev["value"]),
                           int(prev["height"])))
        for n, vout in enumerate(tx["vout"]):
            script = bytes.fromhex(vout["scriptPubKey"]["hex"])
            sha, sats = hashlib.sha256(script).digest(), _sats(vout["value"])
            scripts[sha] = script
            outputs.append((ti, n, sha, sats))
            sums["unspendable" if un.dead_script(script) else "spendable"] += sats
    return inputs, outputs, scripts, sums


class ScriptLog:
    """The bytes of the scripts created after the history build, by script id."""

    def __init__(self, durable: Path, scripts: int, height: int, create: bool = False):
        self.dir = durable / "follow"
        base = self.dir / "_base.json"
        if not base.exists():
            if not create:
                raise FollowError(f"{base} is missing – no block has been followed yet")
            self.dir.mkdir(exist_ok=True)
            for name in ("script_bytes.bin", "script_end.u64"):
                (self.dir / name).write_bytes(b"")
            tmp = base.with_suffix(".tmp")
            tmp.write_text(json.dumps({"schema_version": SCHEMA_VERSION, "height": height,
                                       "scripts": scripts}), encoding="utf-8")
            os.replace(tmp, base)
        self.base = json.loads(base.read_text(encoding="utf-8"))
        if self.base["schema_version"] != SCHEMA_VERSION:
            raise FollowError(f"{base}: schema {self.base['schema_version']}")
        self.first = int(self.base["scripts"])
        if scripts < self.first:
            raise FollowError(f"the checkpoint holds {scripts} scripts, fewer than the "
                              f"{self.first} the follower started from")
        # cut what an interrupted block left behind
        ends = self.dir / "script_end.u64"
        want = 8 * (scripts - self.first)
        if ends.stat().st_size < want:
            raise FollowError(f"{ends} is shorter than the checkpoint says – the durable "
                              "files were appended without the follower")
        if ends.stat().st_size > want:
            os.truncate(ends, want)
        self.end = np.fromfile(ends, dtype="<u8")
        size = int(self.end[-1]) if len(self.end) else 0
        data = self.dir / "script_bytes.bin"
        if data.stat().st_size < size:
            raise FollowError(f"{data} is shorter than its index says")
        if data.stat().st_size > size:
            os.truncate(data, size)

    def append(self, scripts: list[bytes]) -> None:
        if not scripts:
            return
        at = int(self.end[-1]) if len(self.end) else 0
        new = (at + np.cumsum([len(s) for s in scripts])).astype("<u8")
        for name, blob in (("script_bytes.bin", b"".join(scripts)),
                           ("script_end.u64", new.tobytes())):
            with open(self.dir / name, "ab") as f:
                f.write(blob)
                f.flush()
                os.fsync(f.fileno())
        self.end = np.concatenate([self.end, new])

    def lengths(self) -> np.ndarray:
        return np.diff(self.end.astype(np.int64), prepend=0)

    def first_bytes(self) -> np.ndarray:
        """The first byte of every logged script (0 for an empty script)."""
        data = np.memmap(self.dir / "script_bytes.bin", dtype=np.uint8, mode="r") \
            if len(self.end) and int(self.end[-1]) else np.zeros(0, dtype=np.uint8)
        length = self.lengths()
        start = self.end.astype(np.int64) - length
        out = np.zeros(len(length), dtype=np.uint8)
        has = length > 0
        out[has] = data[start[has]]
        return out

    def script(self, script_id: int) -> bytes:
        i = script_id - self.first
        if not 0 <= i < len(self.end):
            raise FollowError(f"script {script_id} is not in the script log")
        a = int(self.end[i - 1]) if i else 0
        with open(self.dir / "script_bytes.bin", "rb") as f:
            f.seek(a)
            return f.read(int(self.end[i]) - a)


def addresses(durable: Path, older=None):
    """A resolver script id -> address: the script log for followed scripts, `older` (the
    resolver of the frozen scripts dataset) for the rest."""
    from blockchain.bitcoin import script as sc

    def resolve(ids: list[int]) -> dict[int, str]:
        cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
        if not (durable / "follow" / "_base.json").exists():
            return older(ids) if older else {}
        log = ScriptLog(durable, int(cp["scripts"]), int(cp["height"]))
        new = sorted({int(i) for i in ids if int(i) >= log.first})
        out = older([int(i) for i in ids if int(i) < log.first]) if older else {}
        for sid in new:
            info = sc.classify(log.script(sid))
            out[sid] = info.address or f"(no address, {info.script_type})"
        return out
    return resolve


def onchain_blocks(onchain: Path) -> tuple[dict, dict[int, dict]]:
    """State and blocks (height -> epoch, created_sats, unspendable_sats) of the on-chain
    follower – read only."""
    import pyarrow.parquet as pq

    path = onchain / "tail" / "state.json"
    if not path.exists():
        raise FollowError(f"{path} is missing – the on-chain follower has not run")
    state = json.loads(path.read_text(encoding="utf-8"))
    rows = pq.read_table(onchain / "tail" / "blocks.parquet", columns=[
        "height", "epoch", "created_sats", "unspendable_sats"]).to_pylist()
    return state, {r["height"]: r for r in rows if r["height"] <= state["height"]}


def plan(rpc, durable: Path, onchain: Path) -> dict:
    """What a run would do – reads only."""
    cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
    state, blocks = onchain_blocks(onchain)
    res = {"height": int(cp["height"]), "block_hash": cp.get("block_hash"),
           "scripts": int(cp["scripts"]), "target": int(state["height"]),
           "to_follow": max(int(state["height"]) - int(cp["height"]), 0),
           "onchain_first_block": min(blocks) if blocks else None,
           "masks": sorted(int(p.name[1:]) for p in (durable / "unspendable").glob("h*")
                           if p.name[1:].isdigit())[-3:]}
    if rpc is not None:
        res["tip_on_core_chain"] = rpc.block_hash(res["height"]) == res["block_hash"]
        res["target_on_core_chain"] = rpc.block_hash(res["target"]) == state["hash"]
    return res


def follow(rpc, durable: Path, onchain: Path, *, max_blocks: int | None = None, guard=None,
           log=print) -> dict:
    """Follow the blocks the on-chain follower holds; then wallet groups and the mask."""
    t0 = time.monotonic()
    spent = dict.fromkeys(("open", "core", "decode", "lookup", "append", "wallet_groups",
                           "unspendable"), 0.0)

    def lap(name: str) -> None:
        nonlocal t0
        now = time.monotonic()
        spent[name] += now - t0
        t0 = now

    d = Durable(durable)
    if d.cp.get("block_hash") is None:
        raise FollowError("the durable checkpoint has no block hash")
    start = d.height
    scripts_log = ScriptLog(durable, d.scripts, d.height, create=True)
    state, blocks = onchain_blocks(onchain)
    if rpc.block_hash(d.height) != d.cp["block_hash"]:
        raise FollowError(f"block {d.height} {d.cp['block_hash']} is no longer on Bitcoin "
                          "Core's chain (reorganisation below the checkpoint)")
    if rpc.block_hash(int(state["height"])) != state["hash"]:
        raise FollowError("the on-chain follower's last block is no longer on Core's chain")
    last_hash, done = d.cp["block_hash"], 0
    lap("open")
    for h in range(d.height + 1, int(state["height"]) + 1):
        if max_blocks is not None and done >= max_blocks:
            break
        block = rpc.call("getblock", rpc.block_hash(h), 3)
        lap("core")
        if int(block["height"]) != h or block.get("previousblockhash") != last_hash:
            raise FollowError(f"block {h} does not build on {last_hash} (reorg)")
        inputs, outputs, scripts, sums = block_io(block)
        lap("decode")
        oc = blocks.get(h)
        if oc is None or int(block["time"]) != oc["epoch"] \
                or sums["spendable"] != oc["created_sats"] \
                or sums["unspendable"] != oc["unspendable_sats"]:
            raise FollowError(f"block {h} differs from the on-chain follower's block")
        # the scripts the block creates, in the order `Durable.append` numbers them
        ordered = sorted(outputs, key=lambda r: (r[0], r[1]))
        m = np.frombuffer(b"".join(r[2] for r in ordered), dtype=np.uint8).reshape(-1, 32)
        fresh = dict.fromkeys(ordered[i][2] for i in np.flatnonzero(d.index.lookup(m) < 0))
        lap("lookup")
        scripts_log.append([scripts[sha] for sha in fresh])
        res = d.append(h, block["hash"], last_hash, inputs, outputs)
        if res["new_scripts"] != len(fresh) or d.scripts - scripts_log.first != len(
                scripts_log.end):
            raise FollowError(f"block {h}: the script log and the ids disagree")
        last_hash = block["hash"]
        done += 1
        lap("append")
        if done % 100 == 0:
            log(f"follow: {done} block(s), now at {h} of {state['height']}; seconds "
                + ", ".join(f"{k} {round(v)}" for k, v in spent.items() if v >= 0.5))
    groups = WalletGroups(durable, log, guard)
    advanced = groups.advance()
    lap("wallet_groups")
    mask = un.extend(durable, log=log)
    lap("unspendable")
    out = {"followed": done, "from": start, "height": d.height, "target": int(state["height"]),
           "seconds": {k: round(v, 1) for k, v in spent.items()},
           "scripts": d.scripts, "scripts_since_the_history": d.scripts - scripts_log.first,
           "wallet_groups": {**advanced, "groups": groups.groups(),
                             "refused_merges": len(groups._refused())},
           "unspendable": {k: mask[k] for k in ("height", "total_outputs", "total_sats",
                                                "op_return_scripts")}}
    return out


__all__ = ["DurableError", "FollowError", "ScriptLog", "addresses", "block_io", "follow",
           "onchain_blocks", "plan"]
