"""PHASE 1d: Bitcoin blocks -> normalized Parquet per height range, with manifest + checkpoint.

Layout `<root>/<dataset>/<start:07d>_<end:07d>.parquet` for the datasets blocks, transactions,
inputs, outputs (heights [start, end), RANGE_SIZE blocks per file), and
`<root>/_manifest/<start:07d>_<end:07d>.json` written LAST – a range counts as done only when its
manifest exists (the checkpoint). The manifest pins the hash of every block in the range, the
row counts and the sha256 of each file; a re-run verifies those hashes against Bitcoin Core and
skips the range, so processing resumes after a crash and never duplicates. If Core now has a
different block in a finished range (reorg) the run stops with an error (no silent rewrite).

Hashes are stored as 32-byte binary in the RPC display byte order (`.hex()` = Core's string).
Amounts are int64 satoshis. Input scriptSig and witness bytes are NOT copied (they stay in the
Bitcoin Core block files, which are kept): inputs carry their lengths / item counts instead.
Output scripts are kept byte-exact with their type; addresses are derived later on the
de-duplicated scripts dataset (PHASE 1e), not per output (Bech32 encoding is the costly part).
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from dataclasses import dataclass, field
from pathlib import Path

from blockchain.bitcoin import script as sc
from blockchain.bitcoin.parser import Block, block_subsidy, parse_block

RANGE_SIZE = 1000
BATCH_BLOCKS = 100  # blocks held in memory at once; each batch is one Parquet row group
SCHEMA_VERSION = "bitcoin-normalized/1"
DATASETS = ("blocks", "transactions", "inputs", "outputs")


def _schemas():
    import pyarrow as pa

    h32 = pa.binary(32)
    return {
        "blocks": pa.schema([
            ("height", pa.int32()), ("hash", h32), ("prev_hash", h32), ("merkle_root", h32),
            ("time", pa.timestamp("s", tz="UTC")), ("version", pa.int32()),
            ("bits", pa.uint32()), ("nonce", pa.uint32()), ("size", pa.int32()),
            ("weight", pa.int32()), ("n_tx", pa.int32()), ("subsidy_sats", pa.int64()),
            ("coinbase_out_sats", pa.int64())]),
        "transactions": pa.schema([
            ("height", pa.int32()), ("tx_index", pa.int32()), ("txid", h32), ("wtxid", h32),
            ("version", pa.int32()), ("locktime", pa.uint32()), ("size", pa.int32()),
            ("base_size", pa.int32()), ("weight", pa.int32()), ("n_in", pa.int32()),
            ("n_out", pa.int32()), ("is_coinbase", pa.bool_()), ("output_sats", pa.int64())]),
        "inputs": pa.schema([
            ("height", pa.int32()), ("tx_index", pa.int32()), ("input_index", pa.int32()),
            ("txid", h32), ("prev_txid", h32), ("prev_vout", pa.uint32()),
            ("sequence", pa.uint32()), ("script_sig_len", pa.int32()),
            ("witness_items", pa.int32()), ("witness_bytes", pa.int32()),
            ("is_coinbase", pa.bool_())]),
        "outputs": pa.schema([
            ("height", pa.int32()), ("tx_index", pa.int32()), ("vout", pa.int32()),
            ("txid", h32), ("value_sats", pa.int64()), ("script_pubkey", pa.binary()),
            ("script_type", pa.string())]),
    }


def _d(h: bytes) -> bytes:
    """Internal byte order -> RPC display byte order."""
    return h[::-1]


def rows_for_block(height: int, b: Block, out: dict[str, dict[str, list]]) -> None:
    h = b.header
    cb = b.transactions[0]
    blk = out["blocks"]
    for k, v in (("height", height), ("hash", _d(h.hash)), ("prev_hash", _d(h.prev_hash)),
                 ("merkle_root", _d(h.merkle_root)), ("time", h.timestamp),
                 ("version", h.version), ("bits", h.bits), ("nonce", h.nonce),
                 ("size", b.size), ("weight", b.weight), ("n_tx", len(b.transactions)),
                 ("subsidy_sats", block_subsidy(height)),
                 ("coinbase_out_sats", cb.output_value)):
        blk[k].append(v)
    txs, ins, outs = out["transactions"], out["inputs"], out["outputs"]
    for ti, tx in enumerate(b.transactions):
        txid = _d(tx.txid)
        for k, v in (("height", height), ("tx_index", ti), ("txid", txid),
                     ("wtxid", _d(tx.wtxid)), ("version", tx.version),
                     ("locktime", tx.locktime), ("size", tx.size), ("base_size", tx.base_size),
                     ("weight", tx.weight), ("n_in", len(tx.inputs)),
                     ("n_out", len(tx.outputs)), ("is_coinbase", tx.is_coinbase),
                     ("output_sats", tx.output_value)):
            txs[k].append(v)
        for ii, i in enumerate(tx.inputs):
            for k, v in (("height", height), ("tx_index", ti), ("input_index", ii),
                         ("txid", txid), ("prev_txid", _d(i.prev_txid)),
                         ("prev_vout", i.prev_vout), ("sequence", i.sequence),
                         ("script_sig_len", len(i.script_sig)),
                         ("witness_items", len(i.witness)),
                         ("witness_bytes", sum(len(w) for w in i.witness)),
                         ("is_coinbase", i.is_coinbase)):
                ins[k].append(v)
        for vo, o in enumerate(tx.outputs):
            info = sc.classify(o.script_pubkey, with_address=False)
            for k, v in (("height", height), ("tx_index", ti), ("vout", vo), ("txid", txid),
                         ("value_sats", o.value_sats), ("script_pubkey", o.script_pubkey),
                         ("script_type", info.script_type)):
                outs[k].append(v)


@dataclass
class RangeResult:
    start: int
    end: int
    skipped: bool = False
    rows: dict = field(default_factory=dict)
    bytes_written: int = 0
    raw_bytes: int = 0
    seconds: float = 0.0


def _write_batch(writer, table) -> None:
    writer.write_table(table, row_group_size=1 << 20)


def range_name(start: int, end: int) -> str:
    return f"{start:07d}_{end:07d}"


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def manifest_path(root: Path, start: int, end: int) -> Path:
    return root / "_manifest" / f"{range_name(start, end)}.json"


def export_range(rpc, root: Path, start: int, end: int) -> RangeResult:
    """Write [start, end) unless its manifest exists and still matches Core's block hashes."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    t0 = time.monotonic()
    mpath = manifest_path(root, start, end)
    hashes = [rpc.block_hash(h) for h in range(start, end)]
    if mpath.exists():
        m = json.loads(mpath.read_text(encoding="utf-8"))
        if m["block_hashes"] != hashes:
            bad = next(start + i for i, (a, b) in enumerate(
                zip(m["block_hashes"], hashes, strict=True)) if a != b)
            raise RuntimeError(f"range {range_name(start, end)}: block {bad} changed since it was "
                               "exported (reorg?) – stop; re-export needs a decision")
        return RangeResult(start, end, skipped=True, seconds=time.monotonic() - t0)
    schemas = _schemas()
    targets = {ds: root / ds / f"{range_name(start, end)}.parquet" for ds in DATASETS}
    tmps = {ds: t.with_name(t.name + ".tmp") for ds, t in targets.items()}
    writers = {}
    rows = dict.fromkeys(DATASETS, 0)
    raw_total = 0
    try:
        for ds in DATASETS:
            targets[ds].parent.mkdir(parents=True, exist_ok=True)
            writers[ds] = pq.ParquetWriter(tmps[ds], schemas[ds], compression="zstd")
        for batch_start in range(start, end, BATCH_BLOCKS):
            # memory stays bounded by one batch, not by the whole range (OOM 2026-11-05)
            cols = {ds: {f.name: [] for f in schemas[ds]} for ds in DATASETS}
            for height in range(batch_start, min(batch_start + BATCH_BLOCKS, end)):
                bh = hashes[height - start]
                raw = rpc.raw_block(bh)
                raw_total += len(raw)
                block = parse_block(raw)
                if block.header.hash[::-1].hex() != bh:
                    raise RuntimeError(f"height {height}: parsed hash differs from Core's {bh}")
                rows_for_block(height, block, cols)
                del raw, block
            for ds in DATASETS:
                table = pa.table(cols[ds], schema=schemas[ds])
                _write_batch(writers[ds], table)
                rows[ds] += table.num_rows
            del cols
        for w in writers.values():
            w.close()
    except BaseException:
        for w in writers.values():
            w.close()
        for t in tmps.values():
            t.unlink(missing_ok=True)
        raise
    res = RangeResult(start, end, raw_bytes=raw_total)
    files = {}
    for ds in DATASETS:
        os.replace(tmps[ds], targets[ds])
        size = targets[ds].stat().st_size
        res.rows[ds] = rows[ds]
        res.bytes_written += size
        files[ds] = {"file": str(targets[ds].relative_to(root)), "rows": rows[ds],
                     "sha256": _sha256(targets[ds]), "bytes": size}
    res.seconds = time.monotonic() - t0
    mpath.parent.mkdir(parents=True, exist_ok=True)
    tmp = mpath.with_name(mpath.name + ".tmp")
    tmp.write_text(json.dumps({
        "schema_version": SCHEMA_VERSION, "start": start, "end": end, "block_hashes": hashes,
        "files": files, "raw_block_bytes": raw_total, "seconds": round(res.seconds, 3),
        "written_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}, indent=1),
        encoding="utf-8")
    os.replace(tmp, mpath)
    return res
