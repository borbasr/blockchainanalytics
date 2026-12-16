"""PHASE 2: spend resolution / lifecycle / fees against a brute-force UTXO simulation."""
import json
import random

import pytest

from blockchain.bitcoin import parquet_export as pe
from blockchain.bitcoin import utxo
from blockchain.bitcoin.encoding import compact_size, sha256d
from blockchain.bitcoin.parser import (
    Transaction,
    TxIn,
    TxOut,
    merkle_root,
    parse_transaction,
    serialize_transaction,
)

pytest.importorskip("duckdb")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402

P2WPKH = bytes.fromhex("0014" + "11" * 20)
OP_RETURN = b"\x6a\x02hi"
SUBSIDY = 50 * 10**8


def _tx(inputs, outputs, coinbase_tag=None) -> Transaction:
    if coinbase_tag is not None:
        ins = (TxIn(b"\0" * 32, 0xFFFFFFFF, coinbase_tag, 0xFFFFFFFF),)
    else:
        ins = tuple(TxIn(txid, vout, b"", 0xFFFFFFFE) for txid, vout in inputs)
    shell = Transaction(1, ins, tuple(TxOut(v, s) for v, s in outputs), 0, b"", b"", 0, 0)
    return parse_transaction(serialize_transaction(shell))


class Chain:
    """Random valid chain + the expected lifecycle from a plain dict simulation."""

    def __init__(self, n_blocks: int, seed: int = 5, dup_at=(2, 7)):
        rnd = random.Random(seed)
        self.blocks: list[bytes] = []
        self.hashes: list[str] = []
        utxo_set: dict = {}   # (txid, vout) -> (height, tx_index, value)
        self.expected: dict = {}  # (height, tx_index, vout) -> [value, spent or None, unspendable]
        self.fees: dict = {}  # (height, tx_index) -> fee
        prev = b"\0" * 32
        frozen: set = set()  # the first duplicate coinbase is never spent (as on mainnet)
        for h in range(n_blocks):
            txs, fees = [None], 0
            spendable = [kv for kv in utxo_set.items() if kv[0] not in frozen]
            rnd.shuffle(spendable)
            n_tx = 1 if h < 2 or h in dup_at else rnd.randint(1, 4)  # dup blocks: coinbase only
            for ti in range(1, n_tx):
                take = [spendable.pop() for _ in range(min(len(spendable), rnd.randint(1, 2)))]
                if not take:
                    break
                total = sum(v for _, (_, _, v) in take)
                fee = rnd.randint(0, min(1000, total))
                a = (total - fee) // 2
                outs = [(a, P2WPKH), (total - fee - a, P2WPKH), (0, OP_RETURN)]
                keys = [k for k, _ in take]
                tx = _tx(keys, outs)
                for (txid, vout), (ch, cti, _) in take:
                    del utxo_set[(txid, vout)]
                    self.expected[(ch, cti, vout)][1] = (h, ti, keys.index((txid, vout)))
                for vo, (v, s) in enumerate(outs):
                    self.expected[(h, ti, vo)] = [v, None, "op_return" if s == OP_RETURN else None]
                    if s != OP_RETURN:
                        utxo_set[(tx.txid, vo)] = (h, ti, v)
                        spendable.append(((tx.txid, vo), (h, ti, v)))  # same-block spends
                self.fees[(h, ti)] = fee
                fees += fee
                txs.append(tx)
            tag = b"dup" if h in dup_at else h.to_bytes(4, "little")
            cb = _tx(None, [(SUBSIDY + fees, P2WPKH)], coinbase_tag=tag)
            txs[0] = cb
            key = (cb.txid, 0)
            if h == dup_at[1]:  # BIP30: the same coinbase again overwrites the unspent first one
                old = utxo_set[key]
                self.expected[(old[0], old[1], 0)][2] = "bip30_overwritten"
                frozen.discard(key)  # the later copy is an ordinary spendable output
            self.expected[(h, 0, 0)] = [SUBSIDY + fees, None, "genesis" if h == 0 else None]
            if h > 0:
                utxo_set[key] = (h, 0, SUBSIDY + fees)
            if h == dup_at[0]:
                frozen.add(key)
            header = ((1).to_bytes(4, "little") + prev + merkle_root([t.txid for t in txs])
                      + (1231006505 + h).to_bytes(4, "little") + (0x1D00FFFF).to_bytes(4, "little")
                      + h.to_bytes(4, "little"))
            raw = header + compact_size(len(txs)) + b"".join(serialize_transaction(t) for t in txs)
            self.blocks.append(raw)
            prev = sha256d(header)
            self.hashes.append(prev[::-1].hex())

    def block_hash(self, h):
        return self.hashes[h]

    def raw_block(self, bh):
        return self.blocks[self.hashes.index(bh)]


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("utxo")
    chain = Chain(40)
    # the parser treats height 0 like any block; parquet_export computes the subsidy per height
    for a in range(0, 40, 10):
        pe.export_range(chain, tmp / "n", a, a + 10)
    logs = []
    done = utxo.build(tmp / "n", tmp / "u", buckets=16, chunk_ranges=2, bucket_group=4,
                      era_ranges=2, memory_limit="1GB", threads=2, log=logs.append)
    return chain, tmp, done, logs


def test_lifecycle_equals_simulation(built):
    chain, tmp, done, _ = built
    rows = [r for f in sorted((tmp / "u" / "utxo_lifecycle").glob("*.parquet"))
            for r in pq.read_table(f).to_pylist()]
    got = {(r["created_height"], r["tx_index"], r["vout"]):
           [r["value_sats"],
            None if r["spent_height"] is None
            else (r["spent_height"], r["spent_tx_index"], r["spent_input_index"]),
            r["unspendable"]] for r in rows}
    assert len(rows) == len(got) == len(chain.expected) == done["outputs"]
    assert got == chain.expected
    assert any(v[1] and v[1][0] == k[0] for k, v in got.items())  # a same-block spend exists
    assert sum(1 for v in got.values() if v[2] == "bip30_overwritten") == 1
    assert done["duplicate_txids"] == 1 and all(done["checks"].values())


def test_fees_and_totals(built):
    chain, tmp, done, _ = built
    fees = {(r["height"], r["tx_index"]): r["fee_sats"]
            for f in (tmp / "u" / "tx_fees").glob("*.parquet")
            for r in pq.read_table(f).to_pylist()}
    assert fees == chain.fees and done["total_fees_sats"] == sum(chain.fees.values())
    unspent = sum(v[0] for v in chain.expected.values() if v[1] is None)
    assert done["unspent_sats_total"] == unspent
    assert done["unspent"]["genesis"]["sats"] == SUBSIDY and done["unclaimed_sats"] == 0
    assert json.loads((tmp / "u" / "_done.json").read_text())["tip_height"] == 39


def test_rerun_skips_finished_steps(built):
    chain, tmp, done, _ = built
    logs = []
    again = utxo.build(tmp / "n", tmp / "u", buckets=16, chunk_ranges=2, bucket_group=4,
                       era_ranges=2, memory_limit="1GB", threads=2, log=logs.append)
    assert not any(m.startswith(("tx index", "inputs", "spends by range", "fees")) for m in logs)
    assert again["unspent"] == done["unspent"] and again["outputs"] == done["outputs"]


def test_unresolved_input_stops_the_run(tmp_path):
    chain = Chain(12, seed=9)
    for a in (0, 10):
        pe.export_range(chain, tmp_path / "n", a, a + (10 if a == 0 else 2))
    # uniform ranges are required
    with pytest.raises(utxo.UtxoError, match="uniform"):
        utxo.build(tmp_path / "n", tmp_path / "u", buckets=16, memory_limit="1GB", threads=2,
                   log=lambda m: None)


def test_missing_creating_transaction_is_an_error(tmp_path):
    chain = Chain(20, seed=3)
    for a in (0, 10):
        pe.export_range(chain, tmp_path / "n", a, a + 10)
    # drop the first range's transactions: later inputs can no longer be resolved
    m = json.loads((tmp_path / "n" / "_manifest" / "0000000_0000010.json").read_text())
    f = tmp_path / "n" / m["files"]["transactions"]["file"]
    t = pq.read_table(f)
    pq.write_table(t.slice(0, 1), f)
    with pytest.raises(utxo.UtxoError, match="unresolved input"):
        utxo.build(tmp_path / "n", tmp_path / "u", buckets=16, chunk_ranges=2, bucket_group=4,
                   era_ranges=2, memory_limit="1GB", threads=2, log=lambda m: None)




def test_resolve_query_is_a_hash_join_and_scales():
    """The ON ... OR ... form ran as a blockwise nested loop on the server (2026-11-11)."""
    import re
    import time

    import duckdb

    con = duckdb.connect()
    con.execute("CREATE TABLE t (txid BLOB, height INTEGER, tx_index INTEGER)")
    con.execute("CREATE TABLE i (prev_txid BLOB, vout BIGINT, height INTEGER, tx_index INTEGER, "
                "input_index INTEGER)")
    plan = "\n".join(r[1] for r in con.execute("EXPLAIN " + utxo.RESOLVE_SQL).fetchall())
    joins = set(re.findall(r"[A-Z_]*JOIN[A-Z_]*", plan))
    assert joins == {"HASH_JOIN"}, joins
    # 300 000 transactions x 600 000 inputs: seconds with a hash join, hours with a nested loop
    con.execute("INSERT INTO t SELECT ('tx' || i)::BLOB, i, 0 FROM range(300000) r(i)")
    con.execute("INSERT INTO i SELECT ('tx' || (i // 2))::BLOB, 0, i // 2 + 1, 1, i % 2 "
                "FROM range(600000) r(i)")
    t0 = time.monotonic()
    n, bad = con.execute(f"SELECT count(*), count(*) FILTER (WHERE created_height <> "
                         f"spent_height - 1) FROM ({utxo.RESOLVE_SQL})").fetchone()
    assert (n, bad) == (600000, 0)
    assert time.monotonic() - t0 < 30
