"""Bitcoin block and transaction (de)serialization – legacy and SegWit (BIP141/144).

`parse_block(raw)` returns the header, every transaction (inputs, outputs, witnesses) and the
derived identities: block hash, txid (without witness), wtxid (with witness), sizes, weight,
vsize. `serialize_*` rebuild the exact bytes, so round trips are testable. The merkle root is
recomputed and checked; a mismatch raises ParseError (no silent acceptance).
"""
from __future__ import annotations

from dataclasses import dataclass

from blockchain.bitcoin.encoding import ParseError, Reader, compact_size, rpc_hex, sha256d

COIN = 100_000_000
HALVING_INTERVAL = 210_000
MAX_MONEY = 21_000_000 * COIN
NULL_TXID = b"\0" * 32
NULL_VOUT = 0xFFFFFFFF


@dataclass(frozen=True)
class TxIn:
    prev_txid: bytes  # internal byte order
    prev_vout: int
    script_sig: bytes
    sequence: int
    witness: tuple[bytes, ...] = ()

    @property
    def is_coinbase(self) -> bool:
        return self.prev_txid == NULL_TXID and self.prev_vout == NULL_VOUT


@dataclass(frozen=True)
class TxOut:
    value_sats: int
    script_pubkey: bytes


@dataclass(frozen=True)
class Transaction:
    version: int
    inputs: tuple[TxIn, ...]
    outputs: tuple[TxOut, ...]
    locktime: int
    txid: bytes
    wtxid: bytes
    size: int  # full serialization incl. witness
    base_size: int  # without witness

    @property
    def has_witness(self) -> bool:
        return any(i.witness for i in self.inputs)

    @property
    def is_coinbase(self) -> bool:
        return len(self.inputs) == 1 and self.inputs[0].is_coinbase

    @property
    def weight(self) -> int:
        return self.base_size * 3 + self.size

    @property
    def vsize(self) -> int:
        return (self.weight + 3) // 4

    @property
    def txid_hex(self) -> str:
        return rpc_hex(self.txid)

    @property
    def wtxid_hex(self) -> str:
        return rpc_hex(self.wtxid)

    @property
    def output_value(self) -> int:
        return sum(o.value_sats for o in self.outputs)


@dataclass(frozen=True)
class BlockHeader:
    version: int
    prev_hash: bytes
    merkle_root: bytes
    timestamp: int
    bits: int
    nonce: int
    hash: bytes

    @property
    def hash_hex(self) -> str:
        return rpc_hex(self.hash)

    @property
    def prev_hash_hex(self) -> str:
        return rpc_hex(self.prev_hash)

    @property
    def target(self) -> int:
        exponent, mantissa = self.bits >> 24, self.bits & 0x7FFFFF
        return mantissa << (8 * (exponent - 3)) if exponent > 3 else \
            mantissa >> (8 * (3 - exponent))


@dataclass(frozen=True)
class Block:
    header: BlockHeader
    transactions: tuple[Transaction, ...]
    size: int

    @property
    def weight(self) -> int:
        # header + tx count are non-witness data (x4); each tx contributes its own weight
        overhead = 80 + len(compact_size(len(self.transactions)))
        return overhead * 4 + sum(t.weight for t in self.transactions)


def _parse_tx(r: Reader) -> Transaction:
    start = r.pos
    version = r.i32()
    segwit = r.remaining >= 2 and r.data[r.pos] == 0 and r.data[r.pos + 1] != 0
    if segwit:
        if r.read(2) != b"\x00\x01":
            raise ParseError("unknown segwit flag")
    body_start = r.pos
    n_in = r.compact_size()
    raw_in = []
    for _ in range(n_in):
        raw_in.append((r.read(32), r.u32(), r.var_bytes(), r.u32()))
    n_out = r.compact_size()
    outputs = []
    for _ in range(n_out):
        value = r.u64()
        if value > MAX_MONEY:
            raise ParseError(f"output value {value} above MAX_MONEY")
        outputs.append(TxOut(value, r.var_bytes()))
    body_end = r.pos
    witnesses: list[tuple[bytes, ...]] = [()] * n_in
    if segwit:
        witnesses = [tuple(r.var_bytes() for _ in range(r.compact_size())) for _ in range(n_in)]
        if not any(witnesses):
            raise ParseError("segwit marker without any witness data")
    lock_start = r.pos
    locktime = r.u32()
    full = bytes(r.data[start:r.pos])
    if segwit:
        base = (full[:4] + bytes(r.data[body_start:body_end])
                + bytes(r.data[lock_start:r.pos]))
    else:
        base = full
    inputs = tuple(TxIn(p, v, s, q, w) for (p, v, s, q), w in zip(raw_in, witnesses, strict=True))
    return Transaction(version, inputs, tuple(outputs), locktime, sha256d(base), sha256d(full),
                       len(full), len(base))


def parse_transaction(raw: bytes) -> Transaction:
    r = Reader(raw)
    tx = _parse_tx(r)
    if r.remaining:
        raise ParseError(f"{r.remaining} trailing bytes after the transaction")
    return tx


def serialize_transaction(tx: Transaction, *, witness: bool = True) -> bytes:
    use_witness = witness and tx.has_witness
    out = [tx.version.to_bytes(4, "little", signed=True)]
    if use_witness:
        out.append(b"\x00\x01")
    out.append(compact_size(len(tx.inputs)))
    for i in tx.inputs:
        out += [i.prev_txid, i.prev_vout.to_bytes(4, "little"), compact_size(len(i.script_sig)),
                i.script_sig, i.sequence.to_bytes(4, "little")]
    out.append(compact_size(len(tx.outputs)))
    for o in tx.outputs:
        out += [o.value_sats.to_bytes(8, "little"), compact_size(len(o.script_pubkey)),
                o.script_pubkey]
    if use_witness:
        for i in tx.inputs:
            out.append(compact_size(len(i.witness)))
            for item in i.witness:
                out += [compact_size(len(item)), item]
    out.append(tx.locktime.to_bytes(4, "little"))
    return b"".join(out)


def merkle_root(hashes: list[bytes]) -> bytes:
    if not hashes:
        raise ParseError("block without transactions")
    level = list(hashes)
    while len(level) > 1:
        if len(level) % 2:
            level.append(level[-1])
        level = [sha256d(level[i] + level[i + 1]) for i in range(0, len(level), 2)]
    return level[0]


def parse_header(raw80: bytes) -> BlockHeader:
    if len(raw80) != 80:
        raise ParseError("block header must be 80 bytes")
    r = Reader(raw80)
    return BlockHeader(r.i32(), r.read(32), r.read(32), r.u32(), r.u32(), r.u32(), sha256d(raw80))


def parse_block(raw: bytes) -> Block:
    header = parse_header(raw[:80])
    r = Reader(raw, 80)
    txs = tuple(_parse_tx(r) for _ in range(r.compact_size()))
    if r.remaining:
        raise ParseError(f"{r.remaining} trailing bytes after the last transaction")
    if not txs or not txs[0].is_coinbase or any(t.is_coinbase for t in txs[1:]):
        raise ParseError("the first and only the first transaction must be the coinbase")
    if merkle_root([t.txid for t in txs]) != header.merkle_root:
        raise ParseError(f"merkle root mismatch in block {header.hash_hex}")
    return Block(header, txs, len(raw))


def block_subsidy(height: int) -> int:
    halvings = height // HALVING_INTERVAL
    return 0 if halvings >= 64 else (50 * COIN) >> halvings
