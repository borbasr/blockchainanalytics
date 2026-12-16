"""Compare Node1's own parse of a raw block with Bitcoin Core's decoded block (verbosity 2).

Every field both sides know is compared; the result is a list of human-readable differences
(empty = identical). Core amounts are BTC Decimals and are converted to integer satoshis exactly.
"""
from __future__ import annotations

from decimal import Decimal

from blockchain.bitcoin import script as sc
from blockchain.bitcoin.encoding import rpc_hex
from blockchain.bitcoin.parser import COIN, Block

MAX_DIFFS = 20


def btc_to_sats(value: Decimal) -> int:
    sats = Decimal(value) * COIN
    if sats != sats.to_integral_value():
        raise ValueError(f"{value} BTC is not a whole number of satoshis")
    return int(sats)


def compare_block(block: Block, core: dict) -> list[str]:
    d: list[str] = []

    def eq(what: str, mine, theirs) -> None:
        if mine != theirs and len(d) < MAX_DIFFS:
            d.append(f"{what}: node1={mine!r} core={theirs!r}")

    h = block.header
    eq("hash", h.hash_hex, core["hash"])
    eq("previousblockhash", h.prev_hash_hex if core.get("height") else None,
       core.get("previousblockhash"))
    eq("merkleroot", rpc_hex(h.merkle_root), core["merkleroot"])
    eq("version", h.version, core["version"])
    eq("time", h.timestamp, core["time"])
    eq("nonce", h.nonce, core["nonce"])
    eq("bits", f"{h.bits:08x}", core["bits"])
    eq("size", block.size, core["size"])
    eq("weight", block.weight, core["weight"])
    eq("nTx", len(block.transactions), core["nTx"])
    for i, (tx, ct) in enumerate(zip(block.transactions, core["tx"], strict=False)):
        p = f"tx[{i}]"
        eq(f"{p}.txid", tx.txid_hex, ct["txid"])
        eq(f"{p}.wtxid", tx.wtxid_hex, ct["hash"])
        for f, mine in (("version", tx.version), ("size", tx.size), ("vsize", tx.vsize),
                        ("weight", tx.weight), ("locktime", tx.locktime)):
            eq(f"{p}.{f}", mine, ct[f])
        eq(f"{p}.vin", len(tx.inputs), len(ct["vin"]))
        for j, (ti, ci) in enumerate(zip(tx.inputs, ct["vin"], strict=False)):
            q = f"{p}.vin[{j}]"
            if "coinbase" in ci:
                eq(f"{q}.coinbase", ti.is_coinbase, True)
                eq(f"{q}.scriptSig", ti.script_sig.hex(), ci["coinbase"])
            else:
                eq(f"{q}.prevout", (rpc_hex(ti.prev_txid), ti.prev_vout), (ci["txid"], ci["vout"]))
                eq(f"{q}.scriptSig", ti.script_sig.hex(), ci["scriptSig"]["hex"])
            eq(f"{q}.sequence", ti.sequence, ci["sequence"])
            eq(f"{q}.witness", [w.hex() for w in ti.witness], ci.get("txinwitness", []))
        eq(f"{p}.vout", len(tx.outputs), len(ct["vout"]))
        for j, (to, co) in enumerate(zip(tx.outputs, ct["vout"], strict=False)):
            q = f"{p}.vout[{j}]"
            eq(f"{q}.value", to.value_sats, btc_to_sats(co["value"]))
            spk = co["scriptPubKey"]
            eq(f"{q}.script", to.script_pubkey.hex(), spk["hex"])
            info = sc.classify(to.script_pubkey)
            eq(f"{q}.type", sc.CORE_TYPE[info.script_type], spk["type"])
            if info.address is not None or "address" in spk:
                eq(f"{q}.address", info.address, spk.get("address"))
    return d
