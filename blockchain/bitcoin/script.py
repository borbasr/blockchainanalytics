"""scriptPubKey classification and address derivation (mainnet).

The script bytes are the authoritative record (master prompt §4); an address is derived only
where it is unambiguous. P2PK and bare multisig have NO address (explorers that show a "1…"
address for P2PK use the hash of the public key – that is a convention, not the script).
"""
from __future__ import annotations

from dataclasses import dataclass

from blockchain.bitcoin.encoding import base58check, hash160, segwit_address

OP_0, OP_PUSHDATA1, OP_PUSHDATA2, OP_PUSHDATA4 = 0x00, 0x4C, 0x4D, 0x4E
OP_1, OP_16, OP_RETURN = 0x51, 0x60, 0x6A
OP_DUP, OP_EQUAL, OP_EQUALVERIFY, OP_HASH160 = 0x76, 0x87, 0x88, 0xA9
OP_CHECKSIG, OP_CHECKMULTISIG = 0xAC, 0xAE
HRP = "bc"

P2PK, P2PKH, P2SH, P2WPKH, P2WSH, P2TR = "p2pk", "p2pkh", "p2sh", "p2wpkh", "p2wsh", "p2tr"
P2A = "p2a"  # pay-to-anchor: OP_1 <0x4e73> (Bitcoin Core >= 28 "anchor")
WITNESS_UNKNOWN, MULTISIG, NULL_DATA, NONSTANDARD = ("witness_unknown", "multisig", "nulldata",
                                                     "nonstandard")


@dataclass(frozen=True)
class ScriptInfo:
    script_type: str
    address: str | None = None
    witness_version: int | None = None


def _none(*_args) -> None:
    return None


def _pubkey_ok(b: bytes) -> bool:
    return (len(b) == 33 and b[0] in (2, 3)) or (len(b) == 65 and b[0] == 4)


def _pushes(script: bytes) -> list[int | bytes] | None:
    """Opcodes (int) and pushed data (bytes); None if a push runs past the end."""
    out: list[int | bytes] = []
    i = 0
    while i < len(script):
        op = script[i]
        i += 1
        if 0 < op < OP_PUSHDATA1:
            n = op
        elif op in (OP_PUSHDATA1, OP_PUSHDATA2, OP_PUSHDATA4):
            w = {OP_PUSHDATA1: 1, OP_PUSHDATA2: 2, OP_PUSHDATA4: 4}[op]
            if i + w > len(script):
                return None
            n = int.from_bytes(script[i:i + w], "little")
            i += w
        else:
            out.append(op)
            continue
        if i + n > len(script):
            return None
        out.append(script[i:i + n])
        i += n
    return out


def classify(script: bytes, with_address: bool = True) -> ScriptInfo:
    """Script type (+ address unless with_address=False – the encoding is the costly part)."""
    n = len(script)
    enc58 = base58check if with_address else _none
    enc32 = segwit_address if with_address else _none
    if n == 25 and script[:3] == bytes([OP_DUP, OP_HASH160, 20]) \
            and script[23:] == bytes([OP_EQUALVERIFY, OP_CHECKSIG]):
        return ScriptInfo(P2PKH, enc58(b"\x00", script[3:23]))
    if n == 23 and script[:2] == bytes([OP_HASH160, 20]) and script[22] == OP_EQUAL:
        return ScriptInfo(P2SH, enc58(b"\x05", script[2:22]))
    if 4 <= n <= 42 and (script[0] == OP_0 or OP_1 <= script[0] <= OP_16) \
            and script[1] == n - 2 and 2 <= script[1] <= 40:
        version = 0 if script[0] == OP_0 else script[0] - OP_1 + 1
        program = script[2:]
        if version == 0 and len(program) == 20:
            return ScriptInfo(P2WPKH, enc32(HRP, 0, program), 0)
        if version == 0 and len(program) == 32:
            return ScriptInfo(P2WSH, enc32(HRP, 0, program), 0)
        if version == 1 and len(program) == 32:
            return ScriptInfo(P2TR, enc32(HRP, 1, program), 1)
        if version == 1 and program == b"\x4e\x73":
            return ScriptInfo(P2A, enc32(HRP, 1, program), 1)
        if version == 0:
            return ScriptInfo(NONSTANDARD)  # v0 programs must be 20 or 32 bytes
        return ScriptInfo(WITNESS_UNKNOWN, enc32(HRP, version, program), version)
    if n and script[0] == OP_RETURN:
        return ScriptInfo(NULL_DATA)
    if n in (35, 67) and script[-1] == OP_CHECKSIG and script[0] == n - 2 \
            and _pubkey_ok(script[1:-1]):
        return ScriptInfo(P2PK)
    ops = _pushes(script)
    if ops and len(ops) >= 4 and ops[-1] == OP_CHECKMULTISIG \
            and isinstance(ops[0], int) and isinstance(ops[-2], int) \
            and OP_1 <= ops[0] <= OP_16 and OP_1 <= ops[-2] <= OP_16:
        m, k, keys = ops[0] - OP_1 + 1, ops[-2] - OP_1 + 1, ops[1:-2]
        if len(keys) == k and m <= k and all(isinstance(x, bytes) and _pubkey_ok(x)
                                             for x in keys):
            return ScriptInfo(MULTISIG)
    return ScriptInfo(NONSTANDARD)


def p2pk_hash_address(script: bytes) -> str | None:
    """The conventional P2PKH address of a P2PK output's key (display only, not the script)."""
    if classify(script).script_type != P2PK:
        return None
    return base58check(b"\x00", hash160(script[1:-1]))


# Bitcoin Core `scriptPubKey.type` names, for cross-checks against getblock verbosity 2.
CORE_TYPE = {P2PK: "pubkey", P2PKH: "pubkeyhash", P2SH: "scripthash", P2WPKH: "witness_v0_keyhash",
             P2WSH: "witness_v0_scripthash", P2TR: "witness_v1_taproot", P2A: "anchor",
             WITNESS_UNKNOWN: "witness_unknown", MULTISIG: "multisig", NULL_DATA: "nulldata",
             NONSTANDARD: "nonstandard"}
