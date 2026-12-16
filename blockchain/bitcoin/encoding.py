"""Byte-level helpers: compact-size integers, hashes, Base58Check, Bech32/Bech32m (BIP173/350)."""
from __future__ import annotations

import hashlib


class ParseError(ValueError):
    """Malformed or truncated Bitcoin serialization."""


class Reader:
    """Cursor over a bytes object; every read checks bounds."""

    def __init__(self, data: bytes, pos: int = 0):
        self.data = memoryview(data)
        self.pos = pos

    def read(self, n: int) -> bytes:
        if n < 0 or self.pos + n > len(self.data):
            raise ParseError(f"truncated: need {n} bytes at offset {self.pos}")
        out = bytes(self.data[self.pos:self.pos + n])
        self.pos += n
        return out

    def u8(self) -> int:
        return self.read(1)[0]

    def u32(self) -> int:
        return int.from_bytes(self.read(4), "little")

    def i32(self) -> int:
        return int.from_bytes(self.read(4), "little", signed=True)

    def u64(self) -> int:
        return int.from_bytes(self.read(8), "little")

    def compact_size(self) -> int:
        first = self.u8()
        if first < 0xFD:
            return first
        width = {0xFD: 2, 0xFE: 4, 0xFF: 8}[first]
        value = int.from_bytes(self.read(width), "little")
        if value < (0xFD if width == 2 else 1 << (8 * width // 2)):
            raise ParseError(f"non-canonical compact size {value} at offset {self.pos}")
        return value

    def var_bytes(self) -> bytes:
        return self.read(self.compact_size())

    @property
    def remaining(self) -> int:
        return len(self.data) - self.pos


def compact_size(n: int) -> bytes:
    if n < 0xFD:
        return bytes([n])
    if n <= 0xFFFF:
        return b"\xfd" + n.to_bytes(2, "little")
    if n <= 0xFFFFFFFF:
        return b"\xfe" + n.to_bytes(4, "little")
    return b"\xff" + n.to_bytes(8, "little")


def sha256d(data: bytes) -> bytes:
    return hashlib.sha256(hashlib.sha256(data).digest()).digest()


def hash160(data: bytes) -> bytes:
    return hashlib.new("ripemd160", hashlib.sha256(data).digest()).digest()


def rpc_hex(h: bytes) -> str:
    """Internal (little-endian) hash -> the hex shown by Bitcoin Core RPC and explorers."""
    return h[::-1].hex()


B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


def base58check(version: bytes, payload: bytes) -> str:
    raw = version + payload
    raw += sha256d(raw)[:4]
    n = int.from_bytes(raw, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = B58[r] + out
    return "1" * (len(raw) - len(raw.lstrip(b"\0"))) + out


def base58check_decode(text: str) -> bytes:
    n = 0
    for ch in text:
        n = n * 58 + B58.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big")
    raw = b"\0" * (len(text) - len(text.lstrip("1"))) + raw
    if len(raw) < 5 or sha256d(raw[:-4])[:4] != raw[-4:]:
        raise ValueError("bad base58check checksum")
    return raw[:-4]


BECH32 = "qpzry9x8gf2tvdw0s3jn54khce6mua7l"
BECH32_CONST, BECH32M_CONST = 1, 0x2BC830A3


def _polymod(values: list[int]) -> int:
    gen = (0x3B6A57B2, 0x26508E6D, 0x1EA119FA, 0x3D4233DD, 0x2A1462B3)
    chk = 1
    for v in values:
        top = chk >> 25
        chk = (chk & 0x1FFFFFF) << 5 ^ v
        for i in range(5):
            chk ^= gen[i] if (top >> i) & 1 else 0
    return chk


def _hrp_expand(hrp: str) -> list[int]:
    return [ord(c) >> 5 for c in hrp] + [0] + [ord(c) & 31 for c in hrp]


def _convertbits(data: bytes | list[int], frm: int, to: int, pad: bool) -> list[int]:
    acc = bits = 0
    out = []
    for v in data:
        acc = (acc << frm) | v
        bits += frm
        while bits >= to:
            bits -= to
            out.append((acc >> bits) & ((1 << to) - 1))
    if pad and bits:
        out.append((acc << (to - bits)) & ((1 << to) - 1))
    elif not pad and (bits >= frm or (acc << (to - bits)) & ((1 << to) - 1)):
        raise ValueError("invalid padding")
    return out


def segwit_address(hrp: str, version: int, program: bytes) -> str:
    """BIP173 (v0, Bech32) / BIP350 (v1+, Bech32m) address."""
    data = [version] + _convertbits(program, 8, 5, True)
    const = BECH32_CONST if version == 0 else BECH32M_CONST
    pm = _polymod(_hrp_expand(hrp) + data + [0] * 6) ^ const
    return hrp + "1" + "".join(BECH32[d] for d in data + [(pm >> 5 * (5 - i)) & 31
                                                         for i in range(6)])


def segwit_decode(hrp: str, address: str) -> tuple[int, bytes]:
    addr = address.lower()
    pos = addr.rfind("1")
    if addr[:pos] != hrp:
        raise ValueError("wrong hrp")
    data = [BECH32.index(c) for c in addr[pos + 1:]]
    version = data[0]
    const = BECH32_CONST if version == 0 else BECH32M_CONST
    if _polymod(_hrp_expand(hrp) + data) != const:
        raise ValueError("bad bech32 checksum")
    return version, bytes(_convertbits(data[1:-6], 5, 8, False))
