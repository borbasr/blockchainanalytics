"""PHASE 1a: Bitcoin block / transaction parser and script classification (offline vectors)."""
import pytest

from blockchain.bitcoin import encoding as enc
from blockchain.bitcoin import parser as bp
from blockchain.bitcoin import script as sc

# Genesis block (height 0), 285 bytes – self-checking: its double-SHA256 must be the famous hash.
GENESIS = bytes.fromhex(
    "0100000000000000000000000000000000000000000000000000000000000000000000003ba3edfd7a7b12b2"
    "7ac72c3e67768f617fc81bc3888a51323a9fb8aa4b1e5e4a29ab5f49ffff001d1dac2b7c01010000000100"
    "00000000000000000000000000000000000000000000000000000000000000ffffffff4d04ffff001d0104"
    "455468652054696d65732030332f4a616e2f32303039204368616e63656c6c6f72206f6e206272696e6b20"
    "6f66207365636f6e64206261696c6f757420666f722062616e6b73ffffffff0100f2052a01000000434104"
    "678afdb0fe5548271967f1a67130b7105cd6a828e03909a67962e0ea1f61deb649f6bc3f4cef38c4f35504"
    "e51ec112de5c384df7ba0b8d578a4c702b6bf11d5fac00000000")


def test_genesis_block():
    b = bp.parse_block(GENESIS)
    h = b.header
    assert h.hash_hex == "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f"
    assert h.prev_hash == b"\0" * 32 and h.timestamp == 1231006505 and h.nonce == 2083236893
    assert h.bits == 0x1D00FFFF and h.target == 0xFFFF << 208
    assert int.from_bytes(h.hash, "little") <= h.target  # proof of work holds
    assert b.size == 285 and len(b.transactions) == 1
    cb = b.transactions[0]
    assert cb.is_coinbase and not cb.has_witness
    assert cb.txid_hex == "4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"
    assert cb.txid == cb.wtxid and cb.size == cb.base_size == 204 and cb.weight == 816
    assert b"The Times 03/Jan/2009 Chancellor on brink of second bailout for banks" \
        in cb.inputs[0].script_sig
    out = cb.outputs[0]
    assert out.value_sats == 50 * bp.COIN == bp.block_subsidy(0)
    info = sc.classify(out.script_pubkey)
    assert info.script_type == sc.P2PK and info.address is None
    assert sc.p2pk_hash_address(out.script_pubkey) == "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"
    assert bp.serialize_transaction(cb) == GENESIS[81:]
    assert b.weight == 285 * 4


def test_tampered_block_is_refused():
    bad = bytearray(GENESIS)
    bad[-10] ^= 1  # change one byte of the output script -> txid -> merkle root mismatch
    with pytest.raises(enc.ParseError, match="merkle"):
        bp.parse_block(bytes(bad))
    with pytest.raises(enc.ParseError, match="trailing"):
        bp.parse_block(GENESIS + b"\0")
    with pytest.raises(enc.ParseError, match="truncated"):
        bp.parse_block(GENESIS[:-1])


def _segwit_tx() -> bp.Transaction:
    ins = (bp.TxIn(bytes(range(32)), 1, b"", 0xFFFFFFFD, (b"\x30" * 71, b"\x02" * 33)),
           bp.TxIn(bytes(range(1, 33)), 0, b"\x51", 0xFFFFFFFF, ()))
    outs = (bp.TxOut(12_345, bytes.fromhex("0014751e76e8199196d454941c45d1b3a323f1433bd6")),
            bp.TxOut(0, b"\x6a\x04node"))
    shell = bp.Transaction(2, ins, outs, 800_000, b"", b"", 0, 0)
    return bp.parse_transaction(bp.serialize_transaction(shell))


def test_segwit_round_trip_ids_and_weight():
    tx = _segwit_tx()
    raw = bp.serialize_transaction(tx)
    assert raw[4:6] == b"\x00\x01" and tx.has_witness
    base = bp.serialize_transaction(tx, witness=False)
    assert tx.txid == enc.sha256d(base) and tx.wtxid == enc.sha256d(raw) and tx.txid != tx.wtxid
    assert tx.size == len(raw) and tx.base_size == len(base)
    assert tx.weight == 3 * len(base) + len(raw) and tx.vsize == (tx.weight + 3) // 4
    assert tx.inputs[0].witness[1] == b"\x02" * 33 and tx.inputs[1].witness == ()
    assert tx.output_value == 12_345 and not tx.is_coinbase
    assert bp.parse_transaction(raw) == tx


def test_marker_without_witness_and_bad_values_are_refused():
    tx = _segwit_tx()
    raw = bytearray(bp.serialize_transaction(tx))
    raw[5] = 0x02  # unknown flag
    with pytest.raises(enc.ParseError, match="flag"):
        bp.parse_transaction(bytes(raw))
    noncanonical = b"\xfd\x01\x00"
    with pytest.raises(enc.ParseError, match="non-canonical"):
        enc.Reader(noncanonical).compact_size()
    big = bp.Transaction(1, tx.inputs[1:], (bp.TxOut(bp.MAX_MONEY + 1, b"\x51"),), 0,
                         b"", b"", 0, 0)
    with pytest.raises(enc.ParseError, match="MAX_MONEY"):
        bp.parse_transaction(bp.serialize_transaction(big))


def test_merkle_root_odd_count_duplicates_last():
    a, b_, c = (enc.sha256d(bytes([i])) for i in range(3))
    ab, cc = enc.sha256d(a + b_), enc.sha256d(c + c)
    assert bp.merkle_root([a, b_, c]) == enc.sha256d(ab + cc)
    assert bp.merkle_root([a]) == a


@pytest.mark.parametrize("script_hex, kind, address", [
    ("76a91462e907b15cbf27d5425399ebf6f0fb50ebb88f1888ac", sc.P2PKH,
     "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"),
    ("0014751e76e8199196d454941c45d1b3a323f1433bd6", sc.P2WPKH,
     "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4"),
    ("00201863143c14c5166804bd19203356da136c985678cd4d27a1b8c6329604903262", sc.P2WSH,
     "bc1qrp33g0q5c5txsp9arysrx4k6zdkfs4nce4xj0gdcccefvpysxf3qccfmv3"),
    ("512079be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798", sc.P2TR,
     "bc1p0xlxvlhemja6c4dqv22uapctqupfhlxm9h8z3k2e72q4k9hcz7vqzk5jj0"),
    ("a914" + "11" * 20 + "87", sc.P2SH, None),
    ("6a0b68656c6c6f20776f726c64", sc.NULL_DATA, None),
    ("5121" + "02" + "11" * 32 + "21" + "03" + "22" * 32 + "52ae", sc.MULTISIG, None),
    ("5221" + "02" + "11" * 32 + "51ae", sc.NONSTANDARD, None),  # m > n
    ("0015" + "00" * 21, sc.NONSTANDARD, None),  # v0 program of 21 bytes
    ("5202abcd", sc.WITNESS_UNKNOWN, None),
    ("4c05ab", sc.NONSTANDARD, None),  # push past the end
    ("", sc.NONSTANDARD, None),
])
def test_script_classification(script_hex, kind, address):
    info = sc.classify(bytes.fromhex(script_hex))
    assert info.script_type == kind
    if address is not None:
        assert info.address == address


def test_address_encodings_round_trip():
    p2sh = sc.classify(bytes.fromhex("a914" + "11" * 20 + "87")).address
    assert p2sh.startswith("3") and enc.base58check_decode(p2sh) == b"\x05" + b"\x11" * 20
    for version, program in ((0, b"\x01" * 20), (1, b"\x02" * 32), (16, b"\x03\x04")):
        addr = enc.segwit_address("bc", version, program)
        assert enc.segwit_decode("bc", addr) == (version, program)
    with pytest.raises(ValueError):
        enc.segwit_decode("bc", "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t5")  # bad checksum


def test_subsidy_schedule():
    assert bp.block_subsidy(209_999) == 50 * bp.COIN
    assert bp.block_subsidy(210_000) == 25 * bp.COIN
    assert bp.block_subsidy(840_000) == 312_500_000
    assert bp.block_subsidy(64 * 210_000) == 0
    total = sum(bp.block_subsidy(h * 210_000) * 210_000 for h in range(64))
    assert total == 2_099_999_997_690_000  # the real 21 M cap in satoshis
