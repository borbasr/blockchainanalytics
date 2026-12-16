"""PHASE 5b-1: transaction inputs, CoinJoin flags and common-input entities on a test chain."""
import hashlib
import random
from pathlib import Path

import pytest

from blockchain.bitcoin import entity_cluster as ec
from blockchain.bitcoin import entity_inputs as ei
from blockchain.bitcoin import parquet_export as pe
from blockchain.bitcoin import script_ids as si
from blockchain.bitcoin import utxo
from blockchain.bitcoin.encoding import compact_size, sha256d
from blockchain.bitcoin.parser import merkle_root, serialize_transaction
from tests.test_bitcoin_utxo import SUBSIDY, _tx

pytest.importorskip("duckdb")
np = pytest.importorskip("numpy")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
N_BLOCKS = 40


def S(i: int) -> bytes:
    return b"\x00\x14" + hashlib.sha256(b"s%d" % i).digest()[:20]


class EntityChain:
    """Coinbases to S(h); scripted and random spends. Records what L1 must see per transaction."""

    def __init__(self, seed: int = 11):
        rnd = random.Random(seed)
        self.blocks, self.hashes, prev = [], [], b"\0" * 32
        self.txs = []            # (height, tx_index, [input scripts], coinjoin?)
        coins = {}               # name -> (txid, vout, value, script)
        free = []                # spendable names for the random part
        fresh = iter(range(1000, 100000))
        plan = {
            12: [("A", ["cb1", "cb2"], [S(100), S(101)], False)],
            13: [("B", ["cb3", "A0"], [S(102)], False)],
            # three equal outputs, three different input scripts, <= 6 outputs: CoinJoin shape
            14: [("C", ["cb4", "cb5", "cb6"], "equal3", True)],
            15: [("D", ["cb7", "cb8"], [S(103)], False)],        # two different owners
            21: [("E", ["C0", "cb9"], [S(104), S(9)], False),
                 ("G", ["A1", "cb10"], [S(105), S(1)], False)],  # pays S(1) again: no link
            22: [("H", ["G1", "cb11"], [S(106), S(2)], False)],  # spends that S(1) coin
            # a bridge: one input from {S110, S9}, one from {S1, S2, S11} – both grown entities
            23: [("K", ["E1", "H1"], [S(107)], False)],
        }
        reserved = {n for txs in plan.values() for _, ins, _, _ in txs for n in ins}
        reserved.add("B0")   # never spent: a wallet funded only by the entity of S(3)
        for h in range(N_BLOCKS):
            txs = [None]
            todo = list(plan.get(h, []))
            if h >= 24:
                for _ in range(rnd.randint(1, 3)):
                    k = min(len(free), rnd.randint(1, 3))
                    if k:
                        ins = [free.pop(rnd.randrange(len(free))) for _ in range(k)]
                        outs = [S(rnd.choice([*range(200, 215), next(fresh)]))
                                for _ in range(rnd.randint(1, 2))]
                        todo.append((f"r{h}_{len(todo)}", ins, outs, False))
            for name, ins, outs, coinjoin in todo:
                total = sum(coins[n][2] for n in ins)
                if outs == "equal3":
                    pay = [(1000, S(110)), (1000, S(111)), (1000, S(112)),
                           (total - 3000, S(113))]
                else:
                    part = total // len(outs)
                    pay = [(part + i, s) for i, s in enumerate(outs)]
                    pay[-1] = (total - sum(v for v, _ in pay[:-1]), outs[-1])
                tx = _tx([(coins[n][0], coins[n][1]) for n in ins], pay)
                self.txs.append((h, len(txs), [coins[n][3] for n in ins], coinjoin))
                for vo, (v, s) in enumerate(pay):
                    coins[f"{name}{vo}"] = (tx.txid, vo, v, s)
                    if f"{name}{vo}" not in reserved:
                        free.append(f"{name}{vo}")
                txs.append(tx)
            cb = _tx(None, [(SUBSIDY, S(h))], coinbase_tag=h.to_bytes(4, "little"))
            txs[0] = cb
            if h > 0:
                coins[f"cb{h}"] = (cb.txid, 0, SUBSIDY, S(h))
                if f"cb{h}" not in reserved and h not in (7, 8):
                    free.append(f"cb{h}")
            header = ((1).to_bytes(4, "little") + prev + merkle_root([t.txid for t in txs])
                      + (1231006505 + h).to_bytes(4, "little")
                      + (0x1D00FFFF).to_bytes(4, "little") + h.to_bytes(4, "little"))
            self.blocks.append(header + compact_size(len(txs))
                               + b"".join(serialize_transaction(t) for t in txs))
            prev = sha256d(header)
            self.hashes.append(prev[::-1].hex())

    def block_hash(self, h):
        return self.hashes[h]

    def raw_block(self, bh):
        return self.blocks[self.hashes.index(bh)]


def _labels(path: Path, ids: dict, rows: list[tuple]) -> None:
    """rows: (script, name, type, confidence, conflict, public_use)."""
    path.mkdir(parents=True, exist_ok=True)
    sha = [hashlib.sha256(r[0]).digest() for r in rows]
    pq.write_table(pa.table({
        "script_sha256": pa.array(sha, pa.binary(32)),
        "entity_name": [r[1] for r in rows], "entity_type": [r[2] for r in rows],
        "confidence": [r[3] for r in rows], "conflict": [r[4] for r in rows],
        "public_use": [r[5] for r in rows]}), path / "address_labels.parquet")
    uniq = sorted(set(sha))
    pq.write_table(pa.table({
        "script_sha256": pa.array(uniq, pa.binary(32)),
        "script_id": pa.array([ids.get(s) for s in uniq], pa.uint32())}),
        path / "label_scripts.parquet")


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    from blockchain.bitcoin.scripts_dataset import build as build_scripts

    tmp = tmp_path_factory.mktemp("entities")
    chain = EntityChain()
    for a in range(0, N_BLOCKS, 10):
        pe.export_range(chain, tmp / "n", a, a + 10)
    quiet = lambda m: None  # noqa: E731
    utxo.build(tmp / "n", tmp / "u", buckets=16, chunk_ranges=2, bucket_group=4, era_ranges=2,
               memory_limit="1GB", threads=2, log=quiet)
    build_scripts(tmp / "n", tmp / "s", buckets=16, chunk_ranges=1, memory_limit="1GB",
                  threads=2, workers=1, log=quiet)
    si.build(tmp / "n", tmp / "s", tmp / "e", workers=1, log=quiet)
    ids = {}
    first = 0
    for p in sorted((tmp / "s" / "scripts").glob("part-*.parquet")):
        for i, r in enumerate(pq.read_table(p, columns=["script_sha256"]).to_pylist()):
            ids[r["script_sha256"]] = first + i
        first += pq.ParquetFile(p).metadata.num_rows
    sid = lambda s: ids[hashlib.sha256(s).digest()]  # noqa: E731
    _labels(tmp / "labels", ids, [
        (S(7), "Exchange X", "exchange", "curated", False, True),
        (S(8), "Exchange Y", "exchange", "curated", False, False),
        (S(3), "Custody Z", "custodian", "curated", False, True),
        (S(1), "Pool P", "mining_pool", "curated", False, True),          # not a seed type
        (S(4), "Explorer tag", "exchange", "third_party", False, False),  # a hint: never a seed
        (S(7), "ExchangeX.com", "exchange", "third_party", False, False),
        (S(2), "Exchange Q", "exchange", "curated", True, True),          # conflict: no seed
        (b"\x00\x14" + b"\x77" * 20, "Exchange X", "exchange", "signed", False, True),  # unseen
    ])
    monkey = pytest.MonkeyPatch()
    monkey.setattr(ei, "CHUNK", 2)
    inputs = ei.build(tmp / "n", tmp / "u", tmp / "e", workers=2, log=quiet)
    monkey.undo()
    seeds = ec.load_seeds(tmp / "labels")
    done = ec.cluster(tmp / "e", seeds, log=quiet)
    return chain, tmp, sid, inputs, seeds, done, first


def _reference(chain, sid, n, seeds, upto=None):
    """Transaction by transaction, with a plain union-find: the definition of L1 + guard."""
    parent = list(range(n))
    label = dict(seeds["seed"])

    def find(x):
        while parent[x] != x:
            x = parent[x]
        return x
    for h, _ti, scripts, coinjoin in chain.txs:
        if coinjoin or (upto is not None and h > upto):
            continue
        anchor = sid(scripts[0])
        for s in scripts[1:]:
            a, b = find(anchor), find(sid(s))
            if a == b:
                continue
            la, lb = label.get(a), label.get(b)
            if la and lb and la != lb:
                continue
            parent[max(a, b)] = min(a, b)
            if la or lb:
                label[min(a, b)] = la or lb
    return np.array([find(i) for i in range(n)], dtype=np.uint32)


def _same_partition(a, b) -> bool:
    m, back = {}, {}
    return all(m.setdefault(int(x), int(y)) == int(y) and back.setdefault(int(y), int(x)) == int(x)
               for x, y in zip(a, b, strict=True))


def test_inputs_pair_every_spent_output_with_its_script(built):
    chain, tmp, sid, inputs, _seeds, _done, _n = built
    assert inputs["checks"] == {"inputs per range = exported non-coinbase inputs": True}
    got = {}
    for p in sorted((tmp / "e" / "tx_inputs").glob("*.parquet")):
        t = pq.read_table(p).to_pylist()
        assert t == sorted(t, key=lambda r: (r["spent_height"], r["spent_tx_index"],
                                             r["spent_input_index"]))
        start = int(p.stem.split("_")[0])
        assert all(start <= r["spent_height"] < start + 10 for r in t)
        for r in t:
            got.setdefault((r["spent_height"], r["spent_tx_index"]), []).append(r["script_id"])
    want = {(h, ti): [sid(s) for s in scripts] for h, ti, scripts, _ in chain.txs}
    assert got == want and inputs["inputs"] == sum(len(v) for v in want.values())
    assert not (tmp / "e" / "tx_inputs_work").exists()
    # a second call returns the stored result without touching anything
    assert ei.build(tmp / "n", tmp / "u", tmp / "e", workers=1, log=lambda m: None) == inputs


def test_coinjoin_shape_is_flagged_and_nothing_else(built):
    chain, tmp, _sid, inputs, _seeds, _done, _n = built
    flags = [r for p in sorted((tmp / "e" / "coinjoin_flags").glob("*.parquet"))
             for r in pq.read_table(p).to_pylist()]
    want = [(h, ti) for h, ti, _s, cj in chain.txs if cj]
    assert [(r["height"], r["tx_index"]) for r in flags] == want and len(want) == 1
    assert flags[0] | {"rule": "equal_outputs", "n_in": 3, "n_scripts": 3, "n_out": 4,
                       "n_equal": 3} == flags[0]
    assert inputs["flagged_txs"] == 1






def test_merge_log_replays_to_any_height(built):
    chain, tmp, sid, _inputs, seeds, done, n = built
    final = np.load(tmp / "e" / "entity_map.npy")
    assert _same_partition(ec.replay(tmp / "e", n, N_BLOCKS), final)
    for h in (11, 12, 14, 21, 30):
        assert _same_partition(ec.replay(tmp / "e", n, h), _reference(chain, sid, n, seeds, h))
    merges = sum(pq.ParquetFile(p).metadata.num_rows
                 for p in (tmp / "e" / "entity_merges").glob("*.parquet"))
    assert merges == done["merges"] == n - done["entities"]


def test_union_find_kernel_against_a_plain_one_with_owner_clashes():
    rng = np.random.default_rng(3)
    n = 3000
    owners = {int(i): int(1 + i % 4) for i in rng.choice(n, 40, replace=False)}
    uf = ec.UnionFind(n, owners)
    parent, label = list(range(n)), dict(owners)

    def find(x):
        while parent[x] != x:
            x = parent[x]
        return x
    refused_total = 0
    for _ in range(400):
        a = rng.integers(0, n, 12).astype(np.uint32)
        b = rng.integers(0, n, 12).astype(np.uint32)
        _old, _new, refused = uf.union_edges(a, b)
        refused_total += len(refused)
        for x, y in zip(a.tolist(), b.tolist(), strict=True):
            rx, ry = find(x), find(y)
            lx, ly = label.get(rx), label.get(ry)
            if rx != ry and not (lx and ly and lx != ly):
                parent[max(rx, ry)] = min(rx, ry)
                if lx or ly:
                    label[min(rx, ry)] = lx or ly
    roots = uf.roots()
    # no entity holds two owners, and every script's owner (if any) is its entity's label
    for script, owner in owners.items():
        assert uf.label[roots[script]] == owner
    assert refused_total > 0
    assert int(uf.size[np.unique(roots)].sum()) == n
    # without clashes inside a block the result equals the edge-by-edge reference; with them
    # the order inside a block may differ, so only the invariants above are required
    clean = ec.UnionFind(n)
    plain = list(range(n))
    for _ in range(200):
        a = rng.integers(0, n, 30).astype(np.uint32)
        b = rng.integers(0, n, 30).astype(np.uint32)
        clean.union_edges(a, b)
        for x, y in zip(a.tolist(), b.tolist(), strict=True):
            while plain[x] != x:
                x = plain[x]
            while plain[y] != y:
                y = plain[y]
            plain[max(x, y)] = min(x, y)

    def top(x):
        while plain[x] != x:
            x = plain[x]
        return x
    assert _same_partition(clean.roots(), [top(i) for i in range(n)])


def test_tx_edges_and_holdout_selection(tmp_path):
    tx = np.array([1, 1, 1, 2, 3, 3, 4, 4], dtype=np.int32)
    script = np.array([5, 6, 5, 9, 7, 8, 1, 2], dtype=np.uint32)
    a, b, t = ec.tx_edges(tx, script, np.array([4], dtype=np.int32))
    assert (a.tolist(), b.tolist(), t.tolist()) == ([5, 7], [6, 8], [1, 3])
    assert len(ec.tx_edges(tx[:0], script[:0])[0]) == 0
    scripts = [b"\x00\x14" + i.to_bytes(20, "big") for i in range(400)]
    ids = {hashlib.sha256(s).digest(): i for i, s in enumerate(scripts)}
    _labels(tmp_path, ids, [(s, "OKX", "exchange", "signed", False, False) for s in scripts[:300]]
            + [(s, "Old list", "exchange", "curated", False, True) for s in scripts[300:]])
    seeds = ec.load_seeds(tmp_path)
    held = seeds["held_out"]
    assert 30 < len(held) < 90 and len(held) + len(seeds["seed"]) == 400
    assert all(hashlib.sha256(scripts[i]).digest()[0] < 51 and i < 300 for i in held)
    assert seeds["meta"]["OKX"] == {"type": "exchange", "public_use": False}
    assert ec.load_seeds(tmp_path) == seeds                       # deterministic


def test_wrong_pairing_and_missing_inputs_stop_the_run(built, tmp_path):
    _chain, tmp, _sid, _inputs, _seeds, _done, _n = built
    name = sorted(p.name for p in (tmp / "e" / "output_scripts").glob("*.parquet"))[1]
    bad = tmp_path / "e"
    (bad / "output_scripts").mkdir(parents=True)
    t = pq.read_table(tmp / "e" / "output_scripts" / name)
    pq.write_table(t.slice(1).take(list(range(t.num_rows - 1))), bad / "output_scripts" / name)
    with pytest.raises(ei.InputsError, match="do not pair up"):
        ei._shuffle_chunk(str(tmp / "u"), str(bad), [name], 10, str(tmp_path / "w"))
    shifted = t.set_column(2, "vout", pa.array([v + 1 for v in t.column("vout").to_pylist()],
                                               t.schema.field("vout").type))
    pq.write_table(shifted, bad / "output_scripts" / name)
    with pytest.raises(ei.InputsError, match="do not pair up"):
        ei._shuffle_chunk(str(tmp / "u"), str(bad), [name], 10, str(tmp_path / "w"))








