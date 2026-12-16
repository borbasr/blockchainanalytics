"""Redesign step R3: wallet groups on disk, the merge log, restart and the acceptance compare."""
import hashlib
import json
import shutil

import pytest

from blockchain.bitcoin import durable_ids as di
from blockchain.bitcoin import entity_cluster as ec
from blockchain.bitcoin import wallet_groups as wgm
from tests.test_bitcoin_durable_ids import _build, _chain_rows, _pipeline, quiet
from tests.test_bitcoin_entity_cluster import N_BLOCKS, EntityChain, S

np = pytest.importorskip("numpy")
pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

NO_NAMES = {"owners": [None], "meta": {}, "seed": {}, "held_out": {}}


def _expected(chain, ids, upto=N_BLOCKS - 1):
    """Brute force: the lowest id of the group of every script known after block `upto`."""
    first = {}
    for sha, i in ids.items():
        first[i] = sha
    group = {}

    def find(x):
        while group.setdefault(x, x) != x:
            x = group[x]
        return x

    for height, _, scripts, coinjoin in chain.txs:
        if height > upto or coinjoin:
            continue
        roots = {find(ids[hashlib.sha256(s).digest()]) for s in scripts}
        for r in roots:
            group[r] = min(roots)
    return find


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    tmp = _pipeline(tmp_path_factory.mktemp("groups"), EntityChain(), N_BLOCKS)
    _build(tmp)
    ids, blocks = _chain_rows(tmp)
    wg = wgm.WalletGroups(tmp / "d", quiet)
    cp = wg.advance()
    return tmp, ids, blocks, wg, cp


def _log(durable):
    files = sorted((durable / "wallet_groups" / "merge_log").glob("*.parquet"))
    return np.concatenate([wgm._read_log(f) for f in files])




def test_membership_at_a_past_height_comes_from_the_log(world):
    tmp, ids, _, _, _ = world
    chain = EntityChain()
    d = di.Durable(tmp / "d")
    for height in (0, 12, 13, 22, 23, 30, N_BLOCKS - 1):
        find = _expected(chain, ids, height)
        got = wgm.parent_at(tmp / "d", height)
        assert len(got) == int(d.first_id[height + 1])
        assert got.tolist() == [find(i) for i in range(len(got))], height
    with pytest.raises(wgm.GroupError):
        wgm.parent_at(tmp / "d", N_BLOCKS)


def _same(a, b):
    for sub in ("merge_log", "merge_log_tip"):
        fa = sorted(p.name for p in (a / "wallet_groups" / sub).glob("*"))
        assert fa == sorted(p.name for p in (b / "wallet_groups" / sub).glob("*"))
        for f in fa:
            assert (a / "wallet_groups" / sub / f).read_bytes() == \
                   (b / "wallet_groups" / sub / f).read_bytes(), f
    ca, cb = (json.loads((x / "wallet_groups" / "_checkpoint.json").read_text()) for x in (a, b))
    assert {k: v for k, v in ca.items() if k != "updated_at"} == \
           {k: v for k, v in cb.items() if k != "updated_at"}
    ra, rb = (wgm.WalletGroups(x, quiet).roots().tolist() for x in (a, b))
    assert ra == rb


def test_block_by_block_and_a_restart_give_the_same_files(world, tmp_path_factory):
    tmp, _, blocks, _, _ = world
    part = _pipeline(tmp_path_factory.mktemp("groups_part"), EntityChain(), 30)
    _build(part)
    chain = EntityChain()
    wgm.WalletGroups(part / "d", quiet).advance(max_ranges=2)        # stops at block 19
    assert wgm.WalletGroups(part / "d", quiet).height == 19
    d = di.Durable(part / "d")
    for h in range(30, N_BLOCKS):
        d.append(h, chain.block_hash(h), chain.block_hash(h - 1), *blocks[h])
        if h == 33:
            shutil.copytree(part / "d", part / "at33")
        if h in (31, 32, 35):
            continue                                               # several blocks in one step
        wg = wgm.WalletGroups(part / "d", quiet)
        wg.advance()
        if h == 33:                                                # the tip is inside a range
            assert wg.height == 33
            assert len(list((part / "d" / "wallet_groups" / "merge_log_tip").glob("*"))) == 4
            assert wgm.parent_at(part / "d", 33).tolist() == wg.roots().tolist()
    _same(tmp / "d", part / "d")
    # an interrupted step: the array was changed and a log written, the checkpoint not
    crashed = part / "at33"
    wg = wgm.WalletGroups(crashed, quiet)
    wg.advance()                                                   # to block 33
    more = di.Durable(crashed)
    for h in range(34, N_BLOCKS):
        more.append(h, chain.block_hash(h), chain.block_hash(h - 1), *blocks[h])
    wg = wgm.WalletGroups(crashed, quiet)
    keep = (crashed / "wallet_groups" / "_checkpoint.json").read_text()
    shutil.copytree(crashed / "wallet_groups" / "merge_log_tip", part / "tip33")
    wg.advance()
    (crashed / "wallet_groups" / "_checkpoint.json").write_text(keep)
    (crashed / "wallet_groups" / "_dirty").touch()
    for f in (part / "tip33").glob("*.parquet"):                   # deleted after the checkpoint
        shutil.copy(f, crashed / "wallet_groups" / "merge_log_tip" / f.name)
    again = wgm.WalletGroups(crashed, quiet)
    assert again.height == 33
    assert not (crashed / "wallet_groups" / "merge_log" / "0000030_0000040.parquet").exists()
    assert not (crashed / "wallet_groups" / "_dirty").exists()
    again.advance()
    assert again.roots().tolist() == wgm.WalletGroups(tmp / "d", quiet).roots().tolist()
    assert again.cp["merges"] == json.loads(
        (tmp / "d" / "wallet_groups" / "_checkpoint.json").read_text())["merges"]


def _old_ids(tmp, ids):
    perm = np.load(tmp / "d" / "new_of_old.npy")
    old_of_new = np.argsort(perm)
    return lambda i: int(old_of_new[ids[hashlib.sha256(S(i)).digest()]])


def test_compare_with_the_old_clustering(world):
    tmp, ids, _, _, _ = world
    ec.cluster(tmp / "e", NO_NAMES, out=tmp / "e" / "plain", log=quiet)
    result = wgm.compare(tmp / "d", tmp / "e" / "plain", quiet)
    assert all(result["checks"].values()) and result["groups_fewer_than_old"] == 0
    assert result["old_groups"] == result["new_groups"]
    # the old run with its owner guard: block 15 spends the coins of two different owners
    old = _old_ids(tmp, ids)
    seeds = {"owners": [None, "X", "Y"], "seed": {old(7): 1, old(8): 2}, "held_out": {},
             "meta": {n: {"type": "exchange", "public_use": True} for n in ("X", "Y")}}
    done = ec.cluster(tmp / "e", seeds, out=tmp / "e" / "guarded", log=quiet)
    assert done["refused_merges"] >= 1
    result = wgm.compare(tmp / "d", tmp / "e" / "guarded", quiet)
    assert all(result["checks"].values())
    assert 1 <= result["groups_fewer_than_old"] <= done["refused_merges"]
    # a run that is not the same partition is reported
    bad = tmp / "e" / "bad"
    shutil.copytree(tmp / "e" / "plain", bad)
    m = np.load(bad / "entity_map.npy")
    a, b = old(100), old(101)                # two outputs of one transaction: other groups
    assert m[a] != m[b]
    m[m == m[a]] = m[b]
    np.save(bad / "entity_map.npy", m)
    result = wgm.compare(tmp / "d", bad, quiet)
    assert not result["checks"]["no old group is split"]


def test_the_coinjoin_filter_matches_the_rule():
    key = np.array([1, 1, 1, 2, 2, 3] + [4] * 50, dtype=np.int64)
    script = np.array([10, 11, 12, 10, 10, 13] + list(range(100, 150)), dtype=np.uint32)
    out_key = np.array([1] * 4 + [2] * 3 + [3] * 3 + [4] * 50 + [9], dtype=np.int64)
    sats = np.array([5, 5, 5, 9] + [5, 5, 5] + [5, 5, 5] + list(range(50)) + [1], dtype=np.int64)
    # 1: three equal outputs, three input scripts; 2 and 3: too few input scripts;
    # 4: fifty inputs and fifty outputs; 9: a coinbase (no inputs)
    assert wgm.coinjoin_keys(key, script, out_key, sats).tolist() == [1, 4]
