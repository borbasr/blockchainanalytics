"""Redesign step R2: durable script ids, the full-hash index and tx_io on a test chain."""
import hashlib
import shutil

import pytest

from blockchain.bitcoin import durable_ids as di
from blockchain.bitcoin import entity_inputs as ei
from blockchain.bitcoin import parquet_export as pe
from blockchain.bitcoin import script_ids as si
from blockchain.bitcoin import utxo
from tests.test_bitcoin_entity_cluster import N_BLOCKS, EntityChain

pytest.importorskip("duckdb")
np = pytest.importorskip("numpy")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402

quiet = lambda m: None  # noqa: E731
DATA = ("script_sha.bin", "height_first_id.u32", "new_of_old.npy")


def _pipeline(tmp, chain, n_blocks):
    """Export, UTXO run, scripts dataset, id run and inputs for the first n_blocks."""
    from blockchain.bitcoin.scripts_dataset import build as build_scripts

    for a in range(0, n_blocks, 10):
        pe.export_range(chain, tmp / "n", a, a + 10)
    utxo.build(tmp / "n", tmp / "u", buckets=16, chunk_ranges=2, bucket_group=4, era_ranges=2,
               memory_limit="1GB", threads=2, log=quiet)
    build_scripts(tmp / "n", tmp / "s", buckets=16, chunk_ranges=1, memory_limit="1GB",
                  threads=2, workers=1, log=quiet)
    si.build(tmp / "n", tmp / "s", tmp / "e", workers=1, log=quiet)
    ei.build(tmp / "n", tmp / "u", tmp / "e", workers=1, log=quiet)
    return tmp


def _build(tmp, name="d"):
    return di.build(tmp / "n", tmp / "s", tmp / "u", tmp / "e", tmp / name, workers=1, log=quiet)


def _chain_rows(tmp):
    """Brute force: (outputs, inputs) per height with ids by first appearance."""
    outs = pa.concat_tables([pq.read_table(f) for f in sorted((tmp / "n" / "outputs").glob(
        "*.parquet"))]).sort_by([("height", "ascending"), ("tx_index", "ascending"),
                                 ("vout", "ascending")]).to_pylist()
    ids, of_output = {}, {}
    for r in outs:
        sha = hashlib.sha256(r["script_pubkey"]).digest()
        ids.setdefault(sha, len(ids))
        of_output[(r["height"], r["tx_index"], r["vout"])] = (sha, r["value_sats"])
    life = pa.concat_tables([pq.read_table(f) for f in sorted(
        (tmp / "u" / "utxo_lifecycle").glob("*.parquet"))]).to_pylist()
    blocks = {}
    for (h, t, v), (sha, sats) in of_output.items():
        blocks.setdefault(h, ([], []))[1].append((t, v, sha, sats))
    for r in life:
        if r["spent_height"] is not None:
            sha, sats = of_output[(r["created_height"], r["tx_index"], r["vout"])]
            blocks[r["spent_height"]][0].append(
                (r["spent_tx_index"], r["spent_input_index"], sha, sats, r["created_height"]))
    return ids, blocks


def _tx_io(durable):
    files = sorted((durable / "tx_io").glob("*.parquet"))
    return pa.concat_tables([pq.read_table(f) for f in files]).to_pylist()


@pytest.fixture(scope="module")
def full(tmp_path_factory):
    tmp = _pipeline(tmp_path_factory.mktemp("durable"), EntityChain(), N_BLOCKS)
    done = _build(tmp)
    ids, blocks = _chain_rows(tmp)
    return tmp, done, ids, blocks




def test_a_second_build_gives_the_same_bytes(full):
    tmp, done, _, _ = full
    again = _build(tmp, "d2")
    assert {k: v for k, v in again.items() if "seconds" not in k and k != "finished_at"} == \
           {k: v for k, v in done.items() if "seconds" not in k and k != "finished_at"}
    files = [*DATA, *(f"tx_io/{p.name}" for p in (tmp / "d" / "tx_io").glob("*.parquet")),
             f"script_index/base-{done['scripts']}/prefix.npy",
             f"script_index/base-{done['scripts']}/ids.npy"]
    assert len(files) == 9
    for f in files:
        assert (tmp / "d" / f).read_bytes() == (tmp / "d2" / f).read_bytes(), f
    with pytest.raises(di.DurableError, match="built once"):
        _build(tmp)


def test_a_forged_prefix_is_not_mistaken_for_the_known_script(full):
    tmp, _, ids, _ = full
    d = di.Durable(tmp / "d")
    known = list(ids)
    forged = known[5][:8] + b"\x00" * 24
    m = np.frombuffer(known[5] + forged + known[40], dtype=np.uint8).reshape(-1, 32)
    assert d.index.lookup(m).tolist() == [5, -1, 40]


@pytest.fixture(scope="module")
def grown(full, tmp_path_factory):
    """The history built to block 29, then blocks 30..39 appended one by one."""
    tmp, _, ids, blocks = full
    part = _pipeline(tmp_path_factory.mktemp("durable_part"), EntityChain(), 30)
    _build(part)
    shutil.copytree(part / "d", part / "at30")
    d = di.Durable(part / "d", range_size=10)
    chain = EntityChain()
    for h in range(30, N_BLOCKS):
        d.append(h, chain.block_hash(h), chain.block_hash(h - 1), *blocks[h])
    return tmp, part, chain, blocks, ids




def test_a_restart_drops_what_was_written_after_the_checkpoint(grown, monkeypatch):
    tmp, part, chain, blocks, _ = grown
    work = part / "restart"
    shutil.copytree(part / "at30", work)
    d = di.Durable(work)
    for h in range(30, 34):
        d.append(h, chain.block_hash(h), chain.block_hash(h - 1), *blocks[h])

    def crash(path, data):
        raise OSError("power cut before the checkpoint")

    with monkeypatch.context() as mp:                # block 34: data written, checkpoint not
        mp.setattr(di, "_write_json", crash)
        with pytest.raises(OSError):
            d.append(34, chain.block_hash(34), chain.block_hash(33), *blocks[34])
    assert (work / "tx_io_tip" / "0000034.parquet").exists()
    d = di.Durable(work)
    assert d.height == 33 and not (work / "tx_io_tip" / "0000034.parquet").exists()
    assert (work / "script_sha.bin").stat().st_size == 32 * d.scripts
    with pytest.raises(di.DurableError, match="does not follow"):
        d.append(35, chain.block_hash(35), chain.block_hash(34), *blocks[35])
    with pytest.raises(di.DurableError, match="reorganisation"):
        d.append(34, chain.block_hash(34), "00" * 32, *blocks[34])
    for h in range(34, N_BLOCKS):
        if h == N_BLOCKS - 1:                        # the range file exists, the checkpoint not
            with monkeypatch.context() as mp:
                mp.setattr(di, "_write_json", crash)
                with pytest.raises(OSError):
                    d.append(h, chain.block_hash(h), chain.block_hash(h - 1), *blocks[h])
            assert (work / "tx_io" / "0000030_0000040.parquet").exists()
            d = di.Durable(work)
            assert not (work / "tx_io" / "0000030_0000040.parquet").exists()
        d.append(h, chain.block_hash(h), chain.block_hash(h - 1), *blocks[h])
    for f in (*DATA[:2], "tx_io/0000030_0000040.parquet"):
        assert (tmp / "d" / f).read_bytes() == (work / f).read_bytes(), f


def test_an_unknown_input_script_stops_the_block(grown):
    _, part, chain, blocks, _ = grown
    work = part / "unknown"
    shutil.copytree(part / "at30", work)
    d = di.Durable(work)
    ins, outs = blocks[30]
    bad = [(1, 0, b"\x11" * 32, 5, 3), *ins]
    with pytest.raises(di.DurableError, match="unknown script"):
        d.append(30, chain.block_hash(30), chain.block_hash(29), bad, outs)
    assert di.Durable(work).height == 29


def test_scripts_sharing_a_prefix_get_their_own_ids(grown):
    _, part, chain, blocks, ids = grown
    work = part / "collision"
    shutil.copytree(part / "at30", work)
    d = di.Durable(work)
    known = list(ids)[5]
    twin, twin2 = known[:8] + b"\x01" * 24, known[:8] + b"\x02" * 24
    ins, outs = blocks[30]
    n = d.scripts
    got = d.append(30, chain.block_hash(30), chain.block_hash(29), ins,
                   [*outs, (0, 90, twin, 7), (0, 91, twin2, 8), (0, 92, twin, 9)])
    assert got["new_scripts"] == len({o[2] for o in outs} - set(list(ids)[:n])) + 2
    m = np.frombuffer(known + twin + twin2, dtype=np.uint8).reshape(-1, 32)
    for index in (d.index, di.Durable(work).index):          # in memory and after a restart
        a, b, c = index.lookup(m).tolist()
        assert a == 5 and b >= n and c == b + 1
    di.fold(work)
    assert di.Durable(work).index.lookup(m).tolist() == [a, b, c]
