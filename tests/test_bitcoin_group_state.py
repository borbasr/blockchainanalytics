"""Redesign step R5: wallet group state and classification against a brute force."""
import json
from pathlib import Path

import pytest

from blockchain.bitcoin import group_state as gs
from blockchain.bitcoin import unspendable as un
from blockchain.bitcoin import wallet_groups as wgm
from tests.test_bitcoin_durable_ids import _build, _chain_rows, _pipeline, quiet
from tests.test_bitcoin_entity_cluster import N_BLOCKS, EntityChain
from tests.test_bitcoin_wallet_groups import _expected

np = pytest.importorskip("numpy")
pytest.importorskip("duckdb")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
SQL = (ROOT / "database/migrations/0025_wallet_group_state.sql").read_text(encoding="utf-8")
GAP = 12 * gs.DAY                       # the last 8 blocks are 12 days apart,
TIP = 1_800_000_000                     # the first 32 another 100 days: 10 years in all
EPOCH = [TIP - (N_BLOCKS - 1 - h) * GAP - max(0, 32 - h) * 100 * gs.DAY for h in range(N_BLOCKS)]
PRICE = [0, 0, 0, *[(h * 7919 + 1) * 10**8 + h for h in range(3, N_BLOCKS)]]
PRICE[21] = None                        # a block without a price
PRICE[31] = 212_345_678_901_234         # needs all three limbs
CUT30, CUT90 = N_BLOCKS - 3, N_BLOCKS - 8


def _prices(path, upto=N_BLOCKS):
    pq.write_table(pa.table({"height": pa.array(range(upto), pa.int32()),
                             "epoch": pa.array(EPOCH[:upto], pa.int64()),
                             "price_e8": pa.array(PRICE[:upto], pa.int64())}), path)
    return path


def _naming(path, rows, height=N_BLOCKS - 1):
    path.mkdir(parents=True)
    (path / "_done.json").write_text(json.dumps(
        {"height": height, "built_at": "2026-12-05T09:07:02Z"}), encoding="utf-8")
    pq.write_table(pa.table({
        "label_scope": [r[0] for r in rows], "wallet_group": pa.array([r[1] for r in rows],
                                                                      pa.int64()),
        "entity_name": pa.array([r[2] for r in rows], pa.string()),
        "cluster": [r[3] for r in rows]}), path / "group_entities.parquet")
    return path


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    tmp = _pipeline(tmp_path_factory.mktemp("state"), EntityChain(), N_BLOCKS)
    _build(tmp)
    ids, blocks = _chain_rows(tmp)
    wgm.WalletGroups(tmp / "d", quiet).advance()
    find = _expected(EntityChain(), ids)
    un.build(tmp / "d", tmp / "u", log=quiet)
    return tmp, ids, blocks, find


def _dead(tmp, ids):
    """(height, tx, vout) of the listed unspendable outputs, and the OP_RETURN script ids."""
    cp = json.loads((tmp / "d" / "_checkpoint.json").read_text(encoding="utf-8"))
    mask = un.load(tmp / "d", cp["height"], cp["scripts"])
    listed = {(o["height"], o["tx_index"], o["n"]) for o in mask.outputs}
    wide = {i for i in ids.values() if mask.bits[i >> 3] >> (i & 7) & 1}
    return listed, wide, mask.done


def _brute(blocks, find, ids, dead=(frozenset(), frozenset())):
    g = {}

    def st(x):
        return g.setdefault(x, {"bal": 0, "utxos": 0, "cost": 0, "unpriced": 0, "last_in": None,
                                "last_out": None, "first": None, "r30": 0, "s30": 0, "r90": 0,
                                "s90": 0, "spend30": None, "before": None})

    for h, (ins, outs) in sorted(blocks.items()):
        net = {}
        for t, _v, s, sats in sorted(outs):
            if (h, t, _v) in dead[0] or ids[s] in dead[1]:
                continue
            x = st(find(ids[s]))
            x["bal"] += sats
            x["utxos"] += 1
            x["last_in"] = h
            if PRICE[h] is None:
                x["unpriced"] += sats
            else:
                x["cost"] += sats * PRICE[h]
            net[(t, find(ids[s]))] = net.get((t, find(ids[s])), 0) + sats
        for t, _n, s, sats, made in ins:
            x = st(find(ids[s]))
            x["bal"] -= sats
            x["utxos"] -= 1
            if h >= CUT30 and x["spend30"] is None:
                x["spend30"], x["before"] = h, x["last_out"]
            x["last_out"] = h
            if PRICE[made] is None:
                x["unpriced"] -= sats
            else:
                x["cost"] -= sats * PRICE[made]
            net[(t, find(ids[s]))] = net.get((t, find(ids[s])), 0) - sats
        for (_t, grp), n in net.items():
            x = st(grp)
            for cut, r, s in ((CUT90, "r90", "s90"), (CUT30, "r30", "s30")):
                if h >= cut:
                    x[r] += max(n, 0)
                    x[s] += max(-n, 0)
    return g


def _first_heights(blocks, ids):
    """The block in which each script id first appeared."""
    out = {}
    for h, (_ins, outs) in sorted(blocks.items()):
        for _t, _v, s, _sats in outs:
            out.setdefault(ids[s], h)
    return out


def _band(age_days_limits, age):
    for i, d in enumerate(age_days_limits):
        if age <= d * gs.DAY:
            return i
    return len(age_days_limits)


def _build_state(world, name, naming=None, **kw):
    tmp = world[0]
    lines = []
    out = tmp / "d" / "group_state" / name
    done = gs.build(tmp / "d", _prices(tmp / "prices.parquet"), out, naming=naming,
                    publish_min_sats=kw.pop("publish_min_sats", 1), log=lines.append, **kw)
    return out, done, lines






def test_only_groups_from_the_threshold_are_published(world):
    tmp, ids, blocks, find = world
    want = {k: v["bal"] for k, v in _brute(blocks, find, ids, _dead(tmp, ids)[:2]).items()
            if v["bal"] > 0}
    limit = sorted(want.values())[len(want) // 2]
    out, done, _ = _build_state(world, "limit", publish_min_sats=limit)
    got = pq.read_table(out / "state.parquet").column("wallet_group").to_pylist()
    assert got == sorted(k for k, v in want.items() if v >= limit)
    assert done["groups_with_coins"] == len(want) > done["published_groups"] == len(got)




def test_the_follower_blocks_continue_the_base_prices(tmp_path):
    base = _prices(tmp_path / "base.parquet", N_BLOCKS - 6)
    (tmp_path / "live" / "tail").mkdir(parents=True)
    hs = list(range(N_BLOCKS - 8, N_BLOCKS))
    pq.write_table(pa.table({"height": pa.array(hs, pa.int32()),
                             "epoch": pa.array([EPOCH[h] for h in hs], pa.int64()),
                             "price_e8": pa.array([PRICE[h] for h in hs], pa.int64())}),
                   tmp_path / "live" / "tail" / "blocks.parquet")
    epoch, price = gs.block_table(base, tmp_path / "live", N_BLOCKS - 1)
    assert epoch.tolist() == EPOCH and price.tolist() == [-1 if p is None else p for p in PRICE]
    with pytest.raises(gs.StateError):
        gs.block_table(base, None, N_BLOCKS - 1)
    assert len(gs.block_table(base, None, 10)[0]) == 11


def test_band_boundaries():
    epoch = np.array([0, 10 * 365 * gs.DAY + 5], dtype=np.int64)
    tip = int(epoch[-1])
    ages = [0, 30 * gs.DAY, 30 * gs.DAY + 1, 155 * gs.DAY, 155 * gs.DAY + 1, 365 * gs.DAY,
            365 * gs.DAY + 1, 730 * gs.DAY + 1, 1095 * gs.DAY + 1, 1825 * gs.DAY + 1,
            2555 * gs.DAY + 1, 3650 * gs.DAY, 3650 * gs.DAY + 1]
    ep = np.array([tip - a for a in ages] + [tip], dtype=np.int64)
    got = gs.activity_band(np.arange(0, len(ages) + 1, dtype=np.uint32), ep)
    assert [gs.ACTIVITY[i] for i in got] == [
        "never_spent", "le_30d", "le_30d", "30d_155d", "30d_155d", "155d_1y", "155d_1y",
        "1y_2y", "2y_3y", "3y_5y", "5y_7y", "7y_10y", "7y_10y", "gt_10y"][:len(got)]
    sizes = gs.size_band(np.array([1, 99_999, 100_000, 999_999, 1_000_000, 10**8 - 1, 10**8,
                                   10**13 - 1, 10**13, 2 * 10**15], dtype=np.int64))
    assert [gs.SIZE[i] for i in sizes] == ["lt_0.001", "lt_0.001", "0.001_0.01", "0.001_0.01",
                                           "0.01_0.1", "0.1_1", "1_10", "10k_100k", "ge_100k",
                                           "ge_100k"]
    m = gs.DIRECTION_MIN_SATS
    recv = np.array([0, 546, m - 1, m, 0, 100 * m, 100 * m, 89 * m, 100 * m, m - 1],
                    dtype=np.int64)
    sent = np.array([0, 0, m - 1, 0, m, 90 * m, 89 * m, 100 * m, 100 * m, m], dtype=np.int64)
    assert [gs.DIRECTION[i] for i in gs.direction(recv, sent)] == [
        "idle", "idle", "idle", "accumulating", "distributing", "pass_through", "accumulating",
        "distributing", "pass_through", "pass_through"]
    assert gs.DIRECTION[gs.direction(recv[1:2], sent[1:2], min_sats=0)[0]] == "accumulating"
    year = 365 * gs.DAY
    ep = np.array([0, year - 1, year, 5 * year, 6 * year], dtype=np.int64)
    r = gs.reactivated(np.array([1, 2, 3, 4, 4]), np.array([0, 0, 0, 0, 4]),
                       np.array([0, 0, 0, 0, 0]), ep)
    assert [gs.REACTIVATED[i] for i in r] == [None, "1y", "5y", "5y", "1y"]




class Cur:
    """A cursor that keeps what the loader sends (runs: version -> content hash)."""

    def __init__(self, runs=None):
        self.runs, self.sql, self.cohorts, self.copied = dict(runs or {}), [], [], []
        self._next = None

    def execute(self, sql, params=()):
        self.sql.append(sql)
        if "ORDER BY version_at DESC LIMIT 1" in sql:
            self._next = max(self.runs.items()) if self.runs else None
        elif sql.startswith("SELECT 1"):
            self._next = (1,) if params[0] in self.runs else None
        elif sql.startswith("INSERT INTO analytics.btc_group_state_runs"):
            self.runs[params[0]], self.run_row = params[1], params

    def executemany(self, sql, rows):
        self.sql.append(sql)
        self.cohorts += rows

    def fetchone(self):
        return self._next

    def copy(self, sql):
        self.sql.append(sql)
        cur = self

        class Copy:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def write_row(self, row):
                cur.copied.append(row)

        return Copy()














def test_the_state_needs_the_unspendable_file(world, tmp_path):
    import shutil

    tmp = world[0]
    copy = tmp_path / "d"
    copy.mkdir()
    for item in (tmp / "d").iterdir():
        if item.name not in ("unspendable", "group_state", "tx_io", "tx_io_tip"):
            (shutil.copytree if item.is_dir() else shutil.copy)(item, copy / item.name)
    with pytest.raises(un.UnspendableError, match="run scripts.bitcoin_entity_series"):
        gs.build(copy, _prices(tmp_path / "p.parquet"), copy / "group_state" / "x", log=quiet)
