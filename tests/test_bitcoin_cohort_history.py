"""Redesign step R6b-3: the daily history of the wallet group cohorts against a brute force."""
import json
import shutil
from datetime import UTC, datetime
from pathlib import Path

import pytest

from blockchain.bitcoin import cohort_history as ch
from blockchain.bitcoin import group_state as gs
from blockchain.bitcoin import unspendable as un
from blockchain.bitcoin import wallet_groups as wgm
from tests.test_bitcoin_durable_ids import _build, _chain_rows, _pipeline, quiet
from tests.test_bitcoin_entity_cluster import N_BLOCKS, EntityChain
from tests.test_bitcoin_group_state import _dead, _naming
from tests.test_bitcoin_wallet_groups import _expected

np = pytest.importorskip("numpy")
pa = pytest.importorskip("pyarrow")
import pyarrow.parquet as pq  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
DAY = gs.DAY
TIP = 1_800_000_000                     # the first 32 blocks 120 days apart: over 10 years
EPOCH = [TIP - (N_BLOCKS - 1 - h) * 12 * DAY - max(0, 32 - h) * 120 * DAY
         for h in range(N_BLOCKS)]
EPOCH[20] = EPOCH[18] - DAY             # a block whose time steps back behind two blocks
PRICE = [0, 0, 0, *[(h * 7919 + 1) * 10**8 + h for h in range(3, N_BLOCKS)]]
PRICE[31] = 212_345_678_901_234         # needs all three limbs
SEEN = [max(e // DAY for e in EPOCH[:h + 1]) for h in range(N_BLOCKS)]
DAY0, TIP_DAY = SEEN[0], SEEN[-1]
EVER = 3 * 10**8


def _prices(path, price=PRICE):
    pq.write_table(pa.table({"height": pa.array(range(N_BLOCKS), pa.int32()),
                             "epoch": pa.array(EPOCH, pa.int64()),
                             "price_e8": pa.array(price, pa.int64())}), path)
    return path


def _replay(tmp, ids, blocks, find):
    """Yields (day, {group: [balance, cost, last spend day or None]}) for every day from the
    first block's to the tip's, the state being that after the last block seen by its end."""
    listed, wide, _ = _dead(tmp, ids)
    g, h = {}, 0
    for day in range(DAY0, TIP_DAY + 1):
        while h < N_BLOCKS and SEEN[h] <= day:
            ins, outs = blocks.get(h, ((), ()))
            for t, v, s, sats in outs:
                if (h, t, v) in listed or ids[s] in wide:
                    continue
                x = g.setdefault(find(ids[s]), [0, 0, None])
                x[0] += sats
                x[1] += sats * PRICE[h]
            for _t, _n, s, sats, made in ins:
                x = g.setdefault(find(ids[s]), [0, 0, None])
                x[0] -= sats
                x[1] -= sats * PRICE[made]
                x[2] = SEEN[h]
            h += 1
        yield day, g


def _bands(balance, age):
    size = sum(balance >= 10**k for k in range(5, 14))
    if age is None:
        return gs.SIZE[size], "never_spent"
    limits = [30, 155, 365, 730, 1095, 1825, 2555, 3650]
    return gs.SIZE[size], gs.ACTIVITY[next((i for i, d in enumerate(limits) if age <= d), 8)]


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    tmp = _pipeline(tmp_path_factory.mktemp("cohorts"), EntityChain(), N_BLOCKS)
    _build(tmp)
    ids, blocks = _chain_rows(tmp)
    wgm.WalletGroups(tmp / "d", quiet).advance()
    find = _expected(EntityChain(), ids)
    un.build(tmp / "d", tmp / "u", log=quiet)
    d = tmp / "d"
    *_, (_, tip) = _replay(tmp, ids, blocks, find)
    big = sorted((k for k, v in tip.items() if v[0] > 0), key=lambda k: -tip[k][0])[:3]
    kinds = {"all": {big[0]: "exchange", big[1]: "government", big[2]: "mixed"},
             "public": {big[0]: "exchange"}}
    naming = _naming(d / "naming" / "n1", [("all", big[0], "Alpha", "exchange"),
                                           ("public", big[0], "Alpha", "exchange"),
                                           ("all", big[1], "Gov", "government"),
                                           ("all", big[2], None, "mixed")])
    prices = _prices(tmp / "prices.parquet")
    state = d / "group_state" / "s1"
    gs.build(d, prices, state, naming=naming, publish_min_sats=1, log=quiet)
    lines = []
    out = d / "cohort_history" / "base"
    done = ch.build(d, naming, state, prices, out, ever_min_sats=EVER, log=lines.append)
    return tmp, ids, blocks, find, kinds, naming, state, out, done, lines


def _rows(run):
    return {(int(r["bucket_start"].timestamp()) // DAY, r["label_scope"], r["type"],
             r["size_band"], r["activity_band"]):
            (r["wallet_groups"], r["balance_sats"], int(r["cost_e16"]))
            for r in pq.read_table(run / "cohorts_1d.parquet").to_pylist()}


def test_every_day_equals_the_brute_force(world):
    tmp, ids, blocks, find, kinds, naming, state, out, done, lines = world
    want, ever, tip = {}, set(), None
    for day, groups in _replay(tmp, ids, blocks, find):
        ever |= {k for k, v in groups.items() if v[0] >= EVER}
        tip = groups
        if day == TIP_DAY:
            break                                           # the tip day is not final
        for k, (balance, cost, last) in groups.items():
            assert balance >= 0
            if not balance:
                continue
            size, act = _bands(balance, None if last is None else day - last)
            for scope in gs.SCOPES:
                c = want.setdefault((day, scope, kinds[scope].get(k, "unidentified"), size, act),
                                    [0, 0, 0])
                c[0] += 1
                c[1] += balance
                c[2] += cost
    got = _rows(out)
    assert got == {k: tuple(v) for k, v in want.items()}
    assert done["rows"] == len(got) > 2000
    assert done["rows_per_scope"]["all"] > done["rows_per_scope"]["public"] > 0
    days = {k[0] for k in got}
    assert done["days"] == TIP_DAY - DAY0 and max(days) == TIP_DAY - 1
    assert len(days) > 50 * N_BLOCKS                       # a row for days without a block too
    assert done["final_day_before"] == datetime.fromtimestamp(
        TIP_DAY * DAY, UTC).strftime("%Y-%m-%d")
    assert done["blocks_dated_before_a_seen_day"] == 1     # block 20
    assert done["groups_ever_at_or_above"] == len(ever) > done["groups_now_at_or_above"] == sum(
        1 for v in tip.values() if v[0] >= EVER) > 0
    held = [v for v in tip.values() if v[0] > 0]
    assert done["groups_with_coins"] == len(held)
    assert done["supply_sats"] == sum(v[0] for v in held)
    assert int(done["cost_e16"]) == sum(v[1] for v in held)
    assert done["method_version"] == "group-cohorts-1d/1" and done["cost_checks"] > 5
    assert all(v is True for v in done["checks"].values())
    assert {k[2] for k in got if k[1] == "all"} == {"unidentified", "exchange", "government",
                                                    "mixed"}
    assert {k[2] for k in got if k[1] == "public"} == {"unidentified", "exchange"}
    bands = {k[4] for k in got}                             # the oldest bands: see the
    assert {"le_30d", "30d_155d", "155d_1y", "1y_2y", "3y_5y", "never_spent"} <= bands  # ranges
    assert any("held >= 3 BTC" in line for line in lines)
    assert not (out.parent / "base.tmp").exists()
    assert sorted(p.name for p in out.iterdir()) == ["_done.json", "cohorts_1d.parquet"]


def test_a_group_ages_without_moving_and_the_step_back_is_a_real_chain_state(world):
    tmp, ids, blocks, find, _, _, _, out, _, _ = world
    got = _rows(out)

    def split(day):
        return {(k[2], k[3], k[4]): v for k, v in got.items() if k[0] == day and k[1] == "all"}

    quiet_days = [d for d in range(DAY0 + 1, TIP_DAY) if d not in SEEN and d - 1 not in SEEN]
    moved = [d for d in quiet_days if split(d) != split(d - 1)]
    assert moved                                            # bands change on days with no block
    for d in moved:
        a, b = split(d - 1), split(d)
        assert sum(v[1] for v in a.values()) == sum(v[1] for v in b.values())
        assert sum(v[2] for v in a.values()) == sum(v[2] for v in b.values())
        assert sum(v[0] for v in a.values()) == sum(v[0] for v in b.values())
    # block 20 is dated two blocks back: it counts on the day it was mined after (block 19's),
    # not on its own day
    own, seen = EPOCH[20] // DAY, SEEN[20]
    assert own < SEEN[18] <= SEEN[19] == seen
    states = {}
    for day, groups in _replay(tmp, ids, blocks, find):
        states[day] = sum(v[0] for v in groups.values())
        if day == seen:
            break
    assert sum(v[1] for v in split(own).values()) == states[own]
    assert sum(v[1] for v in split(seen).values()) == states[seen]


def test_band_ranges_partition_the_last_spend_days():
    for d in (1, 2, 30, 31, 32, 155, 156, 366, 3650, 3651, 3652, 6000):
        ranges = ch.band_ranges(d)
        assert ranges[-1] == (0, 1)
        covered = []
        for band, (lo, hi) in enumerate(ranges[:-1]):
            for slot in range(lo, hi):
                assert _bands(1, d - slot)[1] == gs.ACTIVITY[band]
                covered.append(slot)
        assert sorted(covered) == list(range(1, d + 1))
    assert ch.seen_days(np.array(EPOCH)).tolist() == SEEN


def _copy(run, name, edit):
    target = run.parent / name
    if target.exists():
        shutil.rmtree(target)
    shutil.copytree(run, target)
    d = json.loads((target / "_done.json").read_text())
    edit(d, target)
    (target / "_done.json").write_text(json.dumps(d))
    return target


def test_refusals(world):
    tmp, _, _, _, _, naming, state, out, _, _ = world
    d, prices = tmp / "d", tmp / "prices.parquet"
    new = d / "cohort_history" / "refused"
    with pytest.raises(ch.CohortError, match="never overwritten"):
        ch.build(d, naming, state, prices, out, log=quiet)
    old = _copy(state, "old_method", lambda s, _p: s.update(method_version="wallet-group-state/1"))
    with pytest.raises(ch.CohortError, match="wallet-group-state/2 is needed"):
        ch.build(d, naming, old, prices, new, log=quiet)
    low = _copy(state, "low", lambda s, _p: s.update(height=s["height"] - 1))
    with pytest.raises(ch.CohortError, match="build a new state run first"):
        ch.build(d, naming, low, prices, new, log=quiet)
    other = _copy(state, "other", lambda s, _p: s.update(naming="n0"))
    with pytest.raises(ch.CohortError, match="was built with the naming run n0"):
        ch.build(d, naming, other, prices, new, log=quiet)
    gap = [*PRICE]
    gap[21] = None
    with pytest.raises(ch.CohortError, match=r"1 block\(s\) without a price"):
        ch.build(d, naming, state, _prices(tmp / "gap.parquet", gap), new, log=quiet)
    total = _copy(state, "total", lambda s, _p: s.update(supply_sats=s["supply_sats"] + 1))
    with pytest.raises(ch.CohortError, match="the tip differs from the state run total"):
        ch.build(d, naming, total, prices, new, log=quiet)

    def moved(_s, path):
        t = pq.read_table(path / "cohorts.parquet")
        rows = t.to_pylist()
        a = next(i for i, r in enumerate(rows) if r["label_scope"] == "all")
        b = next(i for i, r in enumerate(rows) if r["label_scope"] == "all"
                 and r["size_band"] != rows[a]["size_band"])
        n = t.column("balance_sats").to_pylist()
        n[a], n[b] = n[a] + 1, n[b] - 1                    # the totals stay, two cohorts differ
        pq.write_table(t.set_column(t.schema.get_field_index("balance_sats"), "balance_sats",
                                    pa.array(n, pa.int64())), path / "cohorts.parquet")

    with pytest.raises(ch.CohortError, match=r"2 cohort\(s\) differ from the state run"):
        ch.build(d, naming, _copy(state, "moved", moved), prices, new, log=quiet)
    assert not new.exists()
    for name in ("old_method", "low", "other", "total", "moved"):
        shutil.rmtree(state.parent / name)
    shutil.rmtree(new.with_name("refused.tmp"), ignore_errors=True)




class Cur:
    """Answers the loader's questions (runs: version -> content hash); records the rest."""

    def __init__(self, runs=None):
        self.runs, self.sql, self.copied, self._next = dict(runs or {}), [], [], None

    def execute(self, sql, params=()):
        self.sql.append(sql)
        if "WHERE content_sha256" in sql:
            hit = [k for k, v in self.runs.items() if v == params[0]]
            self._next = (hit[0],) if hit else None
        elif "ORDER BY computed_at DESC LIMIT 1" in sql:
            self._next = (max(self.runs),) if self.runs else None
        elif sql.startswith("INSERT INTO analytics.btc_group_cohort_runs"):
            self.runs[params[0]], self.run_row = params[1], params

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








def test_the_old_bands_are_range_sums_over_the_last_spend_day():
    cells = ch.Cells(None, {}, 1, np.array([100, 4100]))
    t = cells.t.reshape(ch.COLS, 1, 1, len(gs.SIZE), cells.slots)
    t[0, 0, 0, 2, :] = 1                # one group for every last-spend day, one that never spent
    counts = cells.bands(4100)[0, 0, 2, :, 0].tolist()
    assert counts == [31, 125, 210, 365, 365, 730, 730, 1095, 350, 1]
    assert sum(counts) == cells.slots == int(cells.total()[0])
    assert cells.bands(100)[0, 0, 2, :, 0].tolist() == [1, 0, 0, 0, 0, 0, 0, 0, 0, 1]
