"""Before the naming layer (redesign R4): what the registry's names mean on the wallet groups.

READS the durable ids and wallet groups (R2, R3), the names in force (given by the caller: the
stored copy of the curated address sheet + the trusted lists), the label registry (for the other
labels, "hints") and one `exchange-flows/1` run to compare with. WRITES only a report directory.
It gives and takes no name. No Bitcoin Core, no database.

Parts (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.4, §4):
  1  anchors on the chain   per entity: names, of them on the chain, wallet groups, scripts
  2  V7, leave one out      share of an entity's anchors whose wallet group holds another anchor
                            of the same entity – what the common-input rule finds on its own
  3  shared groups          wallet groups holding anchors of two or more entities (the entity
                            guard and the `mixed` candidates)
  4  other labels           wallet groups by the number of different names in them (anchors +
                            labels that are not anchors), for the `mixed` threshold
  5  the old run            every named group of the `exchange-flows/1` run next to the entity
                            the registry gives it now: same / other name / none
Files: anchors.parquet, entities.parquet, sources.parquet, shared_groups.parquet,
name_counts.parquet, old_owners.parquet, summary.json.
"""
from __future__ import annotations

import json
import re
import time
from pathlib import Path

import numpy as np

from blockchain.bitcoin import durable_ids as di

STEP = 1 << 24
BTC = 10**8
DOMAIN = re.compile(r"\.(com|io|net|org|exchange|pro|global)$", re.IGNORECASE)


def name_key(name: str) -> str:
    """Two spellings of one name ("Binance", "binance.com") compare equal."""
    return re.sub(r"[^a-z0-9]", "", DOMAIN.sub("", name.strip()).casefold())


def roots_of(parent, ids: np.ndarray) -> np.ndarray:
    """The wallet group of the given script ids; changes nothing (no path compression)."""
    root = np.asarray(parent[ids])
    while True:
        up = np.asarray(parent[root])
        if np.array_equal(up, root):
            return root
        root = up


def group_sizes(parent, groups: np.ndarray) -> np.ndarray:
    """Scripts in each of the given wallet groups (sorted ids) – one pass over all scripts."""
    count = np.zeros(len(groups), dtype=np.int64)
    if not len(groups):
        return count
    for a in range(0, len(parent), STEP):
        root = roots_of(parent, np.arange(a, min(a + STEP, len(parent)), dtype=np.uint32))
        at = np.searchsorted(groups, root)
        at[at == len(groups)] = 0
        hit = groups[at] == root
        count += np.bincount(at[hit], minlength=len(groups))
    return count


def _matrix(shas: list[bytes]) -> np.ndarray:
    return np.frombuffer(b"".join(shas), dtype=np.uint8).reshape(-1, 32)


def _write(rows: list[dict], schema: list[tuple], path: Path) -> None:
    import pyarrow as pa
    import pyarrow.parquet as pq

    table = pa.table({c: pa.array([r[c] for r in rows], t) for c, t in schema})
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(path)


def _btc(sats: int | None) -> str:
    return "         n/a" if sats is None else f"{sats / BTC:12,.2f}"


def report(durable: Path, names: list[dict], labels: Path, old_run: Path, out: Path,
           log=print) -> dict:
    """names: dicts with script_sha256, entity_name, cluster, origin, public_use."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    t0 = time.monotonic()
    cp = json.loads((durable / "wallet_groups" / "_checkpoint.json").read_text(encoding="utf-8"))
    ids_cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
    if cp["height"] != ids_cp["height"] or cp["scripts"] != ids_cp["scripts"]:
        raise di.DurableError("the wallet groups are not at the tip of the durable ids")
    scripts = int(cp["scripts"])
    parent = np.memmap(durable / "wallet_groups" / "parent.u32", dtype="<u4", mode="r",
                       shape=(scripts,))
    index = di.Index(durable, scripts)
    out.mkdir(parents=True, exist_ok=True)

    # ---- anchors
    names = [n for n in names if n["entity_name"]]
    a_id = index.lookup(_matrix([n["script_sha256"] for n in names]))
    on_chain = a_id >= 0
    a_group = np.full(len(names), -1, dtype=np.int64)
    a_group[on_chain] = roots_of(parent, a_id[on_chain].astype(np.uint32))

    # ---- other labels (not anchors)
    lab = pq.read_table(labels / "address_labels.parquet", columns=[
        "script_sha256", "entity_name", "entity_type", "source", "confidence"]).to_pylist()
    anchor_sha = {n["script_sha256"] for n in names}
    hints = [r for r in lab if r["script_sha256"] not in anchor_sha and r["entity_name"]]
    uniq = sorted({r["script_sha256"] for r in hints})
    h_id = index.lookup(_matrix(uniq)) if uniq else np.empty(0, dtype=np.int64)
    h_group = np.full(len(uniq), -1, dtype=np.int64)
    h_group[h_id >= 0] = roots_of(parent, h_id[h_id >= 0].astype(np.uint32))
    hint_group = dict(zip(uniq, h_group.tolist(), strict=True))

    # ---- the old run
    perm = np.load(durable / "new_of_old.npy", mmap_mode="r")
    old = pq.read_table(old_run / "owners.parquet").to_pylist()
    old_group = roots_of(parent, np.asarray(perm[np.array(
        [r["entity_id"] for r in old], dtype=np.int64)])) if old else np.empty(0, np.uint32)
    bal = pq.read_table(old_run / "entity_balances.parquet",
                        columns=["entity_id", "balance_sats"])
    bal_group = roots_of(parent, np.asarray(perm[bal.column("entity_id").to_numpy()]))
    balance = dict(zip(bal_group.tolist(), bal.column("balance_sats").to_numpy().tolist(),
                       strict=True))
    for g, r in zip(old_group.tolist(), old, strict=True):
        balance[g] = int(r["balance_sats"])
    log(f"naming report: {len(names)} names, {int(on_chain.sum())} on the chain; "
        f"{len(uniq)} other labelled scripts; {len(old)} named groups in the old run; "
        f"{round(time.monotonic() - t0)} s")

    interest = np.unique(np.concatenate([
        a_group[on_chain], h_group[h_group >= 0], old_group.astype(np.int64)])).astype(np.uint32)
    size = dict(zip(interest.tolist(), group_sizes(parent, interest).tolist(), strict=True))
    log(f"naming report: sizes of {len(interest)} wallet groups counted; "
        f"{round(time.monotonic() - t0)} s")

    # ---- parts 1, 2: per entity and per source
    by_group: dict[int, dict[str, int]] = {}
    for n, g in zip(names, a_group.tolist(), strict=True):
        if g >= 0:
            e = by_group.setdefault(g, {})
            e[n["entity_name"]] = e.get(n["entity_name"], 0) + 1
    entities: dict[str, dict] = {}
    sources: dict[tuple, dict] = {}
    for n, g in zip(names, a_group.tolist(), strict=True):
        e = entities.setdefault(n["entity_name"], {
            "entity_name": n["entity_name"], "cluster": n["cluster"], "names": 0, "on_chain": 0,
            "public_names": 0, "found_by_l1": 0, "groups": set(), "public_groups": set()})
        s = sources.setdefault((n["origin"], n["entity_name"]), {
            "origin": n["origin"], "entity_name": n["entity_name"], "names": 0, "on_chain": 0,
            "found_by_l1": 0})
        e["names"] += 1
        s["names"] += 1
        e["public_names"] += bool(n["public_use"])
        if g < 0:
            continue
        found = by_group[g][n["entity_name"]] >= 2
        for x in (e, s):
            x["on_chain"] += 1
            x["found_by_l1"] += found
        e["groups"].add(g)
        if n["public_use"]:
            e["public_groups"].add(g)
    ent_rows = []
    for e in sorted(entities.values(), key=lambda x: -x["names"]):
        groups, public = e.pop("groups"), e.pop("public_groups")
        shared = [g for g in groups if len(by_group[g]) > 1]
        known = [balance[g] for g in groups if g in balance]
        ent_rows.append({**e, "wallet_groups": len(groups), "public_wallet_groups": len(public),
                         "largest_group_scripts": max((size[g] for g in groups), default=0),
                         "scripts_in_groups": sum(size[g] for g in groups),
                         "shared_groups": len(shared), "groups_with_balance": len(known),
                         "balance_sats_known": sum(known)})
    src_rows = sorted(sources.values(), key=lambda x: (x["origin"], -x["names"]))

    # ---- part 3: groups with anchors of several entities
    shared_rows = [{"wallet_group": g, "scripts": size[g], "entities": len(e),
                    "anchors": json.dumps(dict(sorted(e.items(), key=lambda kv: -kv[1])),
                                          ensure_ascii=False),
                    "balance_sats": balance.get(g)}
                   for g, e in by_group.items() if len(e) > 1]
    shared_rows.sort(key=lambda r: -r["scripts"])

    # ---- part 4: different names per group (anchors + other labels)
    per_group: dict[int, dict[str, dict]] = {}
    for g, e in by_group.items():
        for name, k in e.items():
            per_group.setdefault(g, {})[name_key(name)] = {"name": name, "n": k, "anchor": True}
    for r in hints:
        g = hint_group[r["script_sha256"]]
        if g < 0:
            continue
        d = per_group.setdefault(g, {}).setdefault(
            name_key(r["entity_name"]), {"name": r["entity_name"], "n": 0, "anchor": False,
                                         "type": r["entity_type"]})
        if not d["anchor"]:
            d["n"] += 1
    count_rows = []
    for g, d in per_group.items():
        top = sorted(d.values(), key=lambda x: (-x["anchor"], -x["n"]))
        count_rows.append({
            "wallet_group": g, "scripts": size[g], "names": len(d),
            "anchor_entities": sum(x["anchor"] for x in top),
            "labelled_scripts": sum(x["n"] for x in top),
            "top_names": json.dumps([[x["name"], x["n"], "anchor" if x["anchor"] else
                                      x.get("type")] for x in top[:8]], ensure_ascii=False),
            "balance_sats": balance.get(g)})
    count_rows.sort(key=lambda r: (-r["names"], -r["scripts"]))
    histogram: dict[str, int] = {}
    for r in count_rows:
        k = str(r["names"]) if r["names"] < 5 else "5+"
        histogram[k] = histogram.get(k, 0) + 1

    # ---- part 5: the old run's named groups
    old_rows, totals = [], {}
    for g, r in zip(old_group.tolist(), old, strict=True):
        now = by_group.get(g, {})
        if not now:
            status = "no name now"
        elif len(now) > 1:
            status = "several entities"
        elif name_key(next(iter(now))) == name_key(r["owner"]):
            status = "same name"
        else:
            status = "other name"
        old_rows.append({"wallet_group": g, "old_entity_id": int(r["entity_id"]),
                         "old_owner": r["owner"], "old_category": r["category"],
                         "old_basis": r["confidence"], "scripts": size[g],
                         "balance_sats": int(r["balance_sats"]),
                         "entities_now": json.dumps(now, ensure_ascii=False), "status": status})
        t = totals.setdefault((r["confidence"], status), {"groups": 0, "sats": 0})
        t["groups"] += 1
        t["sats"] += int(r["balance_sats"])
    old_rows.sort(key=lambda r: -r["balance_sats"])
    old_named = {r["wallet_group"] for r in old_rows}
    new_only = sorted(({"wallet_group": g, "entities_now": json.dumps(e, ensure_ascii=False),
                        "scripts": size[g], "balance_sats": balance.get(g)}
                       for g, e in by_group.items() if g not in old_named),
                      key=lambda r: -(r["balance_sats"] or 0))

    # ---- files
    s, i64, u32 = pa.string(), pa.int64(), pa.uint32()
    _write([{"script_sha256": n["script_sha256"], "script_id": int(i) if i >= 0 else None,
             "wallet_group": int(g) if g >= 0 else None, "entity_name": n["entity_name"],
             "cluster": n["cluster"], "origin": n["origin"], "public_use": bool(n["public_use"])}
            for n, i, g in zip(names, a_id.tolist(), a_group.tolist(), strict=True)],
           [("script_sha256", pa.binary(32)), ("script_id", u32), ("wallet_group", u32),
            ("entity_name", s), ("cluster", s), ("origin", s), ("public_use", pa.bool_())],
           out / "anchors.parquet")
    _write(ent_rows, [("entity_name", s), ("cluster", s), ("names", i64), ("public_names", i64),
                      ("on_chain", i64), ("found_by_l1", i64), ("wallet_groups", i64),
                      ("public_wallet_groups", i64), ("largest_group_scripts", i64),
                      ("scripts_in_groups", i64), ("shared_groups", i64),
                      ("groups_with_balance", i64), ("balance_sats_known", i64)],
           out / "entities.parquet")
    _write(src_rows, [("origin", s), ("entity_name", s), ("names", i64), ("on_chain", i64),
                      ("found_by_l1", i64)], out / "sources.parquet")
    _write(shared_rows, [("wallet_group", u32), ("scripts", i64), ("entities", i64),
                         ("anchors", s), ("balance_sats", i64)], out / "shared_groups.parquet")
    _write(count_rows, [("wallet_group", u32), ("scripts", i64), ("names", i64),
                        ("anchor_entities", i64), ("labelled_scripts", i64), ("top_names", s),
                        ("balance_sats", i64)], out / "name_counts.parquet")
    _write(old_rows, [("wallet_group", u32), ("old_entity_id", u32), ("old_owner", s),
                      ("old_category", s), ("old_basis", s), ("scripts", i64),
                      ("balance_sats", i64), ("entities_now", s), ("status", s)],
           out / "old_owners.parquet")
    _write(new_only, [("wallet_group", u32), ("entities_now", s), ("scripts", i64),
                      ("balance_sats", i64)], out / "new_named_groups.parquet")

    # ---- the printed summary (names, group ids, counts, BTC – no address)
    pct = lambda a, b: f"{100 * a / b:5.1f} %" if b else "    n/a"  # noqa: E731
    log(f"=== 1+2  anchors per entity (height {cp['height']}) – 'L1 finds' = the anchor's "
        "wallet group holds another anchor of the same entity")
    log(f"{'entity':<40}{'names':>8}{'on chain':>9}{'groups':>8}{'L1 finds':>10}"
        f"{'largest group':>15}{'BTC known':>14}")
    for e in ent_rows:
        log(f"{e['entity_name'][:39]:<40}{e['names']:>8}{e['on_chain']:>9}"
            f"{e['wallet_groups']:>8}{pct(e['found_by_l1'], e['on_chain']):>10}"
            f"{e['largest_group_scripts']:>15,}{_btc(e['balance_sats_known']):>14}")
    log("--- per source")
    for r in src_rows:
        log(f"  {r['origin'][:44]:<45}{r['entity_name'][:24]:<25}{r['names']:>8}"
            f"{r['on_chain']:>9}{pct(r['found_by_l1'], r['on_chain']):>10}")
    log(f"=== 3  wallet groups with anchors of two or more entities: {len(shared_rows)}")
    for r in shared_rows[:25]:
        log(f"  group {r['wallet_group']:>10}  scripts {r['scripts']:>11,}  "
            f"BTC {_btc(r['balance_sats'])}  {r['anchors']}")
    log(f"=== 4  wallet groups by the number of different names (anchors + other labels): "
        f"{dict(sorted(histogram.items()))}")
    for r in [r for r in count_rows if r["names"] >= 3][:30]:
        log(f"  group {r['wallet_group']:>10}  names {r['names']:>3}  scripts "
            f"{r['scripts']:>11,}  BTC {_btc(r['balance_sats'])}  {r['top_names'][:110]}")
    log(f"=== 5  the old run's {len(old_rows)} named groups under the registry of today")
    for (basis, status), t in sorted(totals.items()):
        log(f"  {basis:<12}{status:<18}{t['groups']:>8} groups {_btc(t['sats'])} BTC")
    log("--- the largest old groups that change (old groups listed only as unknown_<id> left out)")
    for r in [r for r in old_rows
              if r["status"] != "same name" and r["old_basis"] != "unknown"][:30]:
        log(f"  group {r['wallet_group']:>10}  {_btc(r['balance_sats'])} BTC  "
            f"{r['old_owner'][:28]:<29}{r['old_basis']:<12}-> {r['status']}"
            f"{'' if r['status'] == 'no name now' else ' ' + r['entities_now'][:50]}")
    log(f"--- groups named now but not in the old run: {len(new_only)} "
        "(BTC known only for groups of at least 100 BTC)")
    for r in new_only[:15]:
        log(f"  group {r['wallet_group']:>10}  {_btc(r['balance_sats'])} BTC  scripts "
            f"{r['scripts']:>11,}  {r['entities_now'][:60]}")
    summary = {
        "height": cp["height"], "scripts": scripts, "names": len(names),
        "names_on_chain": int(on_chain.sum()),
        "found_by_l1": sum(e["found_by_l1"] for e in ent_rows),
        "named_wallet_groups": len(by_group), "shared_groups": len(shared_rows),
        "name_count_histogram": histogram,
        "old_groups": {f"{b} / {st}": t for (b, st), t in sorted(totals.items())},
        "new_named_groups": len(new_only), "old_run": str(old_run),
        "seconds": round(time.monotonic() - t0, 1),
        "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    di._write_json(out / "summary.json", summary)
    log(f"naming report DONE: {out}")
    return summary
