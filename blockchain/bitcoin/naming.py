"""Redesign step R4: the naming layer – which wallet group belongs to which entity – and the
candidates the rules propose. FILES ONLY: no Bitcoin Core, no database, no network.

READS the durable ids and wallet groups (R2, R3; `parent.u32` is not changed), the names in
force (given by the caller: the curated sheet + the trusted lists), the label registry (hints)
and the previous naming run. WRITES one directory `<durable>/naming/<UTC stamp>/`.

Words: address -> wallet group (computed, an id) -> entity (the named party) -> cluster (kind).

Naming (docs/blockchain/PHASE5_REDESIGN_PLAN.md §2.4), in two label scopes – `all` (every
anchor decides) and `public` (the same entity, shown only where one of its public_use anchors
lies in the group):
  * a wallet group that holds anchors of exactly one entity belongs to that entity;
  * a group marked `mixed` by the analyst (a sheet row with cluster = mixed) has no entity, even
    with anchors in it;
  * a group with anchors of several entities: the entity the previous run gave it stays and
    the other anchors are refused (`anchor_in_other_entity`); with no single previous entity
    nobody gets it (`several_entities`). Every such case is listed for the analyst.

Candidates (§2.5) – rules only PROPOSE, a name is written by the analyst into the sheet:
  cold_wallet   an unnamed group that received >= 90 % of everything it ever received from
                others from one entity, and >= 1 000 BTC. "From an entity" = every input of the
                paying transaction lies in groups of that entity; payments of a group to itself
                (change) are not receipts. One row per address, the richest 20 of the group.
  label_hint    an address a label source names, which is not an anchor and whose group does
                not already belong to that entity.
  mixed_names   a group with >= 3 different names in it and no entity: a candidate for the
                analyst's `mixed` mark (one row, with one labelled address of the group).
An address the analyst set to `rejected` in the sheet is not proposed.

Files: group_entities.parquet, anchors.parquet, conflicts.parquet, candidates.parquet,
refused_merges.parquet (copied from the wallet groups' entity guard), _done.json.
"""
from __future__ import annotations

import hashlib
import json
import shutil
import time
from pathlib import Path

import numpy as np

from blockchain.bitcoin import durable_ids as di
from blockchain.bitcoin.naming_report import _matrix, _write, name_key, roots_of

SCHEMA_VERSION = "naming/1"
SCOPES = ("all", "public")
RULES = {"cold_wallet": "cold-wallet/2", "label_hint": "label-hint/1",
         "mixed_names": "mixed-names/1"}
BTC = 10**8
COLD_MIN_SATS = 1_000 * BTC
COLD_SHARE = (9, 10)
MIXED_MIN_NAMES = 3
TOP_SCRIPTS = 20
STEP = 1 << 24
MERGE_ROWS = 50_000_000
MIXED = "mixed"
LABEL_COLUMNS = ["script_sha256", "address", "entity_name", "entity_type", "source",
                 "confidence", "conflict", "public_use"]


class NamingError(RuntimeError):
    """A check failed; nothing is published (the output directory keeps its .tmp name)."""


def flat_roots(parent) -> np.ndarray:
    """The wallet group of every script, in memory; the file is only read."""
    out = np.empty(len(parent), dtype=np.uint32)
    for a in range(0, len(parent), STEP):
        b = min(a + STEP, len(parent))
        out[a:b] = roots_of(parent, np.arange(a, b, dtype=np.uint32))
    return out


def _at(sorted_groups: np.ndarray, roots: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(position in `sorted_groups`, is the root one of them) for every given root."""
    if not len(sorted_groups):
        return np.zeros(len(roots), dtype=np.int64), np.zeros(len(roots), dtype=bool)
    at = np.searchsorted(sorted_groups, roots)
    at[at == len(sorted_groups)] = 0
    return at, sorted_groups[at] == roots


def group_stats(roots: np.ndarray, groups: np.ndarray, net: np.ndarray):
    """(scripts, unspent sats) of each given wallet group (sorted ids) – one pass."""
    count = np.zeros(len(groups), dtype=np.int64)
    sats = np.zeros(len(groups), dtype=np.int64)
    for a in range(0, len(roots), STEP):
        at, hit = _at(groups, roots[a:a + STEP])
        count += np.bincount(at[hit], minlength=len(groups))
        np.add.at(sats, at[hit], net[a:a + STEP][hit])
    return count, sats


def members(roots: np.ndarray, groups: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """(script ids, position of their group in `groups`) of the given wallet groups."""
    ids, where = [], []
    for a in range(0, len(roots), STEP):
        at, hit = _at(groups, roots[a:a + STEP])
        ids.append(a + np.flatnonzero(hit))
        where.append(at[hit])
    return np.concatenate(ids), np.concatenate(where)


def decide(by_group: dict[int, dict[str, int]], mixed: set[int],
           previous: dict[int, set[str]]) -> tuple[dict[int, str], list[dict]]:
    """(entity per wallet group, conflicts). `previous`: the entities the last run gave to the
    groups that are now this group."""
    entity, conflicts = {}, []
    for g, found in sorted(by_group.items()):
        if g in mixed:
            continue
        if len(found) == 1:
            entity[g] = next(iter(found))
            continue
        kept = previous.get(g, set()) & set(found)
        keep = next(iter(kept)) if len(kept) == 1 else None
        if keep is not None:
            entity[g] = keep
        for name, n in sorted(found.items()):
            if name != keep:
                conflicts.append({
                    "wallet_group": g, "kept_entity": keep, "refused_entity": name,
                    "reason": "anchor_in_other_entity" if keep else "several_entities",
                    "refused_anchors": n})
    return entity, conflicts


def flows(durable: Path, roots: np.ndarray, named: np.ndarray, code: np.ndarray, log=print):
    """One pass over tx_io: (received from others per GROUP, unspent per SCRIPT, the
    (unnamed group, paying entity code) pairs and their sats).

    `named` (sorted group ids) with `code` (1 … 32 767) are the groups of an entity."""
    import pyarrow.parquet as pq

    scripts, t0 = len(roots), time.monotonic()
    recv = np.zeros(scripts, dtype=np.int64)
    net = np.zeros(scripts, dtype=np.int64)
    keys: list[np.ndarray] = []
    sums: list[np.ndarray] = []

    code_of = np.zeros(scripts, dtype=np.int16)     # entity number of a group id, 0 = none
    code_of[named] = code

    def merge():
        k, s = np.concatenate(keys), np.concatenate(sums)
        order = np.argsort(k, kind="stable")
        k, s = k[order], s[order]
        first = np.flatnonzero(np.r_[True, k[1:] != k[:-1]]) if len(k) else np.empty(0, np.int64)
        keys[:], sums[:] = [k[first]], [np.add.reduceat(s, first) if len(k) else s]

    files = [*sorted((durable / "tx_io").glob("*.parquet")),
             *sorted((durable / "tx_io_tip").glob("*.parquet"))]
    for n, path in enumerate(files, 1):
        t = pq.read_table(path, columns=["height", "tx_index", "side", "script_id", "sats"])
        key = (t.column("height").to_numpy().astype(np.int64) << 32) \
            | t.column("tx_index").to_numpy().astype(np.int64)
        ins = t.column("side").to_numpy() == 0
        sid = t.column("script_id").to_numpy()
        sats = t.column("sats").to_numpy().astype(np.int64)
        if len(sid) and int(sid.max()) >= scripts:
            raise NamingError(f"{path.name}: a script id beyond the wallet groups")
        np.add.at(net, sid[~ins].astype(np.intp), sats[~ins])
        np.subtract.at(net, sid[ins].astype(np.intp), sats[ins])
        r = roots[sid]
        in_key, in_r = key[ins], r[ins]
        out_key, out_r, out_s = key[~ins], r[~ins], sats[~ins]
        own = np.zeros(len(out_key), dtype=bool)
        sender = np.zeros(len(out_key), dtype=np.int64)
        if len(in_key):
            if np.any(in_key[1:] < in_key[:-1]):
                raise NamingError(f"{path.name}: tx_io is not sorted by transaction")
            first = np.flatnonzero(np.r_[True, in_key[1:] != in_key[:-1]])
            tx = in_key[first]
            r_min, r_max = np.minimum.reduceat(in_r, first), np.maximum.reduceat(in_r, first)
            c = code_of[in_r]
            c_min, c_max = np.minimum.reduceat(c, first), np.maximum.reduceat(c, first)
            tx_code = np.where(c_min == c_max, c_max, 0)
            at, has = _at(tx, out_key)
            own = has & (r_min[at] == out_r) & (r_max[at] == out_r)
            sender = np.where(has, tx_code[at], 0).astype(np.int64)
        np.add.at(recv, out_r[~own].astype(np.intp), out_s[~own])
        paid = (sender > 0) & (code_of[out_r] == 0)
        if paid.any():
            k = (out_r[paid].astype(np.int64) << 16) | sender[paid]
            order = np.argsort(k, kind="stable")
            k = k[order]
            first = np.flatnonzero(np.r_[True, k[1:] != k[:-1]])
            keys.append(k[first])
            sums.append(np.add.reduceat(out_s[paid][order], first))
            if sum(len(x) for x in keys) > MERGE_ROWS and len(keys) > 1:
                merge()
        if n % 50 == 0 or n == len(files):
            log(f"naming: tx_io {n}/{len(files)} files, {sum(len(x) for x in keys)} "
                f"(group, entity) pairs, {round(time.monotonic() - t0)} s")
    if keys:
        merge()
        return recv, net, keys[0], sums[0]
    return recv, net, np.empty(0, np.int64), np.empty(0, np.int64)


def old_addresses(durable: Path, ent: Path, scripts_ds: Path):
    """A resolver script id -> address through the export the durable ids were built from.

    Scripts created after that export have no address here (None); their sha256 is still given."""
    from blockchain.bitcoin.exchange_flows import script_addresses

    def resolve(ids: list[int]) -> dict[int, str]:
        perm = np.load(durable / "new_of_old.npy", mmap_mode="r")
        want = np.unique(np.asarray(ids, dtype=np.uint32))
        new_to_old = {}
        for a in range(0, len(perm), STEP):
            part = np.asarray(perm[a:a + STEP])
            at, hit = _at(want, part)
            for old, new in zip((a + np.flatnonzero(hit)).tolist(), part[hit].tolist(),
                                strict=True):
                new_to_old[new] = old
        got = script_addresses(ent, scripts_ds, list(new_to_old.values()))
        return {new: got[old] for new, old in new_to_old.items()}
    return resolve


def _previous(path: Path | None, roots: np.ndarray) -> dict[int, set[str]]:
    """Today's wallet group -> the entities the previous run gave its parts (scope `all`)."""
    out: dict[int, set[str]] = {}
    if path is None:
        return out
    import pyarrow.parquet as pq

    rows = [r for r in pq.read_table(path / "group_entities.parquet").to_pylist()
            if r["entity_name"] and r["label_scope"] == "all"]
    if rows:
        now = roots[np.array([r["wallet_group"] for r in rows], dtype=np.int64)]
        for r, g in zip(rows, now.tolist(), strict=True):
            out.setdefault(g, set()).add(r["entity_name"])
    return out


def content_sha256(tables: dict[str, list[dict]]) -> str:
    """What the database loader compares: the rows themselves, not the files."""
    h = hashlib.sha256()
    for name in sorted(tables):
        for row in tables[name]:
            h.update(json.dumps({k: (v.hex() if isinstance(v, bytes) else v)
                                 for k, v in row.items()}, sort_keys=True,
                                ensure_ascii=False).encode())
        h.update(name.encode())
    return h.hexdigest()


def build(durable: Path, names: list[dict], labels: Path, out: Path, *,
          previous: Path | None = None, rejected: frozenset[bytes] = frozenset(),
          addresses=None, inputs: dict | None = None, cold_min_sats: int = COLD_MIN_SATS,
          log=print) -> dict:
    """names: dicts with script_sha256, address, entity_name (None = a `mixed` mark), cluster,
    origin, public_use and (optional) effective_from – the day from which the name counts in
    the `at_time` series. `addresses`: callable script ids -> {id: address} or None."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    t0 = time.monotonic()
    tmp = out.with_name(out.name + ".tmp")
    if out.exists():
        raise NamingError(f"{out} exists already – a naming run is never overwritten")
    if tmp.exists():                                   # left by an interrupted run
        shutil.rmtree(tmp)
    cp = json.loads((durable / "wallet_groups" / "_checkpoint.json").read_text(encoding="utf-8"))
    ids_cp = json.loads((durable / "_checkpoint.json").read_text(encoding="utf-8"))
    if cp["height"] != ids_cp["height"] or cp["scripts"] != ids_cp["scripts"]:
        raise NamingError("the wallet groups are not at the tip of the durable ids")
    if (durable / "wallet_groups" / "_dirty").exists():
        raise NamingError("the wallet groups are being changed (_dirty exists)")
    scripts = int(cp["scripts"])
    parent = np.memmap(durable / "wallet_groups" / "parent.u32", dtype="<u4", mode="r",
                       shape=(scripts,))
    roots = flat_roots(parent)
    del parent
    index = di.Index(durable, scripts)
    sha_of = np.memmap(durable / "script_sha.bin", dtype=np.uint8, mode="r",
                       shape=(scripts, 32))
    log(f"naming: {scripts} scripts at height {cp['height']}, groups in memory; "
        f"{round(time.monotonic() - t0)} s")

    # ---- anchors and the analyst's `mixed` marks
    a_id = index.lookup(_matrix([n["script_sha256"] for n in names])) if names \
        else np.empty(0, dtype=np.int64)
    a_group = np.full(len(names), -1, dtype=np.int64)
    a_group[a_id >= 0] = roots[a_id[a_id >= 0]]
    marks = {g for n, g in zip(names, a_group.tolist(), strict=True)
             if n["entity_name"] is None and g >= 0}
    anchors = [(n, int(i), int(g)) for n, i, g in zip(names, a_id.tolist(), a_group.tolist(),
                                                      strict=True) if n["entity_name"]]
    clusters: dict[str, dict[str, int]] = {}
    for n, _i, _g in anchors:
        c = clusters.setdefault(n["entity_name"], {})
        c[n["cluster"]] = c.get(n["cluster"], 0) + 1
    cluster_of = {e: max(sorted(c), key=c.get) for e, c in clusters.items()}

    # ---- naming: decided with every anchor; the public scope shows the same entity where one
    # of its public anchors lies in the group (it never names a group the full scope does not)
    by_group: dict[str, dict[int, dict[str, int]]] = {s: {} for s in SCOPES}
    for n, _i, g in anchors:
        for scope in SCOPES:
            if g >= 0 and (scope == "all" or n["public_use"]):
                e = by_group[scope].setdefault(g, {})
                e[n["entity_name"]] = e.get(n["entity_name"], 0) + 1
    decided, conflicts = decide(by_group["all"], marks, _previous(previous, roots))
    conflicts = [{"label_scope": "all", **c} for c in conflicts]
    entity = {"all": decided,
              "public": {g: e for g, e in decided.items() if e in by_group["public"].get(g, {})}}

    # ---- the other labels (hints): everything a label source names that is not an anchor
    lab = pq.read_table(labels / "address_labels.parquet", columns=LABEL_COLUMNS).to_pylist()
    anchor_sha = {n["script_sha256"] for n, _i, _g in anchors}
    hints = [r for r in lab if r["entity_name"] and r["script_sha256"] not in anchor_sha]
    uniq = sorted({r["script_sha256"] for r in hints})
    h_id = index.lookup(_matrix(uniq)) if uniq else np.empty(0, dtype=np.int64)
    h_group = np.full(len(uniq), -1, dtype=np.int64)
    h_group[h_id >= 0] = roots[h_id[h_id >= 0]]
    hint_group = dict(zip(uniq, h_group.tolist(), strict=True))

    # ---- one pass over the transactions: receipts, balances, who paid the unnamed groups
    senders = sorted(set(entity["all"].values()))
    code_of_name = {e: k for k, e in enumerate(senders, 1)}
    named = np.array(sorted(entity["all"]), dtype=np.uint32)
    code = np.array([code_of_name[entity["all"][g]] for g in named.tolist()], dtype=np.int16)
    if len(senders) > np.iinfo(np.int16).max:
        raise NamingError("more entities than the transaction pass can number")
    recv, net, pair_key, pair_sats = flows(durable, roots, named, code, log)
    pair_root = (pair_key >> 16).astype(np.uint32)
    pair_code = pair_key & 0xFFFF
    cold = (pair_sats >= cold_min_sats) \
        & (pair_sats * COLD_SHARE[1] >= recv[pair_root] * COLD_SHARE[0])
    cold_rows = [(int(g), senders[int(c) - 1], int(s), int(recv[g])) for g, c, s in zip(
        pair_root[cold].tolist(), pair_code[cold].tolist(), pair_sats[cold].tolist(),
        strict=True) if int(g) not in marks]

    interest = np.unique(np.array(
        [*(g for _n, _i, g in anchors if g >= 0), *marks, *(g for g in h_group.tolist() if g >= 0),
         *(g for g, *_ in cold_rows)], dtype=np.uint32))
    count, unspent = group_stats(roots, interest, net)
    size = dict(zip(interest.tolist(), count.tolist(), strict=True))
    balance = dict(zip(interest.tolist(), unspent.tolist(), strict=True))
    log(f"naming: {len(interest)} wallet groups measured, {len(cold_rows)} cold-wallet "
        f"group(s); {round(time.monotonic() - t0)} s")

    # ---- names per group (anchors + hints), for `mixed` candidates and foreign labels
    per_group: dict[int, dict[str, dict]] = {}
    for g, found in by_group["all"].items():
        for name, k in found.items():
            per_group.setdefault(g, {})[name_key(name)] = {"name": name, "n": k, "anchor": True}
    for r in hints:
        g = hint_group[r["script_sha256"]]
        if g >= 0:
            d = per_group.setdefault(g, {}).setdefault(name_key(r["entity_name"]), {
                "name": r["entity_name"], "n": 0, "anchor": False, "type": r["entity_type"]})
            if not d["anchor"]:
                d["n"] += 1

    def others(g: int, own: str | None) -> list[list]:
        rows = [x for k, x in per_group.get(g, {}).items() if own is None or k != name_key(own)]
        rows.sort(key=lambda x: (-x["n"], x["name"]))
        return [[x["name"], x["n"], "anchor" if x["anchor"] else x.get("type")] for x in rows]

    # ---- group rows
    group_rows = []
    for scope in SCOPES:
        for g in sorted(set(entity[scope]) | marks):
            own = entity[scope].get(g)
            other = others(g, own)
            group_rows.append({
                "label_scope": scope, "wallet_group": g, "entity_name": own,
                "cluster": cluster_of[own] if own else MIXED,
                "anchors": by_group[scope].get(g, {}).get(own, 0) if own else 0,
                "scripts": size[g], "balance_sats": balance[g], "other_names": len(other),
                "other_names_top": json.dumps(other[:8], ensure_ascii=False)})
    for c in conflicts:
        c["scripts"] = size[c["wallet_group"]]
    anchor_rows = [{
        "script_sha256": n["script_sha256"], "script_id": i if i >= 0 else None,
        "wallet_group": g if g >= 0 else None, "entity_name": n["entity_name"],
        "cluster": n["cluster"], "origin": n["origin"], "public_use": bool(n["public_use"]),
        "effective_date": n.get("effective_from"),
        "applied_all": g >= 0 and entity["all"].get(g) == n["entity_name"],
        "applied_public": bool(n["public_use"]) and g >= 0
        and entity["public"].get(g) == n["entity_name"]} for n, i, g in anchors]

    # ---- candidates
    cand: dict[tuple, dict] = {}

    def propose(rule, sha, name, cluster, address, group, public, evidence):
        if sha in rejected:
            return
        cand.setdefault((rule, sha, name), {
            "rule": rule, "rule_version": RULES[rule], "script_sha256": sha,
            "proposed_entity": name, "proposed_cluster": cluster, "address": address,
            "wallet_group": group, "public_use": public,
            "evidence": json.dumps(evidence, ensure_ascii=False, sort_keys=True)})

    if cold_rows:
        cold_groups = np.array(sorted(g for g, *_ in cold_rows), dtype=np.uint32)
        ids, where = members(roots, cold_groups)
        order = np.lexsort((ids, -net[ids], where))
        ids, where = ids[order], where[order]
        rank = np.arange(len(ids)) - np.searchsorted(where, where)
        keep = (rank < TOP_SCRIPTS) & ((net[ids] > 0) | (rank == 0))
        ids, where = ids[keep], where[keep]
        address = addresses(ids.tolist()) if addresses else {}
        of_group = {g: (name, paid, got) for g, name, paid, got in cold_rows}
        for i, w in zip(ids.tolist(), where.tolist(), strict=True):
            g = int(cold_groups[w])
            name, paid, got = of_group[g]
            propose("cold_wallet", bytes(sha_of[i]), name, cluster_of[name], address.get(i), g,
                    False, {"sats_from_entity": paid, "sats_received": got,
                            "share": round(paid / got, 4), "group_scripts": size[g],
                            "group_balance_sats": balance[g], "script_balance_sats": int(net[i])})
    by_hint: dict[tuple, list[dict]] = {}
    for r in hints:
        by_hint.setdefault((r["script_sha256"], r["entity_name"]), []).append(r)
    for (sha, name), rows in sorted(by_hint.items()):
        g = hint_group[sha]
        own = entity["all"].get(g) if g >= 0 else None
        if own is not None and name_key(own) == name_key(name):
            continue
        propose("label_hint", sha, name, rows[0]["entity_type"], rows[0]["address"],
                g if g >= 0 else None, all(r["public_use"] for r in rows),
                {"sources": sorted({r["source"] for r in rows}),
                 "confidence": sorted({r["confidence"] for r in rows}),
                 "source_conflict": any(r["conflict"] for r in rows),
                 "group_entity": own, "group_scripts": size.get(g),
                 "group_balance_sats": balance.get(g)})
    first_hint: dict[int, dict] = {}
    for r in sorted(hints, key=lambda r: r["script_sha256"]):
        first_hint.setdefault(hint_group[r["script_sha256"]], r)
    for g, d in sorted(per_group.items()):
        anchored = any(x["anchor"] for x in d.values())
        if len(d) >= MIXED_MIN_NAMES and g not in marks and not anchored:
            r = first_hint[g]
            propose("mixed_names", r["script_sha256"], MIXED, MIXED, r["address"], g, False,
                    {"names": len(d), "top_names": others(g, None)[:8], "group_scripts": size[g],
                     "group_balance_sats": balance[g]})
    cand_rows = sorted(cand.values(), key=lambda r: (r["rule"], r["script_sha256"],
                                                     r["proposed_entity"]))

    # ---- the entity guard's refused merges (written by the wallet groups, if any)
    refused_file = durable / "wallet_groups" / "refused_merges.jsonl"
    refused = [json.loads(x) for x in refused_file.read_text(encoding="utf-8").splitlines()] \
        if refused_file.exists() else []

    # ---- files
    s, i64, u32, flag = pa.string(), pa.int64(), pa.uint32(), pa.bool_()
    tmp.mkdir(parents=True, exist_ok=False)
    _write(group_rows, [("label_scope", s), ("wallet_group", u32), ("entity_name", s),
                        ("cluster", s), ("anchors", i64), ("scripts", i64),
                        ("balance_sats", i64), ("other_names", i64), ("other_names_top", s)],
           tmp / "group_entities.parquet")
    _write(anchor_rows, [("script_sha256", pa.binary(32)), ("script_id", u32),
                         ("wallet_group", u32), ("entity_name", s), ("cluster", s),
                         ("origin", s), ("public_use", flag), ("effective_date", pa.date32()),
                         ("applied_all", flag),
                         ("applied_public", flag)], tmp / "anchors.parquet")
    _write(conflicts, [("label_scope", s), ("wallet_group", u32), ("reason", s),
                       ("kept_entity", s), ("refused_entity", s), ("refused_anchors", i64),
                       ("scripts", i64)], tmp / "conflicts.parquet")
    _write(cand_rows, [("rule", s), ("rule_version", s), ("script_sha256", pa.binary(32)),
                       ("proposed_entity", s), ("proposed_cluster", s), ("address", s),
                       ("wallet_group", u32), ("public_use", flag), ("evidence", s)],
           tmp / "candidates.parquet")
    _write(refused, [("height", i64), ("tx_index", i64), ("wallet_group_a", u32),
                     ("entity_a", s), ("wallet_group_b", u32), ("entity_b", s)],
           tmp / "refused_merges.parquet")

    per_entity: dict[str, dict] = {}
    for r in group_rows:
        if r["entity_name"]:
            e = per_entity.setdefault(r["entity_name"], {
                "cluster": r["cluster"], **{f"{k}_{sc}": 0 for sc in SCOPES
                                            for k in ("groups", "scripts", "sats")}})
            e[f"groups_{r['label_scope']}"] += 1
            e[f"scripts_{r['label_scope']}"] += r["scripts"]
            e[f"sats_{r['label_scope']}"] += r["balance_sats"]
    per_rule: dict[str, int] = {}
    for r in cand_rows:
        per_rule[r["rule"]] = per_rule.get(r["rule"], 0) + 1
    summary = {
        "schema_version": SCHEMA_VERSION, "rules": RULES, "height": cp["height"],
        "block_hash": cp.get("block_hash"), "scripts": scripts, "names": len(names),
        "anchors": len(anchors), "anchors_on_chain": sum(g >= 0 for _n, _i, g in anchors),
        "mixed_groups": len(marks),
        "named_groups": {sc: len(entity[sc]) for sc in SCOPES},
        "conflicts": len(conflicts), "candidates": per_rule, "refused_merges": len(refused),
        "cold_min_sats": cold_min_sats, "previous": str(previous) if previous else None,
        "inputs": inputs or {},
        "content_sha256": content_sha256({"groups": group_rows, "conflicts": conflicts,
                                          "candidates": cand_rows, "refused": refused}),
        "seconds": round(time.monotonic() - t0, 1),
        "built_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    di._write_json(tmp / "_done.json", summary)
    tmp.replace(out)

    # ---- the printed summary: names, group ids, counts, BTC – no address, no hash
    btc = lambda v: f"{v / BTC:14,.2f}"  # noqa: E731
    log(f"=== wallet groups per entity (height {cp['height']}); scope all | public")
    log(f"{'entity':<40}{'cluster':<12}{'groups':>8}{'scripts':>13}{'BTC':>15} |"
        f"{'groups':>8}{'BTC':>15}")
    for name, e in sorted(per_entity.items(), key=lambda kv: -kv[1]["sats_all"]):
        log(f"{name[:39]:<40}{e['cluster'][:11]:<12}{e['groups_all']:>8}{e['scripts_all']:>13,}"
            f"{btc(e['sats_all']):>15} |{e['groups_public']:>8}{btc(e['sats_public']):>15}")
    log(f"=== groups marked mixed by the analyst: {len(marks)}")
    log(f"=== conflicts (anchors of several entities in one group): {len(conflicts)}")
    for c in conflicts[:30]:
        log(f"  [{c['label_scope']}] group {c['wallet_group']}: {c['reason']} – refused "
            f"{c['refused_entity']} ({c['refused_anchors']} anchor(s)), kept {c['kept_entity']}")
    foreign = [r for r in group_rows if r["label_scope"] == "all" and r["entity_name"]
               and r["other_names"]]
    log(f"=== named groups that also hold other labels: {len(foreign)}")
    for r in sorted(foreign, key=lambda r: -r["other_names"])[:15]:
        log(f"  group {r['wallet_group']:>10}  {r['entity_name'][:20]:<21}{r['other_names']:>3} "
            f"other name(s)  {r['other_names_top'][:90]}")
    log(f"=== candidates (proposals only, nothing is named): {per_rule}")
    seen = set()
    for r in [r for r in cand_rows if r["rule"] == "cold_wallet"]:
        if r["wallet_group"] not in seen:
            seen.add(r["wallet_group"])
            ev = json.loads(r["evidence"])
            log(f"  cold wallet? group {r['wallet_group']:>10}  {r['proposed_entity'][:24]:<25}"
                f"{btc(ev['group_balance_sats'])} BTC now, {btc(ev['sats_from_entity'])} BTC "
                f"from it = {100 * ev['share']:.1f} % of receipts, {ev['group_scripts']} script(s)")
    for r in [r for r in cand_rows if r["rule"] == "mixed_names"]:
        ev = json.loads(r["evidence"])
        log(f"  mixed? group {r['wallet_group']:>10}  {ev['names']} names, "
            f"{ev['group_scripts']:,} scripts  {json.dumps(ev['top_names'])[:80]}")
    log(f"=== refused merges of the entity guard: {len(refused)}")
    log(f"naming DONE: {out}  ({summary['seconds']} s)")
    return summary
