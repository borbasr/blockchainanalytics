"""PHASE 2: UTXO engine – spend resolution, output lifecycle and transaction fees (files only).

Input: the verified normalized export (`parquet_export`, ranges with a manifest).
Output under `<out>/` (docs/blockchain/PHASE2_UTXO.md):
  tx_index/chunk=N/bucket=XX/   txid -> (height, tx_index); bucket = first hex digits of the txid
  utxo_lifecycle/<range>.parquet one row per output: created_height, tx_index, vout, value_sats,
                                script_type, spent_height / spent_tx_index / spent_input_index
                                (NULL = unspent at the export tip), unspendable (reason or NULL)
  tx_fees/era=EE.parquet        per non-coinbase tx: input_sats, output_sats, fee_sats
  bip30_overwritten.json, _done.json (totals + checks)
Compact integer keys replace the 32-byte txid: transaction = (height, tx_index), output =
(height, tx_index, vout). Bounded memory, resumable: every step works chunk / bucket / range at a
time, writes to `.tmp` and renames; finished pieces are skipped on a restart.

Rules:
  * an input spends the output of the LATEST transaction with that txid that precedes it (two
    coinbase txids exist twice – BIP30; the earlier outputs were overwritten and are flagged
    `bip30_overwritten`, never spendable);
  * unspendable (as Bitcoin Core's UTXO set defines it): the genesis coinbase, scripts starting
    with OP_RETURN (`op_return`), scripts longer than 10 000 bytes (`oversized_script`), BIP30;
  * any unresolved input, doubly spent output, spend before creation or negative fee stops the
    run with an error – nothing is guessed.
"""
from __future__ import annotations

import json
import os
import shutil
import time
from pathlib import Path

from blockchain.bitcoin.scripts_dataset import _duck, _prefix_len, _sql_list

MAX_SCRIPT_SIZE = 10_000
SCHEMA_VERSION = "bitcoin-utxo/1"


class UtxoError(RuntimeError):
    """A consistency check failed; the run stops and nothing half-written is kept."""


def load_manifests(root: Path) -> list[dict]:
    ms = sorted((json.loads(p.read_text(encoding="utf-8"))
                 for p in (root / "_manifest").glob("*.json")), key=lambda m: m["start"])
    if not ms or ms[0]["start"] != 0:
        raise UtxoError(f"no contiguous export from height 0 under {root}")
    size = ms[0]["end"] - ms[0]["start"]
    for a, b in zip(ms, ms[1:], strict=False):
        if a["end"] != b["start"] or b["end"] - b["start"] != size:
            raise UtxoError(f"ranges are not contiguous / uniform at {b['start']}")
    return ms


def _clean(work: Path) -> None:
    shutil.rmtree(work / "duckdb_tmp", ignore_errors=True)
    for p in list(work.parent.rglob("*.tmp")):
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        else:
            p.unlink(missing_ok=True)


def _bucket_pass(con_args, files: list[str], select: str, base: Path, k: int, chunk: int,
                 what: str, log) -> None:
    base.mkdir(parents=True, exist_ok=True)
    chunks = [files[i:i + chunk] for i in range(0, len(files), chunk)]
    for ci, part in enumerate(chunks):
        final = base / f"chunk={ci:05d}"
        if final.exists():
            continue
        tmp = base / f"chunk={ci:05d}.tmp"
        con = _duck(*con_args)
        con.execute(f"COPY ({select.format(k=k, files=_sql_list(part))}) TO '{tmp}' "
                    "(FORMAT parquet, COMPRESSION zstd, PARTITION_BY (bucket), OVERWRITE true)")
        con.close()
        os.replace(tmp, final)
        log(f"{what}: chunk {ci + 1}/{len(chunks)}")


TX_SELECT = ("SELECT lower(substr(hex(txid), 1, {k})) AS bucket, txid, height, tx_index "
             "FROM read_parquet({files})")
IN_SELECT = ("SELECT lower(substr(hex(prev_txid), 1, {k})) AS bucket, prev_txid, "
             "prev_vout::BIGINT AS vout, height, tx_index, input_index "
             "FROM read_parquet({files}) WHERE NOT is_coinbase")


# An input spends the LATEST transaction with its prev_txid that precedes it. The position
# condition must stay in WHERE: inside the ON clause (with OR) DuckDB falls back to a blockwise
# nested-loop join – billions of comparisons per bucket (2026-11-11). Equi-join + filter = hash.
RESOLVE_SQL = """
    SELECT i.height AS spent_height, i.tx_index AS spent_tx_index, i.input_index,
           max(t.height) AS created_height,
           arg_max(t.tx_index, t.height) AS created_tx_index,
           i.vout::INTEGER AS vout
    FROM i JOIN t ON t.txid = i.prev_txid
    WHERE t.height < i.height OR (t.height = i.height AND t.tx_index < i.tx_index)
    GROUP BY i.height, i.tx_index, i.input_index, i.vout"""
UNRESOLVED_SQL = """
    SELECT i.height, i.tx_index, i.input_index FROM i
    ANTI JOIN read_parquet('{tmp}') r
      ON r.spent_height = i.height AND r.spent_tx_index = i.tx_index
     AND r.input_index = i.input_index
    LIMIT 5"""


def resolve_buckets(out: Path, work: Path, con_args, buckets: int, log) -> list[list]:
    """Step 3: inputs -> creating transaction, bucket by bucket. Returns duplicate txid rows."""
    k = _prefix_len(buckets)
    resolved = work / "resolved"
    resolved.mkdir(parents=True, exist_ok=True)
    dup_file = work / "dup_txids.json"
    dups: dict[str, list] = json.loads(dup_file.read_text()) if dup_file.exists() else {}
    for n, b in enumerate(format(i, f"0{k}x") for i in range(buckets)):
        target = resolved / f"bucket={b}.parquet"
        if target.exists() and b in dups:
            continue
        t_bucket = time.monotonic()
        tx = sorted(str(p) for p in (out / "tx_index").glob(f"chunk=*/bucket={b}/*.parquet"))
        ins = sorted(str(p) for p in (work / "inputs").glob(f"chunk=*/bucket={b}/*.parquet"))
        con = _duck(*con_args)
        if tx:
            con.execute(f"CREATE TEMP TABLE t AS SELECT txid, height, tx_index FROM "
                        f"read_parquet({_sql_list(tx)}, hive_partitioning = false)")
        else:
            con.execute("CREATE TEMP TABLE t (txid BLOB, height INTEGER, tx_index INTEGER)")
        dups[b] = [[r[0].hex(), r[1], r[2]] for r in con.execute(
            "SELECT txid, height, tx_index FROM t WHERE txid IN "
            "(SELECT txid FROM t GROUP BY txid HAVING count(*) > 1) ORDER BY 1, 2, 3").fetchall()]
        if ins:
            tmp = resolved / f"bucket={b}.parquet.tmp"
            con.execute(f"CREATE TEMP TABLE i AS SELECT prev_txid, vout, height, tx_index, "
                        f"input_index FROM read_parquet({_sql_list(ins)}, "
                        f"hive_partitioning = false)")
            con.execute(f"COPY ({RESOLVE_SQL}) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)")
            n_in = con.execute("SELECT count(*) FROM i").fetchone()[0]
            n_res = con.execute(f"SELECT count(*) FROM read_parquet('{tmp}')").fetchone()[0]
            if n_res != n_in:
                bad = con.execute(UNRESOLVED_SQL.format(tmp=tmp)).fetchall()
                Path(tmp).unlink()
                raise UtxoError(f"bucket {b}: {n_in - n_res} unresolved input(s), e.g. {bad}")
            os.replace(tmp, target)
        con.close()
        dup_file.write_text(json.dumps(dups), encoding="utf-8")
        log(f"resolved bucket {b} ({n + 1}/{buckets}) in {time.monotonic() - t_bucket:.0f} s")
    return [row for rows in dups.values() for row in rows]


def overwritten_transactions(dup_rows: list[list]) -> list[list[int]]:
    """All but the latest transaction of every duplicated txid: [height, tx_index]."""
    by: dict[str, list] = {}
    for txid, h, ti in dup_rows:
        by.setdefault(txid, []).append((h, ti))
    return sorted([h, ti] for v in by.values() for h, ti in sorted(v)[:-1])


def spends_by_range(work: Path, con_args, range_size: int, group: int, log) -> None:
    """Step 4: re-partition the resolved spends by the 1 000-block range of the CREATED output."""
    files = sorted((work / "resolved").glob("bucket=*.parquet"))
    base = work / "spends_by_range"
    base.mkdir(parents=True, exist_ok=True)
    groups = [files[i:i + group] for i in range(0, len(files), group)]
    for gi, part in enumerate(groups):
        final = base / f"group={gi:04d}"
        if final.exists():
            continue
        tmp = base / f"group={gi:04d}.tmp"
        con = _duck(*con_args)
        con.execute(f"""
            COPY (SELECT *, created_height // {range_size} AS r
                  FROM read_parquet({_sql_list([str(p) for p in part])}))
            TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (r), OVERWRITE true)""")
        con.close()
        os.replace(tmp, final)
        log(f"spends by range: group {gi + 1}/{len(groups)}")


def lifecycle_ranges(root: Path, out: Path, work: Path, con_args, manifests: list[dict],
                     overwritten: list[list[int]], era_blocks: int, log) -> None:
    """Step 5: outputs LEFT JOIN spends per created range (+ input values per spending tx)."""
    life = out / "utxo_lifecycle"
    vals = work / "spent_values"
    life.mkdir(parents=True, exist_ok=True)
    vals.mkdir(parents=True, exist_ok=True)
    range_size = manifests[0]["end"] - manifests[0]["start"]
    bip30 = ", ".join(f"({h}, {t})" for h, t in overwritten) or "(-1, -1)"
    for n, m in enumerate(manifests):
        name = Path(m["files"]["outputs"]["file"]).stem
        target, vdir = life / f"{name}.parquet", vals / f"cr={name}"
        if target.exists() and vdir.exists():
            continue
        r = m["start"] // range_size
        spends = sorted(str(p) for p in (work / "spends_by_range").glob(f"group=*/r={r}/*.parquet"))
        con = _duck(*con_args)
        if spends:
            con.execute(f"CREATE TEMP TABLE s AS SELECT spent_height, spent_tx_index, input_index, "
                        f"created_height, created_tx_index, vout FROM "
                        f"read_parquet({_sql_list(spends)}, hive_partitioning = false)")
        else:
            con.execute("CREATE TEMP TABLE s (spent_height INTEGER, spent_tx_index INTEGER, "
                        "input_index INTEGER, created_height INTEGER, created_tx_index INTEGER, "
                        "vout INTEGER)")
        con.execute(f"""
            CREATE TEMP TABLE l AS
            SELECT o.height AS created_height, o.tx_index, o.vout, o.value_sats, o.script_type,
                   s.spent_height, s.spent_tx_index, s.input_index AS spent_input_index,
                   CASE WHEN o.height = 0 THEN 'genesis'
                        WHEN o.script_type = 'nulldata' THEN 'op_return'
                        WHEN octet_length(o.script_pubkey) > {MAX_SCRIPT_SIZE}
                             THEN 'oversized_script'
                        WHEN s.spent_height IS NULL
                             AND (o.height, o.tx_index) IN (VALUES {bip30})
                             THEN 'bip30_overwritten'
                   END AS unspendable
            FROM read_parquet('{root / m["files"]["outputs"]["file"]}') o
            LEFT JOIN s ON s.created_height = o.height AND s.created_tx_index = o.tx_index
                       AND s.vout = o.vout""")
        rows, spent, bad_order, bad_unsp = con.execute("""
            SELECT count(*), count(spent_height),
                   count(*) FILTER (WHERE spent_height < created_height OR
                       (spent_height = created_height AND spent_tx_index <= tx_index)),
                   count(*) FILTER (WHERE unspendable IS NOT NULL AND spent_height IS NOT NULL)
            FROM l""").fetchone()
        n_spends = con.execute("SELECT count(*) FROM s").fetchone()[0]
        expected = m["files"]["outputs"]["rows"]
        if rows != expected:
            raise UtxoError(f"range {name}: {rows - expected} output(s) spent more than once")
        if spent != n_spends:
            raise UtxoError(f"range {name}: {n_spends - spent} input(s) point to a missing output")
        if bad_order or bad_unsp:
            raise UtxoError(f"range {name}: {bad_order} spend(s) before creation, "
                            f"{bad_unsp} unspendable output(s) spent")
        vtmp = vals / f"cr={name}.tmp"
        con.execute(f"""
            COPY (SELECT spent_height, spent_tx_index, sum(value_sats)::BIGINT AS input_sats,
                         spent_height // {era_blocks} AS era
                  FROM l WHERE spent_height IS NOT NULL GROUP BY 1, 2)
            TO '{vtmp}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (era), OVERWRITE true)""")
        Path(vtmp).mkdir(exist_ok=True)  # a range without any spent output still gets its marker
        ltmp = life / f"{name}.parquet.tmp"
        con.execute(f"COPY (SELECT * FROM l ORDER BY created_height, tx_index, vout) TO '{ltmp}' "
                    "(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)")
        con.close()
        shutil.rmtree(vdir, ignore_errors=True)
        os.replace(vtmp, vdir)
        os.replace(ltmp, target)
        if (n + 1) % 25 == 0 or n + 1 == len(manifests):
            log(f"lifecycle: range {n + 1}/{len(manifests)}")


def fees_by_era(root: Path, out: Path, work: Path, con_args, manifests: list[dict],
                era_blocks: int, log) -> None:
    """Step 6: fee = sum of the spent outputs' values - the transaction's own outputs."""
    fees = out / "tx_fees"
    fees.mkdir(parents=True, exist_ok=True)
    eras = sorted({m["start"] // era_blocks for m in manifests})
    for e in eras:
        target = fees / f"era={e:02d}.parquet"
        if target.exists():
            continue
        tx = [str(root / m["files"]["transactions"]["file"]) for m in manifests
              if m["start"] // era_blocks == e]
        vals = sorted(str(p) for p in (work / "spent_values").glob(f"cr=*/era={e}/*.parquet"))
        con = _duck(*con_args)
        if vals:
            con.execute(f"CREATE TEMP TABLE iv AS SELECT spent_height, spent_tx_index, "
                        f"sum(input_sats)::BIGINT AS input_sats FROM "
                        f"read_parquet({_sql_list(vals)}, hive_partitioning = false) GROUP BY 1, 2")
        else:
            con.execute("CREATE TEMP TABLE iv (spent_height INTEGER, spent_tx_index INTEGER, "
                        "input_sats BIGINT)")
        tmp = fees / f"era={e:02d}.parquet.tmp"
        con.execute(f"""
            COPY (SELECT t.height, t.tx_index, iv.input_sats, t.output_sats,
                         iv.input_sats - t.output_sats AS fee_sats
                  FROM read_parquet({_sql_list(tx)}) t
                  LEFT JOIN iv ON iv.spent_height = t.height AND iv.spent_tx_index = t.tx_index
                  WHERE NOT t.is_coinbase ORDER BY t.height, t.tx_index)
            TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
        missing, negative = con.execute(
            f"SELECT count(*) FILTER (WHERE input_sats IS NULL), "
            f"count(*) FILTER (WHERE fee_sats < 0) FROM read_parquet('{tmp}')").fetchone()
        con.close()
        if missing or negative:
            Path(tmp).unlink()
            raise UtxoError(f"era {e}: {missing} tx without inputs, {negative} negative fee(s)")
        os.replace(tmp, target)
        log(f"fees: era {e + 1 - eras[0]}/{len(eras)}")


def summarize(root: Path, out: Path, con_args, manifests: list[dict]) -> dict:
    """Step 7: totals and cross-dataset identities; raises on any mismatch."""
    con = _duck(*con_args)
    life = f"read_parquet('{out / 'utxo_lifecycle'}/*.parquet')"
    groups = con.execute(f"""
        SELECT coalesce(unspendable, 'spendable') AS kind, spent_height IS NULL AS unspent,
               count(*), sum(value_sats)::HUGEINT FROM {life} GROUP BY 1, 2""").fetchall()
    outputs = sum(g[2] for g in groups)
    unspent = {g[0]: {"count": g[2], "sats": int(g[3])} for g in groups if g[1]}
    spent_n = sum(g[2] for g in groups if not g[1])
    fees = f"read_parquet('{out / 'tx_fees'}/*.parquet')"
    n_fee_tx, total_fees = con.execute(
        f"SELECT count(*), coalesce(sum(fee_sats), 0)::HUGEINT FROM {fees}").fetchone()
    blocks = f"read_parquet('{root / 'blocks'}/*.parquet')"
    n_blocks, cb_out, subsidy = con.execute(
        f"SELECT count(*), sum(coinbase_out_sats)::HUGEINT, sum(subsidy_sats)::HUGEINT "
        f"FROM {blocks}").fetchone()
    over = con.execute(f"""
        SELECT count(*) FROM {blocks} b
        LEFT JOIN (SELECT height, sum(fee_sats)::HUGEINT AS f FROM {fees} GROUP BY 1) x
               USING (height)
        WHERE b.coinbase_out_sats > b.subsidy_sats + coalesce(x.f, 0)""").fetchone()[0]
    con.close()
    exp_out = sum(m["files"]["outputs"]["rows"] for m in manifests)
    exp_in = sum(m["files"]["inputs"]["rows"] for m in manifests) - n_blocks
    exp_tx = sum(m["files"]["transactions"]["rows"] for m in manifests) - n_blocks
    unspent_sats = sum(v["sats"] for v in unspent.values())
    checks = {
        "lifecycle rows = exported outputs": outputs == exp_out,
        "spent outputs = non-coinbase inputs": spent_n == exp_in,
        "fee rows = non-coinbase transactions": n_fee_tx == exp_tx,
        "unspent value = coinbase outputs - fees": unspent_sats == int(cb_out) - int(total_fees),
        "coinbase <= subsidy + fees in every block": over == 0,
    }
    done = {"schema_version": SCHEMA_VERSION, "tip_height": manifests[-1]["end"] - 1,
            "outputs": outputs, "spent_outputs": spent_n, "unspent": unspent,
            "unspent_sats_total": unspent_sats, "fee_transactions": n_fee_tx,
            "total_fees_sats": int(total_fees), "coinbase_out_sats": int(cb_out),
            "subsidy_sats": int(subsidy),
            "unclaimed_sats": int(subsidy) + int(total_fees) - int(cb_out), "checks": checks}
    failed = [k for k, ok in checks.items() if not ok]
    if failed:
        raise UtxoError(f"summary checks failed: {failed}; numbers: {json.dumps(done)}")
    return done


def build(root: Path, out: Path, *, buckets: int = 256, chunk_ranges: int = 20,
          bucket_group: int = 16, era_ranges: int = 50, memory_limit: str = "24GB",
          threads: int = 8, log=print) -> dict:
    t0 = time.monotonic()
    manifests = load_manifests(root)
    range_size = manifests[0]["end"] - manifests[0]["start"]
    era_blocks = range_size * era_ranges
    work = out / "_work"
    work.mkdir(parents=True, exist_ok=True)
    _clean(work)
    con_args = (memory_limit, threads, work / "duckdb_tmp")
    k = _prefix_len(buckets)
    tx_files = [str(root / m["files"]["transactions"]["file"]) for m in manifests]
    in_files = [str(root / m["files"]["inputs"]["file"]) for m in manifests]
    _bucket_pass(con_args, tx_files, TX_SELECT, out / "tx_index", k, chunk_ranges, "tx index", log)
    _bucket_pass(con_args, in_files, IN_SELECT, work / "inputs", k, chunk_ranges, "inputs", log)
    dup_rows = resolve_buckets(out, work, con_args, buckets, log)
    overwritten = overwritten_transactions(dup_rows)
    (out / "bip30_overwritten.json").write_text(json.dumps(
        {"duplicate_txids": dup_rows, "overwritten": overwritten}, indent=1), encoding="utf-8")
    spends_by_range(work, con_args, range_size, bucket_group, log)
    lifecycle_ranges(root, out, work, con_args, manifests, overwritten, era_blocks, log)
    fees_by_era(root, out, work, con_args, manifests, era_blocks, log)
    done = summarize(root, out, con_args, manifests)
    done.update({"seconds": round(time.monotonic() - t0, 1), "ranges": len(manifests),
                 "duplicate_txids": len({r[0] for r in dup_rows}),
                 "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
    (out / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    return done
