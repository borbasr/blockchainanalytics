"""PHASE 5b-1 inputs: the spent outputs of every transaction with their script ids, and the
CoinJoin flags (L0). Files only; resumable; nothing existing is changed.

  <entities>/tx_inputs/<range>.parquet      one row per spent output, by SPENDING height range:
      spent_height, spent_tx_index, spent_input_index, script_id, value_sats
      (sorted by these three keys) – built by pairing utxo_lifecycle and output_scripts, which
      hold the same rows in the same order (the keys are compared, a difference stops the run)
  <entities>/coinjoin_flags/<range>.parquet transactions excluded from merging:
      height, tx_index, rule, n_in, n_scripts, n_out, n_equal

L0 rule v1 (`coinjoin-shape/1`), deliberately conservative – a missed merge is cheaper than a
wrong one:
  equal_outputs  the most frequent output value occurs n_equal >= 3 times, the transaction has
                 at least n_equal different input scripts, and at most 2 * n_equal outputs
                 (every participant gets one equal output and at most one change)
  many_to_many   at least 50 inputs and at least 50 outputs
Checks: inputs per range = sum of n_in of the exported non-coinbase transactions.
"""
from __future__ import annotations

import json
import multiprocessing
import os
import shutil
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

SCHEMA_VERSION = "entity-inputs/1"
L0_RULE = "coinjoin-shape/1"
CHUNK = 10                 # created ranges shuffled together
MIN_EQUAL = 3
MANY = 50
KEYS = ("created_height", "tx_index", "vout")


class InputsError(RuntimeError):
    """A consistency check failed; the run stops."""


def _shuffle_chunk(utxo: str, ent: str, names: list[str], size: int, target: str) -> int:
    """Spent outputs of some created ranges -> <target>/sr=<spending range>/*.parquet."""
    import duckdb
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    parts = []
    for name in names:
        life = pq.read_table(Path(utxo) / "utxo_lifecycle" / name, columns=[
            *KEYS, "value_sats", "spent_height", "spent_tx_index", "spent_input_index"])
        ids = pq.read_table(Path(ent) / "output_scripts" / name)
        if life.num_rows != ids.num_rows or not all(
                pc.all(pc.equal(life.column(k), ids.column(k))).as_py() is not False
                for k in KEYS):
            raise InputsError(f"{name}: utxo_lifecycle and output_scripts rows do not pair up")
        t = life.append_column("script_id", ids.column("script_id"))
        parts.append(t.filter(pc.is_valid(t.column("spent_height"))))
    spent = pa.concat_tables(parts)  # noqa: F841  (read by DuckDB below)
    tmp = Path(target + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    con = duckdb.connect()
    con.execute("SET threads = 2")
    con.execute(f"""
        COPY (SELECT spent_height, spent_tx_index, spent_input_index, script_id, value_sats,
                     spent_height // {size} AS sr FROM spent)
        TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (sr))""")
    con.close()
    tmp.mkdir(parents=True, exist_ok=True)       # a chunk without any spent output
    os.replace(tmp, target)
    return spent.num_rows


def _finish_range(args: tuple) -> dict:
    """One spending range: sorted tx_inputs file, CoinJoin flags, counts."""
    import duckdb

    root, utxo, ent, work, name, sr, tx_file = args
    ent_p = Path(ent)
    target = ent_p / "tx_inputs" / name
    flags = ent_p / "coinjoin_flags" / name
    con = duckdb.connect()
    con.execute("SET threads = 2")
    if not target.exists():
        files = sorted(str(p) for p in Path(work).glob(f"chunk=*/sr={sr}/*.parquet"))
        src = (f"read_parquet({files})" if files else
               "(SELECT NULL::INT AS spent_height, NULL::INT AS spent_tx_index, "
               "NULL::INT AS spent_input_index, NULL::BIGINT AS script_id, "
               "NULL::BIGINT AS value_sats WHERE false)")
        tmp = str(target) + ".tmp"
        con.execute(f"""
            COPY (SELECT spent_height::INT AS spent_height, spent_tx_index::INT AS spent_tx_index,
                         spent_input_index::INT AS spent_input_index,
                         script_id::BIGINT AS script_id, value_sats::BIGINT AS value_sats
                  FROM {src} ORDER BY 1, 2, 3)
            TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
        os.replace(tmp, target)
    n_inputs, sats = con.execute(
        f"SELECT count(*), coalesce(sum(value_sats), 0)::HUGEINT FROM read_parquet('{target}')"
    ).fetchone()
    expected = con.execute(
        f"SELECT coalesce(sum(n_in), 0) FROM read_parquet('{Path(root) / tx_file}') "
        "WHERE NOT is_coinbase").fetchone()[0]
    if not flags.exists():
        tmp = str(flags) + ".tmp"
        con.execute(f"""
            COPY (
              WITH i AS (SELECT spent_height AS height, spent_tx_index AS tx_index,
                                count(*) AS n_in, count(DISTINCT script_id) AS n_scripts
                         FROM read_parquet('{target}') GROUP BY 1, 2),
                   v AS (SELECT created_height AS height, tx_index, value_sats, count(*) AS c
                         FROM read_parquet('{Path(utxo) / 'utxo_lifecycle' / name}')
                         GROUP BY 1, 2, 3),
                   o AS (SELECT height, tx_index, sum(c) AS n_out, max(c) AS n_equal
                         FROM v GROUP BY 1, 2)
              SELECT i.height::INT AS height, i.tx_index::INT AS tx_index,
                     CASE WHEN o.n_equal >= {MIN_EQUAL} AND i.n_scripts >= o.n_equal
                               AND o.n_out <= 2 * o.n_equal THEN 'equal_outputs'
                          ELSE 'many_to_many' END AS rule,
                     i.n_in::INT AS n_in, i.n_scripts::INT AS n_scripts,
                     o.n_out::INT AS n_out, o.n_equal::INT AS n_equal
              FROM i JOIN o USING (height, tx_index)
              WHERE (o.n_equal >= {MIN_EQUAL} AND i.n_scripts >= o.n_equal
                     AND o.n_out <= 2 * o.n_equal)
                 OR (i.n_in >= {MANY} AND o.n_out >= {MANY})
              ORDER BY 1, 2)
            TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)""")
        os.replace(tmp, flags)
    n_flag, n_multi = con.execute(f"""
        SELECT (SELECT count(*) FROM read_parquet('{flags}')),
               (SELECT count(*) FROM (SELECT 1 FROM read_parquet('{target}')
                                      GROUP BY spent_height, spent_tx_index
                                      HAVING count(DISTINCT script_id) > 1))""").fetchone()
    con.close()
    return {"range": name, "inputs": int(n_inputs), "expected": int(expected),
            "input_sats": int(sats), "flagged": int(n_flag), "multi_script_txs": int(n_multi)}


def build(root: Path, utxo: Path, ent: Path, *, workers: int = 8, log=print) -> dict:
    """tx_inputs/ and coinjoin_flags/ for every exported range; returns the totals."""
    from blockchain.bitcoin.utxo import load_manifests

    done_file = ent / "tx_inputs" / "_done.json"
    if done_file.exists():
        return json.loads(done_file.read_text(encoding="utf-8"))
    manifests = load_manifests(root)
    size = manifests[0]["end"] - manifests[0]["start"]
    names = [Path(m["files"]["outputs"]["file"]).name for m in manifests]
    for d in ("tx_inputs", "coinjoin_flags"):
        (ent / d).mkdir(parents=True, exist_ok=True)
        for p in (ent / d).glob("*.tmp"):
            p.unlink()
    work = ent / "tx_inputs_work"
    work.mkdir(exist_ok=True)
    chunks = [names[i:i + CHUNK] for i in range(0, len(names), CHUNK)]
    todo = [(n, c) for n, c in enumerate(chunks) if not (work / f"chunk={n:04d}").exists()]
    finished = all((ent / "tx_inputs" / n).exists() for n in names)
    ctx = multiprocessing.get_context("spawn")  # DuckDB threads and fork do not mix
    with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
        if todo and not finished:
            futures = [pool.submit(_shuffle_chunk, str(utxo), str(ent), c, size,
                                   str(work / f"chunk={n:04d}")) for n, c in todo]
            for k, f in enumerate(futures, 1):
                f.result()
                if k % 10 == 0 or k == len(futures):
                    log(f"inputs: shuffled chunk {k}/{len(futures)}")
        jobs = [(str(root), str(utxo), str(ent), str(work), name, m["start"] // size,
                 m["files"]["transactions"]["file"])
                for name, m in zip(names, manifests, strict=True)]
        stats = []
        for k, s in enumerate(pool.map(_finish_range, jobs, chunksize=4), 1):
            stats.append(s)
            if k % 50 == 0 or k == len(jobs):
                log(f"inputs: range {k}/{len(jobs)}")
    bad = [s["range"] for s in stats if s["inputs"] != s["expected"]]
    if bad:
        raise InputsError(f"inputs differ from the exported transactions in {len(bad)} "
                          f"range(s), first: {bad[:3]}")
    done = {"schema_version": SCHEMA_VERSION, "l0_rule": L0_RULE, "ranges": len(stats),
            "inputs": sum(s["inputs"] for s in stats),
            "input_sats": sum(s["input_sats"] for s in stats),
            "flagged_txs": sum(s["flagged"] for s in stats),
            "multi_script_txs": sum(s["multi_script_txs"] for s in stats),
            "checks": {"inputs per range = exported non-coinbase inputs": True}}
    shutil.rmtree(work)
    done_file.write_text(json.dumps(done, indent=1), encoding="utf-8")
    return done
