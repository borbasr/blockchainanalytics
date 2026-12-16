"""PHASE 1e: de-duplicated output scripts (+ derived addresses) from the normalized outputs.

Input: `<root>/outputs/*.parquet` written by parquet_export (only ranges with a manifest).
Output: `<out>/scripts/part-NNNNN.parquet`, one row per distinct scriptPubKey:
  script_sha256 (binary 32, sha256 of the script bytes – the join key), script_pubkey (exact
  bytes), script_type, address (NULL where no unambiguous address exists: P2PK, bare multisig,
  OP_RETURN, non-standard), first_seen_height, last_seen_height (as an output), n_outputs,
  total_received_sats.
Addresses are a property of the script (one standard address <-> exactly one script), so the
"addresses" view is `scripts WHERE address IS NOT NULL`; a P2PK key and the P2PKH of the same
key stay two different scripts (master prompt §4: the script is the authoritative unit).
Bounded memory (the single 4-billion-row GROUP BY ran out of memory on 2026-11-06):
  1. bucket – outputs are re-written, chunk by chunk, into buckets by the first hex digits of the
     script's sha256 (`_work/buckets/chunk=N/bucket=XX/`);
  2. group – one DuckDB GROUP BY per bucket (`_work/grouped/bucket=XX.parquet`);
  3. addresses – derived per bucket in parallel worker processes (`scripts/part-XX.parquet`).
Every step resumes: finished chunks / buckets / parts are skipped, half-written ones are `.tmp`.
Deterministic: buckets in hex order, rows inside ordered by (first_seen_height, script_sha256).
`_done.json` closes the run (sum of n_outputs = exported outputs is checked).
"""
from __future__ import annotations

import json
import multiprocessing
import os
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from blockchain.bitcoin import script as sc


def _manifested_outputs(root: Path) -> list[str]:
    names = {p.stem for p in (root / "_manifest").glob("*.json")}
    files = sorted(str(p) for p in (root / "outputs").glob("*.parquet") if p.stem in names)
    if not files:
        raise SystemExit(f"no exported ranges with a manifest under {root}")
    return files


def _duck(memory_limit: str, threads: int, tmp: Path):
    import duckdb

    con = duckdb.connect()
    con.execute(f"SET memory_limit = '{memory_limit}'")
    con.execute(f"SET threads = {int(threads)}")
    con.execute(f"SET temp_directory = '{tmp}'")
    con.execute("SET preserve_insertion_order = false")
    return con


def _sql_list(files: list[str]) -> str:
    return "[" + ", ".join("'" + f.replace("'", "''") + "'" for f in files) + "]"


def _prefix_len(buckets: int) -> int:
    if buckets not in (16, 256):
        raise ValueError("buckets must be 16 or 256 (first 1 or 2 hex digits of the sha256)")
    return 1 if buckets == 16 else 2


def clean_failed_run(work: Path) -> None:
    """Drop what an interrupted run left in OUR work dir: spill files, *.tmp, old-layout parts."""
    import shutil

    shutil.rmtree(work / "duckdb_tmp", ignore_errors=True)
    for p in list(work.rglob("*.tmp")):
        if p.is_dir():
            shutil.rmtree(p, ignore_errors=True)
        else:
            p.unlink(missing_ok=True)
    grouped = work / "grouped"
    if grouped.exists():
        for p in grouped.iterdir():  # the single-query layout of the first (OOM) run
            if not p.name.startswith("bucket="):
                p.unlink()


def bucket_outputs(root: Path, work: Path, *, buckets: int = 256, chunk_ranges: int = 50,
                   memory_limit: str = "24GB", threads: int = 8, log=print) -> int:
    """Step 1: outputs -> work/buckets/chunk=NNNNN/bucket=XX/*.parquet, chunk by chunk.

    Each chunk of `chunk_ranges` exported ranges is written to a temporary directory and renamed
    when complete, so a finished chunk is never read again on a restart.
    """
    files = _manifested_outputs(root)
    k = _prefix_len(buckets)
    base = work / "buckets"
    base.mkdir(parents=True, exist_ok=True)
    chunks = [files[i:i + chunk_ranges] for i in range(0, len(files), chunk_ranges)]
    for ci, chunk in enumerate(chunks):
        final = base / f"chunk={ci:05d}"
        if final.exists():
            continue
        tmp = base / f"chunk={ci:05d}.tmp"
        con = _duck(memory_limit, threads, work / "duckdb_tmp")
        con.execute(f"""
            COPY (
              SELECT substr(sha256(script_pubkey), 1, {k}) AS bucket,
                     unhex(sha256(script_pubkey)) AS script_sha256, script_pubkey, script_type,
                     height, value_sats
              FROM read_parquet({_sql_list(chunk)})
            ) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (bucket),
                          OVERWRITE true)""")
        con.close()
        os.replace(tmp, final)
        log(f"bucketed chunk {ci + 1}/{len(chunks)} ({len(chunk)} ranges)")
    return len(chunks)


def group_buckets(work: Path, *, buckets: int = 256, memory_limit: str = "24GB",
                  threads: int = 8, log=print) -> int:
    """Step 2: per bucket GROUP BY script_sha256 -> work/grouped/bucket=XX.parquet."""
    k = _prefix_len(buckets)
    grouped = work / "grouped"
    grouped.mkdir(parents=True, exist_ok=True)
    total = 0
    names = [format(i, f"0{k}x") for i in range(buckets)]
    for i, b in enumerate(names):
        target = grouped / f"bucket={b}.parquet"
        if not target.exists():
            parts = sorted(str(p) for p in (work / "buckets").glob(f"chunk=*/bucket={b}/*.parquet")
                           if ".tmp" not in str(p))
            if not parts:
                continue
            tmp = grouped / f"bucket={b}.parquet.tmp"
            con = _duck(memory_limit, threads, work / "duckdb_tmp")
            con.execute(f"""
                COPY (
                  SELECT script_sha256, any_value(script_pubkey) AS script_pubkey,
                         any_value(script_type) AS script_type,
                         min(height) AS first_seen_height, max(height) AS last_seen_height,
                         count(*) AS n_outputs, sum(value_sats)::BIGINT AS total_received_sats
                  FROM read_parquet({_sql_list(parts)}, hive_partitioning = false)
                  GROUP BY script_sha256
                  ORDER BY first_seen_height, script_sha256
                ) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 1000000)""")
            con.close()
            os.replace(tmp, target)
            log(f"grouped bucket {b} ({i + 1}/{buckets})")
        import pyarrow.parquet as pq

        total += pq.ParquetFile(target).metadata.num_rows
    return total


COLUMNS = ["script_sha256", "script_pubkey", "script_type", "address", "first_seen_height",
           "last_seen_height", "n_outputs", "total_received_sats"]


def _with_addresses(src: str, dst: str, batch_rows: int = 1 << 20) -> int:
    """Stream one grouped file in batches (bounded memory) and add the derived address."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    tmp = dst + ".tmp"
    writer = None
    n = 0
    try:
        for batch in pq.ParquetFile(src).iter_batches(batch_size=batch_rows):
            scripts = batch.column("script_pubkey").to_pylist()
            kinds = batch.column("script_type").to_pylist()
            addresses = []
            for s, k in zip(scripts, kinds, strict=True):
                info = sc.classify(s)
                if info.script_type != k:  # consistency with the export's classification
                    raise ValueError(f"script type changed for {s.hex()}: {k}")
                addresses.append(info.address)
            table = pa.Table.from_batches([batch]).append_column(
                "address", pa.array(addresses, pa.string())).select(COLUMNS)
            if writer is None:
                writer = pq.ParquetWriter(tmp, table.schema, compression="zstd")
            writer.write_table(table, row_group_size=1 << 20)
            n += table.num_rows
        if writer is not None:
            writer.close()
            os.replace(tmp, dst)
    except BaseException:
        if writer is not None:
            writer.close()
        Path(tmp).unlink(missing_ok=True)
        raise
    return n


def add_addresses(work: Path, out: Path, *, workers: int = 8) -> int:
    """Step 3: derive addresses bucket by bucket (parallel) -> out/scripts/part-XX.parquet"""
    import pyarrow.parquet as pq

    parts = sorted((work / "grouped").glob("bucket=*.parquet"))
    target = out / "scripts"
    target.mkdir(parents=True, exist_ok=True)
    jobs = [(str(p), str(target / f"part-{p.stem.split('=', 1)[1]}.parquet")) for p in parts]
    todo = [j for j in jobs if not Path(j[1]).exists()]
    # spawn, not fork: the parent has used DuckDB threads
    ctx = multiprocessing.get_context("spawn")
    if todo:
        with ProcessPoolExecutor(max_workers=workers, mp_context=ctx) as pool:
            list(pool.map(_with_addresses, *zip(*todo, strict=True)))
    return sum(pq.ParquetFile(d).metadata.num_rows for _, d in jobs)


def build(root: Path, out: Path, *, buckets: int = 256, chunk_ranges: int = 50,
          memory_limit: str = "24GB", threads: int = 8, workers: int = 8, log=print) -> dict:
    """Bucket -> group -> addresses; every step resumes where an interrupted run stopped."""
    import duckdb

    t0 = time.monotonic()
    work = out / "_work"
    work.mkdir(parents=True, exist_ok=True)
    clean_failed_run(work)
    n_chunks = bucket_outputs(root, work, buckets=buckets, chunk_ranges=chunk_ranges,
                              memory_limit=memory_limit, threads=threads, log=log)
    t1 = time.monotonic()
    n_grouped = group_buckets(work, buckets=buckets, memory_limit=memory_limit,
                              threads=threads, log=log)
    t2 = time.monotonic()
    n = add_addresses(work, out, workers=workers)
    if n != n_grouped:
        raise RuntimeError(f"row count changed between steps: {n_grouped} -> {n}")
    manifests = [json.loads(m.read_text(encoding="utf-8"))
                 for m in (root / "_manifest").glob("*.json")]
    expected_outputs = sum(m["files"]["outputs"]["rows"] for m in manifests)
    con = duckdb.connect()
    got_outputs, got_sats = con.execute(
        f"SELECT sum(n_outputs), sum(total_received_sats) FROM "
        f"read_parquet('{out / 'scripts'}/*.parquet')").fetchone()
    con.close()
    if got_outputs != expected_outputs:
        raise RuntimeError(f"outputs in scripts {got_outputs} != exported {expected_outputs}")
    done = {"distinct_scripts": n, "outputs": int(got_outputs), "total_sats": int(got_sats),
            "buckets": buckets, "chunks": n_chunks, "inputs": len(manifests),
            "bucket_seconds": round(t1 - t0, 1), "group_seconds": round(t2 - t1, 1),
            "address_seconds": round(time.monotonic() - t2, 1),
            "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    (out / "_done.json").write_text(json.dumps(done, indent=1), encoding="utf-8")
    return done
