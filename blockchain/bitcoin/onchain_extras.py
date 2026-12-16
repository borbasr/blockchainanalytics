"""PHASE 4b inputs that the PHASE 3 aggregates lack (files only; nothing existing is changed).

Written next to the PHASE 3 files of an output directory:
  cohort_value_1d.parquet  (cd, sd, sats, value_e16): value at spending (satoshi x price of the
                           spending block) of the coins created on day cd and spent on day sd.
                           With the cost in cohort_matrix_1d.parquet it gives SOPR by coin age.
  hash_work_1d.parquet     (day_n, work, n_blocks, last_bits): expected number of hashes behind
                           the day's blocks (sum of 2^256 / (target + 1)) – the hash-rate input.

`build_extras` reads the UTXO lifecycle once (per exported range, resumable under `extras/`) and
the exported block headers; it is called by the batch build and can be run on an existing output
(scripts/bitcoin_onchain_extras.py). The follower continues both from its own tail.
"""
from __future__ import annotations

import os
from decimal import Decimal
from pathlib import Path

from blockchain.bitcoin.onchain import OnchainError, _atomic_copy
from blockchain.bitcoin.scripts_dataset import _duck


def block_work(bits: int) -> int:
    """Expected hashes to find a block with this compact target (Bitcoin Core's GetBlockProof)."""
    exponent, mantissa = bits >> 24, bits & 0x007FFFFF
    if bits & 0x00800000 or mantissa == 0:
        raise OnchainError(f"invalid compact target {bits:#x}")
    target = mantissa >> (8 * (3 - exponent)) if exponent <= 3 else mantissa << (8 * (exponent - 3))
    return (1 << 256) // (target + 1)


def build_cohort_value(utxo: Path, out: Path, con_args, manifests: list[dict], log) -> None:
    """Per exported range (resumable), then merged: spent value per (created day, spent day)."""
    parts = out / "extras" / "value"
    parts.mkdir(parents=True, exist_ok=True)
    prices = out / "block_prices.parquet"
    for n, m in enumerate(manifests):
        name = Path(m["files"]["outputs"]["file"]).stem
        target = parts / f"{name}.parquet"
        if not target.exists():
            con = _duck(*con_args)
            con.execute(f"CREATE TEMP TABLE p AS SELECT height, day_n, price_e8 "
                        f"FROM read_parquet('{prices}')")
            _atomic_copy(con, f"""
                SELECT pc.day_n AS cd, ps.day_n AS sd, sum(l.value_sats)::BIGINT AS sats,
                       sum(l.value_sats::HUGEINT * ps.price_e8)::DECIMAL(38, 0) AS value_e16,
                       count(*) FILTER (WHERE ps.price_e8 IS NULL) AS n_unpriced
                FROM read_parquet('{utxo / 'utxo_lifecycle' / (name + '.parquet')}') l
                JOIN p pc ON pc.height = l.created_height
                JOIN p ps ON ps.height = l.spent_height
                WHERE l.spent_height IS NOT NULL AND l.unspendable IS NULL
                GROUP BY 1, 2""", target)
            con.close()
        if (n + 1) % 25 == 0 or n + 1 == len(manifests):
            log(f"extras: spent value, range {n + 1}/{len(manifests)}")
    con = _duck(*con_args)
    merged = out / "cohort_value_1d.parquet"
    _atomic_copy(con, f"""
        SELECT cd, sd, sum(sats)::BIGINT AS sats, sum(value_e16)::DECIMAL(38, 0) AS value_e16,
               sum(n_unpriced) AS n_unpriced
        FROM read_parquet('{parts}/*.parquet') GROUP BY 1, 2 ORDER BY 1, 2""", merged)
    bad_pairs = con.execute(f"""
        SELECT count(*) FROM read_parquet('{merged}') v
        FULL JOIN read_parquet('{out / 'cohort_matrix_1d.parquet'}') m USING (cd, sd)
        WHERE v.sats IS DISTINCT FROM m.sats""").fetchone()[0]
    bad_days = con.execute(f"""
        SELECT count(*) FROM
          (SELECT sd, sum(value_e16::HUGEINT) AS v FROM read_parquet('{merged}') GROUP BY 1) a
        FULL JOIN
          (SELECT day_n AS sd, sum(spent_sats::HUGEINT * price_e8) AS v
           FROM read_parquet('{out / 'block_flows.parquet'}') GROUP BY 1 HAVING sum(spent_sats) > 0
          ) b USING (sd)
        WHERE a.v IS DISTINCT FROM b.v""").fetchone()[0]
    con.close()
    if bad_pairs or bad_days:
        merged.unlink()
        raise OnchainError(f"cohort value does not match the PHASE 3 aggregates: {bad_pairs} "
                           f"(created day, spent day) pair(s), {bad_days} day(s) differ")
    log("extras: cohort_value_1d.parquet written (sats = cohort matrix, value = block flows)")


def write_hash_work(rows: list[tuple[int, int, int, int]], target: Path) -> None:
    """rows: (day_n, work, n_blocks, last_bits), one per day, in day order."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    cols = list(zip(*rows, strict=True)) if rows else [[], [], [], []]
    table = pa.table({"day_n": pa.array(cols[0], pa.int32()),
                      "work": pa.array([Decimal(w) for w in cols[1]], pa.decimal128(38, 0)),
                      "n_blocks": pa.array(cols[2], pa.int32()),
                      "last_bits": pa.array(cols[3], pa.int64())})
    tmp = target.with_name(target.name + ".tmp")
    pq.write_table(table, tmp, compression="zstd")
    os.replace(tmp, target)


def daily_work(blocks) -> list[tuple[int, int, int, int]]:
    """(day_n, bits) per block in height order -> (day_n, work, n_blocks, last_bits) per day."""
    days: dict[int, list[int]] = {}
    for day_n, bits in blocks:
        acc = days.setdefault(int(day_n), [0, 0, 0])
        acc[0] += block_work(int(bits))
        acc[1] += 1
        acc[2] = int(bits)
    return [(d, *v) for d, v in sorted(days.items())]


def build_hash_work(root: Path, out: Path, con_args, log) -> None:
    con = _duck(*con_args)
    blocks = con.execute(f"""
        SELECT p.day_n, b.bits FROM read_parquet('{root / 'blocks'}/*.parquet') b
        JOIN read_parquet('{out / 'block_prices.parquet'}') p USING (height)
        ORDER BY b.height""").fetchall()
    n_prices = con.execute(f"SELECT count(*) FROM read_parquet('{out / 'block_prices.parquet'}')"
                           ).fetchone()[0]
    con.close()
    if len(blocks) != n_prices:
        raise OnchainError(f"{len(blocks)} exported block headers for {n_prices} priced blocks")
    rows = daily_work(blocks)
    write_hash_work(rows, out / "hash_work_1d.parquet")
    log(f"extras: hash_work_1d.parquet written ({len(rows)} days, {len(blocks)} blocks)")


def build_extras(root: Path, utxo: Path, out: Path, con_args, manifests: list[dict],
                 log=print) -> None:
    build_cohort_value(utxo, out, con_args, manifests, log)
    build_hash_work(root, out, con_args, log)
