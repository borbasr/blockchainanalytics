# PHASE 2 – UTXO engine (spend resolution, lifecycle, fees)

Approved 2026-11-10. Code: `blockchain/bitcoin/utxo.py`, CLI `scripts/bitcoin_utxo.py`,
launcher `scripts/bitcoin_utxo_run.sh`, Core comparison `scripts/bitcoin_utxo_verify.py`
(run it through `bash /opt/node1/scripts/bitcoin_utxo_verify.sh [stamp]` – `python -m scripts.…`
only works with `/opt/node1` as the working directory).
Input: the verified export `/data/lake/normalized/bitcoin` (heights 0 … 973 999). Files only;
PostgreSQL gets aggregates later (hybrid storage, design decision 2026-11-06).

## Keys
Transaction = (height, tx_index); output = (height, tx_index, vout). The 32-byte txid is kept
only in `tx_index` (txid → position), which later hourly updates use to resolve new inputs.

## Datasets under `/data/lake/normalized/bitcoin_utxo/<date>/`
| Path | Row | Columns |
|---|---|---|
| `tx_index/chunk=N/bucket=XX/` | transaction | txid (binary 32, display order), height, tx_index; bucket = first 2 hex digits of the txid |
| `utxo_lifecycle/<start>_<end>.parquet` | output, by created range | created_height, tx_index, vout, value_sats, script_type, spent_height, spent_tx_index, spent_input_index (NULL = unspent at the export tip), unspendable |
| `tx_fees/era=EE.parquet` | non-coinbase transaction (50 000-block eras) | height, tx_index, input_sats, output_sats, fee_sats |
| `bip30_overwritten.json` | – | duplicated txids and the overwritten (earlier) transactions |
| `_done.json` | – | totals, check results, timings |
| `_work/` | – | intermediate buckets (inputs, resolved spends, spends by range, spent values); not part of the dataset |

`unspendable` (same definition as Bitcoin Core's UTXO set): `genesis` (the genesis coinbase),
`op_return` (script starts with OP_RETURN), `oversized_script` (> 10 000 bytes),
`bip30_overwritten` (an unspent output of a transaction whose txid was created again later).

## Queries
- UTXO set at height H: `created_height <= H AND (spent_height IS NULL OR spent_height > H)`
  (and `unspendable IS NULL` for the spendable set).
- Coin age / lifespan: block times from `bitcoin/blocks` joined on created_height / spent_height.
- Fee of a transaction: `tx_fees`; of a block: sum over its transactions.

## Steps (each resumable, bounded memory – DuckDB 24 GB / 8 threads)
1. `tx index` – transactions bucketed by txid, 20 ranges per chunk.
2. `inputs` – non-coinbase inputs bucketed by prev_txid.
3. `resolved bucket XX` – input ⋈ tx_index per bucket; an input spends the latest earlier
   transaction with that txid (BIP30); unresolved input → error.
4. `spends by range` – re-partition by the created 1 000-block range.
5. `lifecycle` – outputs LEFT JOIN spends per range; checks: no output spent twice, no spend
   pointing to a missing output, no spend before creation, no unspendable output spent.
6. `fees` – per era; checks: every non-coinbase transaction has inputs, no negative fee.
7. Summary checks → `_done.json`: lifecycle rows = exported outputs; spent outputs = non-coinbase
   inputs; fee rows = non-coinbase transactions; **unspent value = coinbase outputs − fees**;
   coinbase ≤ subsidy + fees in every block.

## Independent check against Bitcoin Core
`coinstatsindex=1` (in `deploy/bitcoin/bitcoin.conf`) lets Core answer
`gettxoutsetinfo none <height> true` for any height. `scripts/bitcoin_utxo_verify.py` compares, at
the export tip: unspent spendable output count = `txouts`, their value = `total_amount`,
unspendable value (genesis + OP_RETURN + oversized + BIP30 + unclaimed miner rewards) =
`total_unspendable_amount`.

## Later (separate approvals)
Hourly updates append `spend_deltas` (resolved with `tx_index`) instead of rewriting lifecycle
files; a rewritable layer holds blocks with < 100 confirmations; periodic compaction.
script_id on outputs (join with the scripts dataset) before PHASE 5.
