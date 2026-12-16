# Node1 – Bitcoin on-chain analytics and market data platform (showcase)

A curated excerpt of **Node1**, a self-hosted data platform that indexes the full Bitcoin
blockchain from its own Bitcoin Core node, clusters addresses into wallet groups, values every
coin at the price of the day it moved, and publishes the results to Grafana. Market data
(minute candles from several exchanges) feeds the valuation.

The production repository is private. This repository contains the hardest parts of the
system – the parser, the UTXO engine, address clustering, wallet group state, on-chain
indicators and the multi-venue price reference – with their tests and design documents.

**Designed and run by Róbert Borbás.** Built with an AI coding assistant: the architecture,
data rules, methodology and every production decision are mine; the assistant wrote much of
the code under that direction and review.

## Scale (production run, December 2026)

| | |
|---|---|
| Blockchain range | genesis → height 980 316 (incremental, a day's 144 blocks in ≈ 1.5 min) |
| Input/output rows replayed | 7.6 billion |
| Distinct scripts (addresses) | 1.6 billion, each with a permanent integer id |
| Clustering | 845 M merges → 751.7 M wallet groups; 56.7 M groups hold coins |
| Supply check | 20 118 519.84791503 BTC – matches Bitcoin Core's UTXO set to the satoshi |
| Cost basis | exact integer arithmetic (satoshi × price·10⁸), no floats for money |
| Price reference | daily BTC/USD from 2010, minute BTC/USD from 2018, 4 exchanges |
| Full repository | 28 SQL migrations, ~680 automated tests, 20+ systemd units (services and timers) |

## Architecture

```
 Bitcoin Core ──► parser ──► Parquet export ──► UTXO engine ──► durable script ids
                                                    │                  │
 Exchanges (Binance, Coinbase,                      │                  ▼
 Bitstamp, OKX, Kraken archives)                    │          address clustering
        │                                           │           (wallet groups)
        ▼                                           ▼                  │
 minute / daily price reference ───────► on-chain indicators   group state, cohorts
        │                                (realized cap, SOPR,   (balance, cost basis,
        │                                 age bands, STH/LTH)    size / activity bands)
        ▼                                           │                  │
 PostgreSQL 18 + TimescaleDB  ◄─────────────────────┴──────────────────┘
        │
        ▼
     Grafana
```

Heavy computation runs on files (Parquet data lake, memory-mapped numpy arrays); the database
holds only the queryable results. Every stage is resumable, checksummed and verified against an
independent path before anything is loaded.

## What is in this repository

### 1. Address clustering – `blockchain/bitcoin/`

- **`durable_ids.py`** – every script gets an integer id equal to the rank of its first output in
  chain order. New blocks only append ids; an id never changes, so every later step can replay
  the chain incrementally instead of recomputing it.
- **`entity_cluster.py`, `wallet_groups.py`** – the common-input heuristic (all inputs of a
  transaction belong to one owner) on a numpy union-find over 1.6 billion ids, with a CoinJoin
  filter that keeps mixing transactions from merging unrelated users.
- **`group_state.py`** – one pass over the whole history: balance, cost basis, first/last
  activity, size and activity band of every wallet group. Verified against a brute-force
  implementation in the tests and against the Bitcoin Core supply.
- **`cohort_history.py`** – the daily history of wallet group cohorts from 2009 to today.
- **`naming.py`** – the naming layer: computed groups get a name only from vetted sources;
  heuristics only propose candidates, conflicts are listed for manual review.
- **`unspendable.py`** – OP_RETURN outputs, the genesis coinbase and BIP30-overwritten coinbases,
  excluded exactly as Bitcoin Core excludes them.

### 2. Blockchain engine – `blockchain/bitcoin/`

- **`parser.py`** – block and transaction (de)serialization, legacy and SegWit (BIP141/144);
  txid/wtxid, weight, vsize; the merkle root is recomputed and checked; byte-exact round trips.
- **`utxo.py`** – spend resolution and the lifecycle of every output, plus transaction fees.
- **`onchain.py`, `onchain_advanced.py`** – cost basis and indicators: realized cap, MVRV, SOPR,
  coin days destroyed, age bands, short/long-term holder split, miner revenue, Puell multiple,
  reserve risk. A final day never changes (only past data is used).

### 3. Price reference – `collectors/`

- **`minute_reference.py`, `daily_reference.py`** – one BTC/USD reference price from several
  exchanges: only observed trades count, an exchange more than 1 % from the median of the others
  is dropped for that minute, a minute without data stays missing (never 0, never invented).
- **`minute_live.py`** – live continuation that writes only final minutes and never rewrites one.

### 4. Reliable ingestion – `collectors/`, `shared/`

- **`binance_usdc_spot_writer.py`** – one time window = one database transaction (candles,
  coverage, gaps and a checkpoint that can only move forward); advisory locks against concurrent
  collectors; recovery proven with failure-injection tests (killed processes, interleaving runs).
- **`shared/indicators.py`** – SMA/EMA, RSI, MACD, stochastic, Bollinger, ATR, VWAP. The same
  definitions exist in SQL (`database/migrations/0011_*`); the two implementations check each
  other.

### 5. Database and design documents

- **`database/migrations/`** – the full schema: access roles, ingestion control, market data,
  TimescaleDB hypertables, insert-only roles for live writers, reporting views for Grafana.
- **`docs/`** – the architecture contract and the design documents of the UTXO engine, the
  on-chain indicators and the clustering redesign (`docs/blockchain/PHASE5_REDESIGN_PLAN.md`).

## Engineering principles

- **No silent data.** Missing stays missing, flagged values carry their flag, a changed result
  is a new method version – stored rows are never edited.
- **Exact numbers.** Satoshis and prices as integers or decimals; floats only for ratios.
- **Reproducible.** Every input file is pinned by checksum, version and licence; every run
  writes a manifest; results are compared run against run.
- **Safe operations.** Production is read-only by default; tests cannot reach the production
  database (server-side guards); every write is transactional and idempotent.

## Running the tests

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
pytest -q
```

The tests build small synthetic chains and exchange data, so no node or database is needed.
Scripts, deployment files and the operational tooling of the private repository are not part
of this excerpt.

## Stack

Python 3.12 · numpy · DuckDB · PyArrow / Parquet · PostgreSQL 18 · TimescaleDB · psycopg ·
Grafana · systemd · Bitcoin Core · Ubuntu 24.04 · pytest · ruff

## Licence

© Róbert Borbás. All rights reserved. The code is published for review only; contact me for any
other use.
