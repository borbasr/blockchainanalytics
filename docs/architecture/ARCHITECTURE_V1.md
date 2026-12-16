# Node1 Architecture v1.0

**Status:** approved design baseline, 2026-10-25. This is a design contract, not a claim that all components are deployed.
**Scope:** combined Node1/Node2 data platform; Node3 is a separate machine-learning consumer.
**Change management:** subsequent changes require a numbered architecture decision record (ADR), corresponding migration/tests, and a PR.

## 1. Decisions already accepted

- Full archival Bitcoin node and full historical blockchain reprocessing capability; BTC first, chain adapter extensible.
- Starting assets: BTC, ETH, SOL and RAY. Actual source-specific listings and symbol availability must be verified.
- Collect all obtainable historical data; track unavailable periods and attempt suitable alternative providers.
- Order-book raw event retention: **14 days**; processed 10-second features: indefinite unless revised.
- Target analysis interval: 10 seconds for order-book and where possible trade-derived OHLCV; preserve native source cadence where appropriate.
- Daily backups, PostgreSQL WAL archival and point-in-time recovery capability; **all retained files** must be covered by a backup policy.
- Storage expansion planned now and completed before full Bitcoin Core initial block download.
- Multi-source, provider-agnostic collection, validation, provenance and failover; one venue's order book is **not** interchangeable with another venue's.
- Reporting-optimized datasets for future Grafana, MCP and API; consumer implementation deferred.
- Actual API secrets remain in the server-side .env / dedicated secret files, never Git.

## 2. Deployed machine as last verified

Ubuntu 24.04.4 LTS; 2 x Xeon E5-2698 v3; 251 GiB usable RAM.
- System NVMe: / (~1.9 TB), PostgreSQL 18.4 at /var/lib/postgresql/18/main.
- Data NVMe: /data (~1.9 TB), /data/lake/{raw,normalized,intermediate,curated,ml,checkpoints,staging,tmp}.
- HDD: /backup (~916 GiB usable), **not enough** for the full immutable Bitcoin archive plus all backup generations.
- TimescaleDB extension 2.28.3 present in node1; no application tables yet confirmed.
- Git checkout: /opt/node1; virtualenv /opt/node1/.venv; Python 3.12.3.

## 3. Physical layout: target, not yet deployed

1. System NVMe: PostgreSQL/TimescaleDB (tables, indexes, WAL), Bitcoin Core chainstate/indexes, OS and application.
2. Data NVMe: partitioned Parquet lake with raw (only within retention), normalized, intermediate, curated, ML and checkpoints.
3. **New independent archive device** mounted e.g. /archive/bitcoin: Bitcoin Core raw blocks, independently of SSD chainstate and indexes, while retaining its full archival mode (no pruning).
4. **Independent backup target** (distinct disk/machine or off-site, encrypted): complete recoverable backup of all retained files, database state and secrets. /backup may serve temporary staging only; it is not sufficient as sole full backup.
5. Never bind archive capacity and backup capacity to a single failure domain.

Bitcoin Core block placement must follow the installed Core version's supported blocksdir behavior; verify actual location of blocks/index before use. Avoid casual symlinks, mixed permissions or moving a running node.

## 4. Logical data domains

- `registry`: sources, assets, venue-specific instruments, symbol mappings with validity windows, dataset/metric definitions, source capabilities, priorities and units.
- `ingestion`: schedules, runs, cursors/checkpoints, per-source coverage intervals, missing segments, failures, retries, rate budgets and quality checks.
- `market`: source-specific spot OHLCV, trades, derivates funding/open interest/basis/liquidations/options at their native cadence where available.
- `orderbook`: native order-book event intake (bounded raw retention), state reconstruction, 10s features, data quality/sequence gaps.
- `blockchain`: chain identity, canonical block hash by height, reorg history, import checkpoints, and pointers/manifests to immutable Parquet.
- `analytics`: on-chain, derivative, order-book and cross-market indicators with versions, quality and provenance.
- `reporting`: narrow, indexed latest/10s/1m/5m/1h/1d materializations or continuous aggregates built over validated data.
- `ml`: feature definitions, dataset manifests, training/prediction provenance; heavy tensor datasets in Parquet.
- `operations`: health, alerts, migrations, retention executions and backup verification status.

Use a single PostgreSQL `node1` database, explicit schemas and least-privilege roles. High-volume BTC transaction/input/output archives belong primarily in Parquet rather than massive PostgreSQL row tables.

## 5. Entity, time and identity contracts

- Separate `asset` from `venue instrument`. BTCUSDT on Binance and BTC-USD on Coinbase are different instruments; spot != perpetual != dated futures.
- Each observation identifies source, instrument (or chain/asset), dataset, observation time, raw source event time where available, ingestion time, resolution and quality status.
- UTC timestamps; millisecond or finer precision for market events. Windows are half-open `[start,end)`.
- BTC chain datasets use `block_height` as the common temporal join; `block_hash` distinguishes reorg candidates and marks canonical history. Use txid/vout or another valid outpoint key as necessary.
- All monetary/volume quantities preserve source precision and explicit units; avoid float conversion for prices, sats or large monetary values.
- Metrics require versioned formula/parameters, calculation time, data coverage and source provenance.
- Distinguish authentic observed source facts, derived estimates and heuristic address/entity attribution with confidence/label provenance.

## 6. Ingestion and availability

Each collector follows a common adapter contract for `capabilities`, `discover_coverage`, `fetch`, `normalize`, `validate` and checkpoint updates.
- Forward stream/scheduled ingestion runs independently from historical gap backfill.
- Persist per-source coverage before deciding what to download; use sequence IDs, trade IDs and block hashes where timestamps alone are insufficient.
- Retry with bounded exponential backoff/jitter; support 429 Retry-After, provider-specific quotas and circuit breakers.
- Writes use idempotency keys and transactions; advancing coverage/checkpoints only after durable validated commits.
- Source selection is dataset-specific. Only comparable reference series may use fallback; retain original provenance, never silently substitute venue-specific microstructure measurements.
- Capture incomplete/partially-filled 10s windows and late-arriving corrections explicitly.

## 7. Order-book policy

Initial indicators: spread, depth imbalance, microprice, bid/ask depth in parameterized price bands and event-based order flow imbalance.
- To compute OFI, reconstruct consistent books from snapshot plus sequenced depth updates. Handle resnapshot on gaps.
- Save event-level raw inputs for 14 days, after which they may be purged according to retention; retain computed 10-second features permanently.
- Preserve at least window observation counts, quality state, calculation version, source and instrument identity.
- Raw data cannot be backfilled from derived features once deleted; improvements to algorithms may not be retroactively possible.

## 8. Bitcoin analytics pipeline

Core full archival node -> blocks/transactions/inputs/outputs/scripts -> normalized Parquet -> incremental UTXO/spent-output/cohort/entity/exchange intermediary states -> versioned metrics (Realized Cap/Price, MVRV, SOPR, LTH/STH, flow metrics etc.).
- Append immutable raw block facts with reorg-aware canonicality handling.
- Use incremental UTXO transitions and periodic recoverable checkpoints, not full state snapshot for each block.
- Place external address/entity labels in independent versioned datasets with a confidence/evidence field.
- Other chains use separate adapters and chain-specific primitives; do not assume the Bitcoin UTXO model applies to Ethereum or Solana.

## 9. Reporting API contract

Consumers read validated/pre-aggregated data via `reporting` views/tables (not directly from raw ingestion).
- Dimension keys: source, venue instrument, asset, metric, granularity, time range, calculation version.
- Include `as_of`, data freshness/coverage/quality and original data provenance in responses.
- Ensure materialized views support incremental refresh and indexes appropriate to query patterns.
- Default to read-only service roles. Define Grafana/MCP permissions only at deployment time.

## 10. Security and configuration

`.env.example` lists required *names* and benign examples; real `.env` is local and gitignored, file mode 0600 where possible. Split service users and database roles by privilege. API keys: read-only wherever possible, never withdrawal/trading rights for collectors. Secret backups must be encrypted and restorability tested.

## 11. Acceptance gates

No unattended production collection or Bitcoin initial sync until migrations are tested, API/DB secrets are configured, filesystem ownership and free space checked, monitored retention tested, backup destinations and restore tests validated, and source-specific quality guards implemented.

See [MIGRATION_PLAN_V1.md](MIGRATION_PLAN_V1.md) and [STORAGE_BACKUP_V1.md](STORAGE_BACKUP_V1.md).
