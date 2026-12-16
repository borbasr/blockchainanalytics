# PHASE 3 – cost basis and core on-chain indicators – plan for approval

Status: **plan approved 2026-11-10; code complete on GitHub 2026-11-11 (compute, migration 0015, loader, Grafana dashboard); server runs pending PHASE 2.** Depends on PHASE 2 (`bitcoin_utxo/<date>`, running since
2026-11-10) and on the price references. design decisions already taken: hybrid storage
(Parquet/DuckDB for the heavy data, PostgreSQL only aggregates), **hourly and daily** resolution,
pre-2012 cost basis rule (). Method version: `onchain-core/1`.

## 1. Price of a block (valuation rule)
| Block time (header, UTC) | Price used | Flag |
|---|---|---|
| before 2010-07-18 | 0 USD | `pre_market_zero_cost` |
| 2010-07-18 … 2011-12-31 | Coin Metrics daily price of that UTC day (`external-reference-rate/1`) | `daily_price` |
| 2012-01-01 … 2017-12-31 | daily reference (`analytics.reference_price_daily`) | `daily_price` |
| 2018-01-01 → | minute reference of the block's minute (`analytics.reference_price_1m`) | – |
| after the last reference minute | no price → dependent metrics NULL | `price_missing` |
Block header times are used as they are (they may be up to ~2 h off and not monotonic – the
industry convention); a missing price is never replaced by 0 (only the pre-market rule is 0).
Output: `block_prices` (height, time, price_usd, flag) – one small Parquet file.

## 2. Aggregates computed from the UTXO lifecycle (Parquet, DuckDB, resumable)
Spendable outputs only (`unspendable IS NULL`).
- `block_flows/<range>` – per block: created_sats, spent_sats, created_usd (value × price at
  creation), **destroyed_cost_usd** (spent value × price at its creation), **spent_usd** (spent
  value × price at spending), profit_usd / loss_usd (per spent output), coin_days_destroyed,
  the same excluding outputs younger than 1 hour (for adjusted SOPR), fees_sats, n_tx.
- `cohort_matrix_1d/` – (created_day, spent_day) → sats and cost_usd; with it the supply and cost
  basis of every age cohort at any day follows without touching 4 billion rows again.
Everything else is derived from these two.

## 3. Indicators (first batch)
| Indicator | Formula | 1h | 1d |
|---|---|---|---|
| Circulating (spendable) supply | Σ created − Σ spent | ✓ | ✓ |
| Market cap | supply × price | ✓ | ✓ |
| Realized cap | cumulative Σ (created_usd − destroyed_cost_usd) | ✓ | ✓ |
| Realized price | realized cap / supply | ✓ | ✓ |
| MVRV | market cap / realized cap | ✓ | ✓ |
| MVRV Z-score | (market cap − realized cap) / stddev(market cap, expanding, daily) | – | ✓ |
| NUPL | (market cap − realized cap) / market cap | ✓ | ✓ |
| SOPR, adjusted SOPR | spent_usd / destroyed_cost_usd (adjusted: lifespan ≥ 1 h) | ✓ | ✓ |
| Realized profit / loss, net | Σ over spent outputs | ✓ | ✓ |
| Coin days destroyed, dormancy | Σ sats × age_days; CDD / spent BTC | ✓ | ✓ |
| STH / LTH supply and realized price | cohort matrix, 155-day boundary | – | ✓ |
| Fees, transaction count, transferred value (raw) | block_flows | ✓ | ✓ |
Hourly series start on 2018-01-01 (design decision); before that only daily values exist.
Change-adjusted transfer volume and entity-adjusted variants need clusters → PHASE 5.

## 4. PostgreSQL (small, for Grafana) – migration 0015, separate approval
`analytics.onchain_metrics_1h` and `analytics.onchain_metrics_1d` (hypertables; asset,
method_version, bucket_start, the indicator columns, flags, source manifest id), views
`reporting.btc_onchain_1h` / `_1d`, read grants like the existing reporting views. Estimated
< 1 GB. Loader: transactional, idempotent, refuses changed values (same pattern as
`scripts/import_minute_reference.py`). Test DB → backup `pre_m15` → production.

## 5. Grafana
New provisioned dashboard `node1-onchain` (built like `scripts/build_grafana_dashboard.py`):
price with realized price / STH / LTH cost basis, MVRV + Z-score, NUPL, SOPR, realized P/L, CDD,
supply; interval switch 1h / 1d.

## 6. Tests and acceptance
- Synthetic chain (PHASE 2 fixture) + synthetic prices: every indicator equals a brute-force
  Python calculation (per-output loop).
- Identities on real data: realized cap from flows = Σ value × creation price over the UTXO set
  at sample heights (direct query); Σ profit − Σ loss = Σ spent_usd − Σ destroyed_cost_usd;
  supply = PHASE 2 unspent spendable value at the tip.
- No float prices (Decimal / integer satoshis; USD as NUMERIC); NULL + flag when a price is
  missing; no look-ahead (a bucket uses only blocks up to its end).
- Sanity (manual, documented): order of magnitude against published charts on a few dates.

## 7. Order of work (each step with its own approval where it writes to the server)
1. Early price source: probe → import → review → DB load (extends the daily reference to
   2010-07-17).
2. `block_prices`, `block_flows`, `cohort_matrix_1d` (files, batch slice, Telegram).
3. Indicators (files) + verification report.
4. Migration 0015 + loader (test DB, then production).
5. Grafana dashboard.
6. Later: hourly update timer (new blocks → export → UTXO deltas → flows → indicators).

## design decisions 2026-11-10 (plan approved)
- Age cohorts: **several bands at once** (daily): < 1 d, 1 d–1 w, 1 w–1 m, 1–3 m, 3–6 m, 6–12 m,
  1–2 y, 2–3 y, 3–5 y, 5–7 y, 7–10 y, > 10 y – supply and realized price per band (HODL waves) –
  plus the 155-day STH / LTH split. Table `analytics.onchain_age_bands_1d`.
- **Hourly indicators only from 2018-01-01** (minute reference); before that daily only.
- Early prices: first priced day 2010-07-18 (Coin Metrics, `external-reference-rate/1`); blocks
  before it are valued at 0 USD (`pre_market_zero_cost`).
