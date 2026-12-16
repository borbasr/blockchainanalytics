# PHASE 4 – advanced on-chain indicators – plan for approval

Status: **plan approved 2026-11-13; step 4a implemented on GitHub the same day
(compute, migration 0017, loader, dashboard panels); server steps pending – see
`docs/DEVELOPMENT_STATUS.md`.** Liveliness definition confirmed from Glassnode's metric guide.
Brief: `docs/blockchain/MASTER_PROMPT.md` §8.1–8.5, PHASE 4. Builds on PHASE 3 (`onchain-core/1`,
live since 2026-11-11). Legend: **[V]** verified · **[S]** definition taken from a published
source (listed at the end) · **[A]** assumption / to be verified before coding.

## 1. Principle
Everything in step 4a is derived from data that already exists and is already kept up to date by
the follower: the per-block flows (`block_flows`), the daily series (`onchain_1d`) and the age
bands (`age_bands_1d`). No new pass over the 4-billion-row UTXO lifecycle, no batch re-run on the
server, no change to `onchain-core/1` rows. A value of day *t* uses only days ≤ *t* (cumulative
sums, trailing windows), so a final day never changes – same "final rows only" rule.
New method version: **`onchain-advanced/1`**, daily resolution only.

## 2. Step 4a – indicators (all daily)
| Group | Indicator | Definition | From |
|---|---|---|---|
| Miner | issuance (BTC, USD) | coinbase value − fees per day; coinbase value = created + unspendable − spent + fees of the day's blocks [V: identity of the flow columns] | block flows |
| Miner | fee revenue (BTC, USD), miner revenue (BTC, USD), fee share | fees; issuance + fees; fees / revenue | block flows |
| Miner | Puell Multiple | daily issuance USD / its trailing 365-day mean (needs 365 priced days) [S] | above |
| Valuation | Thermocap, cumulative miner revenue | cumulative issuance USD [S]; the same incl. fees stored separately (sources differ) | above |
| Valuation | Thermocap ratio | market cap / Thermocap | onchain_1d |
| Holder | HODL waves | band supply / total supply, 12 bands | age bands (view only) |
| Holder | Realized Cap HODL waves | band realized cap / realized cap | age bands (view only) |
| Holder | RHODL ratio | realized cap of the 1d–1w band / realized cap of the 1y–2y band, raw and × market age in days since 2009-01-03 [S] | age bands |
| Holder | STH / LTH MVRV | price / STH (LTH) realized price | age bands, onchain_1d |
| Holder | Liveliness | cumulative coin-days destroyed / cumulative coin-days created (supply × 1 day, summed) [S] | onchain_1d |
| Holder | Reserve Risk | price / HODL bank; HODL bank = running sum of (price − 30-day median of VOCDD); VOCDD = price × CDD / supply (supply-adjusted variant) [S]; start: first priced day | onchain_1d |
| P/L | net realized P/L, realized profit / loss ratio | profit − loss; profit / loss | onchain_1d |

Rules carried over: USD amounts exact decimals, ratios floats; NULL where a needed price or a
full window is missing (flag `window_incomplete`, `price_missing`, `pre_market`) – never 0;
pre-2010-07-18 days have no USD values.

## 3. Step 4b – approved 2026-11-13, implemented (`onchain-extended/1`, daily)
| Indicator | Definition | From |
|---|---|---|
| STH / LTH SOPR | value at spending / cost of the coins spent that day, split by coin age in whole days (spent day − created day < 155 → short-term; the same day-based age as the age bands). No 1-hour filter. | `cohort_value_1d` (new) + cohort matrix |
| Hash-rate estimate, difficulty | expected hashes behind the day's blocks (Σ 2^256 / (target + 1)) / 86 400 s; difficulty of the day's last block | block headers (`bits`) |
| Investor cap, True Market Mean, AVIV | realized cap − Thermocap; investor cap / (Liveliness × supply); price / True Market Mean [S] | 4a values |
| Average cap, Delta cap, Delta price | Σ daily market caps / market age in days; realized cap − average cap; Delta cap / supply [S] | onchain_1d |
| CVDD | Σ (CDD × price) / (market age in days × 6 000 000) [S] | onchain_1d |
| Transfer price, Balanced price | Σ (CDD × price) / (market age in days × supply); realized price − transfer price [S] | onchain_1d |

Market age = days since the genesis block (2009-01-03 = day 1) – sources say "age of the market"
/ "since inception" without fixing the first day [A]. Sums run over priced days.
**Left out (definition not pinned to a source):** Dormancy Flow (formula variants; Puell's
article was not reachable from the development environment) and "Active Realized Price".
New inputs, built once from the UTXO lifecycle for an existing output and continued by the
follower (`blockchain/bitcoin/onchain_extras.py`): `cohort_value_1d.parquet` (value at spending
per created day × spent day; checked: satoshis = cohort matrix, value per day = block flows) and
`hash_work_1d.parquet`. No existing file, table or row changes; migration **0018** adds
`analytics.onchain_extended_1d` + `reporting.btc_onchain_extended_1d`.

## 4. Storage and serving
- Files: `indicators/onchain_advanced_1d.parquet`, written by the batch build and by the
  follower's view (same code), next to the existing indicator files.
- Migration **0017** (additive): `analytics.onchain_advanced_1d` (one row per day, the columns of
  §2 except the two wave tables), hypertable; SELECT for readers, **SELECT + INSERT only** for
  `node1_live_writer`; views `reporting.btc_onchain_advanced_1d`,
  `reporting.btc_onchain_hodl_waves_1d` (shares computed from `onchain_age_bands_1d`).
- `scripts/import_onchain_metrics.py`: one more file / table, same strict rules (final rows
  only, identical-or-abort, insert-only role).
- Grafana: new rows on the `node1-onchain` dashboard (miner, HODL waves stacked, RHODL, Reserve
  Risk, Liveliness, Thermocap ratio, Puell).

## 5. Tests and acceptance
- Unit: every indicator against a brute-force calculation on the test chain; window edges (364 vs
  365 days, 29 vs 30 for the median); NULL / flag rules; follower view = batch result exactly.
- Built-in checks in `_done.json`: issuance summed over all days = supply + unspendable value
  (every satoshi was issued exactly once); HODL-wave shares sum to 1 per day; Thermocap is
  non-decreasing.
- Server (analyst runs; order): `git pull` (the follower then also writes the new file) → H11 test
  DB (migration 0017 + import) → production with backup `pre_m17_<ts>` (approval) → dashboard
  install → analyst reviews a few known dates (e.g. Puell and Reserve Risk at the 2017 / 2021 tops
  and the 2018 / 2022 lows) for plausibility.

## 6. Risks / open points
- Definitions vary between data vendors (Thermocap with or without fees, Reserve Risk supply
  variant, RHODL band edges). The plan fixes one documented variant each and versions it; values
  will be close to, not identical with, any vendor's chart.
- Early history: days before 2010-07-18 are unpriced; Reserve Risk and Puell start later.
- CPU: negligible (daily series of ~6 500 rows).

## Sources for [S]
- Reserve Risk / HODL bank / VOCDD: Glassnode Studio "Reserve Risk" chart notes; Bitbo
  "Bitcoin Reserve Risk"; Bitcoin Magazine "Measuring conviction of bitcoin holders: reserve risk".
- RHODL: Glassnode Studio "RHODL Ratio"; Newhedge "Bitcoin Realized HODL Ratio (RHODL)".
- Puell Multiple, Thermocap: Glassnode docs "Puell Multiple"; CryptoQuant data guide "Puell
  Multiple"; Newhedge "Bitcoin Thermocap Multiple".
- Liveliness: Glassnode metric guide "Liveliness".
- True Market Mean, Investor cap, Active supply, AVIV: Glassnode Studio "True Market Mean
  Price" and "AVIV Ratio" chart notes (Cointime Economics, Glassnode / ARK Invest).
- Delta cap / Average cap / Delta price, Balanced price / Transfer price: Glassnode Studio
  "Delta Cap", "Balanced Price" chart notes.
- CVDD, Transferred price: Willy Woo, "Experiments on Cumulative Destruction" (woobull.com).
