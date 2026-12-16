# Historical BTC price sources (2012 →) – audit, source adapters, reference price

Request 2026-10-29: before the blockchain module, Node1 needs BTC prices as far back as
possible (exchanges usable from 2012). Scope of this step: audit, source evaluation, adapter plans,
an isolated tested Bitstamp CSV ingest, and a 2012–2017 coverage/quality report. **Nothing is
imported into a database and production collection is untouched.**

Status (2026-10-29): Bitstamp module + report done (cloud, real file); Kraken: plans only
(support.kraken.com is not reachable from the cloud session – facts below marked *to verify*).

## 1. Audit of the existing Binance OHLCV ingest and market model

| Part | Finding | Consequence for historical sources |
|---|---|---|
| `market.spot_candles_1m` (0005, 0009) | Venue-native 1m candles, PK (source, instrument, minute), strict OHLC/volume CHECKs, `quality_state`, `source_run_id`, `substituted_from` (USDT fill). 7-day hypertable chunks. Holds only Binance USDC data (11.97 M rows). | Do **not** mix: no `candle_type`, no provenance/source-file columns; its runs/coverage semantics come from the live collector. A separate table keeps Binance data byte-identical. |
| Market policy (`shared/market_policy.py`) | Binance adapters fail closed unless the quote is USDC (USDT only as marked fill). | Historical USD/USDT sources need an explicit design decision (given 2026-10-29) and their own storage; the Binance policy stays unchanged. |
| `ingestion.*` (0004) | jobs/runs/coverage/gaps/checkpoints/quality_events built for incremental collectors; verified-coverage trigger requires a run's candles. | File imports need a different provenance anchor: one row per imported file (checksum, version, licence). Gap rows can be reused for “no data” intervals later. |
| `registry` (0003, 0006, 0007) | Sources: binance, coinbase, deribit, bitcoin_core; assets BTC/ETH/SOL/RAY/USDC; datasets include `reference_price` (comparable_across_sources = TRUE) and `source_preferences` (priority, fallback). | Add sources `bitstamp`, `kraken`; assets `USD` (fiat), `USDT`; instruments disabled (no collectors). `reference_price` + `source_preferences` fit the reference algorithm. |
| `reporting` (0010–0012) | Aggregates/indicators read `market.spot_candles_1m`; `spot_bars` filters `source = 'binance'`. | Historical data gets its own reporting views; a reference-price series can later feed the same indicator function. |
| `market.spot_trades` (0005) | Requires a provider trade id for idempotency. | Kraken Time & Sales has no trade id → keep trades in the data lake (Parquet), not in this table. |

## 2. Source evaluation

### 2.1 Bitstamp BTC/USD 1m – github.com/ff137/bitstamp-btcusd-minute-data (implemented)

Verified on commit `dc73ca7` (2026-10-29):
- `data/historical/btcusd_bitstamp_1min_2012-2025.csv.gz` (93.8 MB, 6 847 200 rows,
  2012-01-01 00:01 → 2025-01-07 00:00), sha256 `1be15206…a20` = the repository's
  `source-manifest.json`; daily API updates in `data/updates/…latest.csv` (CC BY 4.0).
- The bulk part is **derived from the Kaggle dataset** “Bitcoin Historical Data” (Zielak, v706),
  licence **CC BY-SA 4.0** (attribution + ShareAlike for anything published from it).
- Complete minute grid: minutes without trades were filled with a flat candle at the previous
  close and volume 0 → **not observations**. A provenance sidecar lists reviewed outage
  intervals (from 2013-03; e.g. the 108 h halt from 2015-01-05 09:13).
- Prices have ≤ 2 decimals, volumes ≤ 8 (some in scientific notation, e.g. `1e-08`).

### 2.2 Kraken downloadable OHLCVT archive (plan)

Official Kraken support article (360047124832); facts from search results, *to verify on the
server*: one ZIP with CSVs per pair and interval (1, 5, 15, 30, 60, 240, 720, 1440 min), full
history from each pair's first trade, ~2 GB parts, **quarterly** incremental ZIPs; **rows only
for intervals with trades** (sparse – no synthetic candles); file names like `XBTUSD_1.csv`;
headerless, column order to verify (expected `timestamp, open, high, low, close, volume, trades`).
XBTUSD starts in 2013 (Kraken launch); an XBTUSDT pair exists for later years.
Download is a Google-Drive link on the support page → manual download by the analyst, then
checksum + import offline.

### 2.3 Kraken downloadable Time & Sales archive (plan)

Official Kraken support article (360047543791), *to verify*: per-pair trade lists (time, price,
volume), full history + quarterly updates, very large. No trade id is expected. Best use: rebuild
1m candles with exact VWAP and trade counts (`aggregated_from_trades`) and cross-check the
OHLCVT archive; raw trades stay in Parquet in the data lake.

### 2.4 Better or complementary options (recommendation)

1. **Trade-level archives instead of filled minute files** – e.g. the bitcoincharts.com CSV
   trade dumps (`bitstampUSD`, from 2011-09; `mtgoxUSD`, 2010-07 → 2014-02), availability to be
   checked. Candles rebuilt from trades have no filler ambiguity, and **Mt.Gox was the main
   market until 2013**: Bitstamp has trades in only 5 % of 2012 minutes (report below).
2. **Bitstamp official API** (`/api/v2/ohlc/btcusd/`, step 60) to spot-check the Kaggle-derived
   file for sample periods and to collect post-2025 data ourselves (CC BY material avoided).
3. **Coinbase BTC-USD** (from 2015, `coinbase` is already a registry source) as a third USD venue.
4. For on-chain analysis (realized cap, MVRV, SOPR …) an **hourly/daily reference** is enough;
   minute precision matters for ML features from 2013 on. So: daily/hourly reference from 2010,
   minute reference only where at least one venue observes most minutes.
5. **2009 → mid-2010:** no exchange market exists; the reference must be NULL (not 0), optionally
   with documented OTC quotes (e.g. New Liberty Standard, 2009) as a separate, flagged series.

## 3. Storage design (per source, raw → normalized → curated)

- **Raw (immutable):** `/data/lake/raw/<source>/<version>/…` – the downloaded file exactly as
  received (git clone at a pinned commit, Kraken ZIPs), plus `SHA256SUMS`.
- **Normalized (Parquet, implemented):** `/data/lake/normalized/historical_candles/<source>/
  <symbol>/YYYY/MM/candles.parquet` + `_manifest.json`. One dataset per source and symbol
  (BTCUSD and BTCUSDT never share a file). Columns: source, symbol, base/quote asset,
  `period_start` (UTC), OHLC `decimal(20,8)`, `base_volume decimal(28,8)`, `candle_type`,
  `is_observation`, `provenance_flag`, `source_file_sha256`, `source_version`, `parser_version`.
- **Database (draft, not applied):** `docs/architecture/drafts/0013_historical_candles.sql.draft`
  – `ingestion.source_files` (checksum, version, licence, row counts) and
  `market.historical_candles_1m` (own hypertable, `candle_type` CHECK, FK to the source file);
  registry rows for bitstamp/kraken, USD/USDT, instruments disabled. Import = Parquet → staging →
  `INSERT … ON CONFLICT DO NOTHING` → any existing row with different values aborts the import;
  re-running inserts 0 rows. Binance tables untouched.

### Classification (implemented for Bitstamp)

| candle_type | rule | used for prices? |
|---|---|---|
| `observed` | volume > 0 | yes |
| `synthetic_flat` | volume 0, open=high=low=close=previous close (filler) | no (marks “no trade”) |
| `zero_volume_flat` | volume 0, flat, no/different previous close | no |
| `zero_volume_range` | volume 0 but high > low | no, investigate |
| `aggregated_from_trades` | (Kraken T&S) built from trades | yes |

Validation rejects: unparsable/non-finite numbers, non-minute-aligned or non-increasing
timestamps, prices ≤ 0, high/low inconsistent with open/close, negative volume, > 8 decimals.
Exact duplicates are dropped and counted, conflicting duplicates rejected. The source file
checksum must equal the repository manifest, otherwise nothing is read.

## 4. Source adapters

| | Bitstamp (ff137) | Kraken OHLCVT | Kraken Time & Sales |
|---|---|---|---|
| acquisition | `git clone` at a pinned commit | manual Drive download (full + quarterly) | manual Drive download |
| version | git commit + file sha256 | ZIP name/quarter + ZIP and member sha256 | same |
| pairs | BTCUSD | XBTUSD (USD), XBTUSDT (USDT) – separate datasets | same |
| grid | complete, with fillers | sparse (trades only) | trades |
| candle types | observed / synthetic_flat / … | observed only | aggregated_from_trades |
| extra fields | – | trade count | VWAP, trade count |
| module | `collectors/bitstamp_history.py` (done) | `collectors/kraken_ohlcvt.py` (next) | `collectors/kraken_trades.py` (later) |

Shared parts (done): `collectors/historical_parquet.py` (idempotent monthly Parquet + manifest),
`collectors/historical_quality.py` (coverage/quality report).

## 5a. Design decision 2026-10-29: daily reference until 2018 (implemented)

- Before 2018 only a **daily** BTC/USD reference is kept (on-chain valuation; early-market
  patterns are not used for minute-level modelling). Minute reference from 2018, later.
- Per venue a daily bar from **observed** data only (minutes with volume > 0, or trades);
  days without an observation have no bar (absent, never 0).
- Reference = **arithmetic mean of the venues' UTC daily closes** (one venue: its close).
- No venue on a day (e.g. 2015-01-06…08, Bitstamp halt): mean of the previous and next
  reference day, flag `interpolated` + `gap_days_N`, no sources (owner, 2026-10-29).
- Investigated days: `config/historical/daily_reference_reviews.csv` – `exclude` (stale close from
  a data gap → flag `excluded_stale_close`) or `keep` (e.g. `reviewed_premium`; the mean stays,
  design decision for premium days 2026-10-29).
- Flags: `single_source`, `thin` (every venue < 60 minutes with trades), `divergent` (venue
  closes spread > 5 % of the mean). Findings to investigate: divergent days and single-venue
  reverting spikes (≥ 25 % off both neighbouring days while they agree within 10 %), each with a
  likely reason (thin trading, Mt.Gox premium from 2013-06-20, else “check manually”).
- Code: `collectors/daily_reference.py`, `collectors/daily_sources.py` (Kraken daily OHLCVT,
  Coinbase daily API pages + fetcher, trade dumps such as Mt.Gox), `scripts/daily_reference.py`,
  `scripts/fetch_coinbase_daily.py`.
- Bitstamp-only result 2012–2017 (cloud, 2026-10-29): 2 189 days, 3 days without any trade
  (2015-01-06…08, Bitstamp halt) → need a second venue; 194 thin days (192 in 2012).
  `docs/reports/DAILY_REFERENCE_2012_2017_bitstamp_only.{md,csv}`.
- Second venues per era: Mt.Gox trades 2010-07 → 2014-02 (if the dump is obtainable), Kraken
  daily 2013-10 →, Coinbase daily 2015 →. The minute-level design below applies from 2018.

## 5. Reference price algorithm (minute level, from 2018; design, not implemented)

Goal: one versioned `BTC/USD` reference per minute/hour/day for analysis, never mixing venues
silently and never inventing values.

1. **Inputs per minute:** observed candles only (`is_observation`), per venue and pair.
   USD venues (Bitstamp, Kraken XBTUSD, Coinbase, Mt.Gox ≤ 2014-02-07) directly; stablecoin
   venues (Binance BTCUSDC, Kraken XBTUSDT) converted with a stablecoin/USD rate when one exists,
   else 1:1 with a `stablecoin_assumed_par` flag (and the 2023-03-10…13 USDC depeg flagged).
2. **Per-venue cleaning:** reverting-spike filter (as in the report: ≥ 20 % off both neighbours
   while they agree within 5 %) and a rolling median/MAD (Hampel) filter; excluded minutes are
   kept with a reason.
3. **Combination:** ≥ 3 venues → volume-weighted median; 2 → volume-weighted mean if they agree
   within 1 %, else the more liquid venue + `divergence` flag; 1 → that venue; 0 → carry the last
   reference forward with `stale_minutes` up to 24 h, then NULL. Era rules: Mt.Gox excluded from
   2014-02-07 (withdrawal halt premium).
4. **Output columns:** price, method, `sources_used`, `n_sources`, total volume, confidence
   (from n_sources, volume, staleness), flags; `algorithm_version` in `registry.metrics`.
5. **Hourly/daily** reference from the minute series (VWAP of the hour/day), plus a daily series
   back to 2010-07 when Mt.Gox trades are available; NULL before any market.

## 6. Data-quality report 2012–2017 (Bitstamp)

Full tables: `docs/reports/BITSTAMP_BTCUSD_2012_2017_QUALITY.md` (+ `.json`). Highlights:

| year | observed minutes | synthetic flat | longest no-trade run | note |
|---|---|---|---|---|
| 2012 | 5.1 % | 94.9 % | 29 h (Jan) | trades every day, but minutes mostly fillers |
| 2013 | 60.8 % | 39.2 % | 7.3 h | 1 190 flagged outage minutes in March |
| 2014 | 75.8 % | 24.2 % | 2.2 h | |
| 2015 | 70.9 % | 29.1 % | 108 h from 2015-01-05 | hot-wallet incident (flagged) |
| 2016 | 66.8 % | 33.2 % | 45 min | |
| 2017 | 92.0 % | 8.0 % | 31 min | |

0 rejected rows, 0 duplicates, 0 missing minutes; 2 reverting spikes (2012-01-19 06:12,
2013-04-11 10:57 – 140 → 75 → 138.99 USD). Conclusion: minute-level Bitstamp prices are usable
from 2013 (better from 2014); 2012 supports hourly/daily prices only, and a second venue
(Mt.Gox) is needed there for a robust reference.

## 7. Rollout (each step needs approval)

- **H0 (read only):** server checks – `pyarrow` in the venv, free space on `/data`, git.
- **H1 (writes files only):** clone the Bitstamp repo at the pinned commit into
  `/data/lake/raw/bitstamp/`, run `scripts/historical_bitstamp.py` for 2012–2017 with
  `--parquet-root /data/lake/normalized/historical_candles`; compare the report with this one.
- **H2:** Kraken OHLCVT download by the analyst → Kraken adapter + report; overlap comparison
  Bitstamp vs Kraken vs Binance (read only).
- **H3:** migration 0013 (draft) on the test DB, import test, then production with backup.
- **H4:** reference price v1 (separate approval).
