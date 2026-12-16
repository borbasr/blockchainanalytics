# PHASE 5 redesign plan – addresses, wallet groups, entities, names

Status: **proposal of 2026-12-04; the analyst answered its open questions the same day (§9,
marks [A n]). The steps themselves are not approved yet.** Nothing in this plan has been
implemented.
It turns `PHASE5_REDESIGN_BRIEF.md` (validation results [V], design decisions [D], proposed
design [P]) into steps. Every step needs the analyst's approval before it starts; steps that
write to a database, start a service or touch the network name that approval separately.

Marks: **[D n]** = design decision n of the brief §2; **[X n]** = defect n of the brief §4;
**[M]** = measured earlier (source given); **[E]** = my estimate, to be replaced by a
measurement in the step itself; **[A n]** = analyst's answer n of 2026-12-04 to this plan's questions (§9).

Until this plan is approved the STOP of 2026-12-04 holds: the present clustering / naming code
and the stored `2026-11` / `2026-12` data are not changed.

---

## 1. What changes, in one page

| | Today (`exchange-flows/1`) | After the redesign |
|---|---|---|
| Script id | position in a dataset rebuilt every month [X 2] | order of first appearance on the chain, append-only |
| Wallet group id | union-find root chosen by size, differs per run [X 2] | the wallet group's **oldest script**; never changes, can only be absorbed |
| Grouping | one in-memory pass from genesis every month | one structure on disk, advanced block by block |
| Names | attached to wallet groups by code (seeds, hints, cold-wallet rule) | attached to **addresses**: the curated address sheet and the trusted lists already in use [D 3, A 1]; a wallet group belongs to an entity when it holds such an address |
| Rules | write names (cold-wallet rule, third-party hints) [X 1, X 6] | write **candidates** only; the analyst approves |
| New name | next monthly recomputation, new label version, whole history | targeted backfill of the affected entity |
| History vs tip | batch merges wallet groups, follower adopts single scripts [X 5] | one code path |
| Result | one series per label version | two views (as known at the time / as known today) × two scopes (all labels / public labels) [D 5, D 7] |
| Monthly recomputation | required | retired (R7) [D 2] |

**Words [A 10, analyst 2026-12-04 – replaces the wording of D 1]:**

| Level | Word | Example | Comes from |
|---|---|---|---|
| 1 | **address** (a script) | `bc1q…` | the chain |
| 2 | **wallet group** | the scripts ever spent together (rule L1) | computed; has an id, never a name |
| 3 | **entity** | Binance, KuCoin | the registry: `entity_name` |
| 4 | **cluster** | exchange, custodian, ETF | the registry: `cluster` |

An entity holds one or more wallet groups; a cluster holds entities. The present code
(`exchange-flows/1`, files named `entity_*`) says "entity" for level 2 and "owner" for
level 3; its file and column names are not changed. Brief decision D 1 used "entity" for
level 2 and "cluster" for level 3.

What does **not** change: the block export, the UTXO lifecycle, the scripts dataset, rule L0
(`coinjoin-shape/1`) and rule L1, the price references, the flow definitions (inflow, outflow,
internal, exchange-to-exchange, prorating) and the 1-day finality lag. The validation found
the grouping stable (0 of 747 821 980 November wallet groups split in December) [V]; the redesign
replaces what moved: ids and the naming layer.

---

## 2. Design

### 2.1 Durable script id (R2)

- `script_id` = rank of the script's first output in chain order
  `(created_height, tx_index, vout)`. A script that appears later always gets a higher id, so
  the id space only grows. uint32 holds 4.29 billion; there are 1 596 989 345 scripts and about
  8.6 million new ones per month [M: December vs November run] – room for decades; the code
  refuses to run past 4.0 billion.
- Built once from the December run: one pass over `output_scripts` (already in chain order)
  gives the permutation `new_of_old.npy` (uint32, 6.4 GB). No block is read again.
- Files (new root `bitcoin_entities/durable/`, not under a stamp) – as built in
  `blockchain/bitcoin/durable_ids.py`:
  - `script_index/index.json` → `base-<n>/prefix.npy, ids.npy` – sorted 8-byte hash prefix +
    id for the first `<n>` scripts (19 GB [M for today's index]). The scripts added later are
    not kept in a second file: they are read from `script_sha.bin` when the index is opened,
    so there is nothing to keep in step; `fold` writes a new base when they grow;
  - `script_sha.bin` – the full 32-byte hash at position `id` (51 GB [E]), so every lookup is
    confirmed against the whole hash. Today an unknown script that shares an 8-byte prefix with
    a known one is mapped silently and only a count check can notice it;
  - `height_first_id.u32` – scripts that existed before every block: an id tells its
    first-seen block;
  - `tx_io/<range>.parquet` – per finished height range (the export's range size), every
    output created and every input spent: `height, tx_index, side, n, script_id, sats,
    prev_height` (`n` = input index / vout; today's `output_scripts` and `tx_inputs` with the
    new ids). The follower writes the blocks of the unfinished range to `tx_io_tip/` and folds
    them into the same range file at its end. This is the one dataset every later step replays;
  - `_checkpoint.json` – last block (height, hash) and number of scripts, written last; a
    restart drops whatever was written after it.
- Consequence of an id by appearance: the oldest script of a wallet group is simply its lowest id.

### 2.2 Grouping on disk (R3)

- One array `parent.u32` (6.4 GB, memory-mapped), a root points to itself. On a merge the
  **higher root is linked under the lower** – the older id survives. Path compression keeps
  the trees flat. The node has 251 GiB RAM; the whole structure fits in the page cache.
- Rules unchanged: L0 skips CoinJoin-shaped transactions, L1 joins the input scripts of a
  transaction.
- Append-only `merge_log/<range>.parquet`: `height, tx_index, absorbed_id, survivor_id`.
  From it the membership at any height can be rebuilt [D 5] and a wallet group id seen in any old
  row can be followed to the wallet group that holds it today.
- As built (`blockchain/bitcoin/wallet_groups.py`): the merge log is the durable truth and
  `parent.u32` a cache of it – every id is absorbed at most once, so `parent[absorbed] =
  survivor` over the log rebuilds the array. The checkpoint (height, scripts, merges) is
  written after the log; while the array is being changed a `_dirty` marker exists. A restart
  that finds the marker cuts the log back to the checkpoint and rebuilds the array (minutes
  [E]). Checkpoints never move backwards. The log's `tx_index` is the first transaction of the
  block that joined the absorbed group. L0 is computed from `tx_io` itself (one code path for
  history and tip). Reorganisations are stopped one level below, by the durable ids
  (confirmation depth of the on-chain follower, R7).
- **The grouping never depends on names**, with one exception, the entity guard (§2.4).

### 2.3 Address registry (R1) – the only source of names

A name comes from exactly two places [A 1]:

1. **The curated address sheet** `adresses_btc`, tab `addresses`, read through its CSV export; the
   link lives only in the server `.env` (`BTC_ADDRESS_REGISTRY_CSV_URL` [A 2]), never printed.
   Node1 never writes to the sheet. Same pattern as the ETF sheet: raw copy + `_pin.json`
   (sha256) under `/data/lake/raw/address_registry/<UTC ts>/`, stored only when the content
   changed.
2. **The trusted lists already in use** – the `signed` and `self_published` sources of
   `blockchain/bitcoin/labels.py` (e.g. proof-of-reserves files) and the rows of
   `config/labels/curated_addresses.csv`: `proven` rows (public) and, since the analyst's
   decision of 2026-12-05, `indirect` rows too – those stay internal (`not_public_use`, so
   they are absent from the public label scope). They count as named without being copied
   into the sheet. Third-party packs are **not** names; they stay hints (§2.5). A new file version of a trusted source is taken over when it is pinned; pinning a
   new source at all still needs the analyst's approval (hard rule 2).

**Which sheet rows are names [A 1]:** every row with `network = bitcoin` and a
`entity_name` is a name from the next read on, **whatever its `status`**, except
`status = rejected`. This replaces the earlier decision that only `approved` rows are loaded
and that the 59 Binance rows are `candidate` rows that must not be loaded: **at the first
production import those 59 addresses become Binance anchors.** The `status` column is
otherwise informative.

**An address already known under another name is never applied automatically [A 1]:** when a
sheet row names an address that (a) has another name in another sheet row, (b) has another
name in a trusted list, or (c) lies in a wallet group that already belongs to another entity, the
row is not loaded; it is listed as a conflict (address, both names, where each comes from) and
the analyst decides case by case in the sheet. The sheet wins over a trusted list only by that
explicit decision (a column value agreed in R1, e.g. `status = override`).

- Validation – a formal failure stops the import, nothing is loaded: header exactly the 15
  agreed columns; the address parses to a script; `cluster`, `wallet_role`, `licence_class`,
  `status` are known values (list kept in `config/labels/registry_values.yaml`, mirrored from
  the sheet's `values` tab); dates are ISO; `balance_btc_at_source` and `source_block_height`
  are numbers or empty; a named row has `cluster`, `licence_class`, `evidence` and
  `source_id`; one `entity_name` has one `cluster`. A conflict (above) does not stop the
  import; it only keeps the conflicting row out.
- Table `analytics.btc_address_registry` – insert-only, versioned like the ETF table:
  key `(network, address, fetched_at)`; all sheet columns; `origin` (`sheet` or the trusted
  source's name); `script_sha256`; `source_sha256` (the pin); `public_use` =
  `licence_class in (own, public_free)` [D 4] (for trusted lists: the source's present
  `public_use`); `withdrawn` (true when a named row disappeared, lost its name or was set to
  `rejected`). View `reporting.btc_address_registry`: the version in force per address. More
  than `--max-withdrawn` (default 10) withdrawals in one import stop it – a broken export must
  not unname half the registry.
- Effective date of a name for the "as known at the time" view [D 5]: `source_first_seen`,
  else `added_on`; for trusted lists the first pin that contains the address.
- **Refresh [A 3]:** a timer reads the sheet once a week, on Sunday (06:10 Budapest time). Installing the timer is
  its own approval inside R1; until then the import is run by hand.
- The `sources` tab is not needed for approving whole source files (answer [A 1] made that
  unnecessary); `BTC_ADDRESS_SOURCES_CSV_URL` [A 2] is reserved for reading the tab as the
  list of known `source_id` values, if the analyst wants that check.

### 2.4 Naming layer (R4)

- **Anchor** = a named address of the registry (§2.3). **A wallet group belongs to entity C when it holds at least one
  anchor of C.** Membership follows the grouping automatically: when a named wallet group absorbs
  scripts they are in the entity from that block on; no per-script adoption list [X 5].
- **Entity guard** – a transaction whose inputs lie in wallet groups of two different entities is
  not merged at all: no union is made from it, every script stays where it was, and the
  transaction is appended to `refused_merges` (`height, tx, wallet_group_a, entity_a, wallet_group_b,
  entity_b`) for the analyst. No edge order is involved [X 4]. In the whole history with the
  exchange / custodian / ETF seeds this happened 0 times [M 2026-11-18], so this is a
  safety net, not a routine path. All anchors take part – no hold-out [X 3].
- **A new anchor inside a wallet group that already belongs to another entity** is not applied:
  the import reports it as a conflict (address, both entities, the wallet group) and the analyst
  decides in the sheet [A 1]. "Once identified it stays; changed only by hand" [D 2].
- **`mixed` mark [A 4]:** a wallet group is mixed when it demonstrably holds addresses of several
  independent parties, i.e. "spent together = one owner" is false for it. A mixed wallet group gets
  no entity even if it holds anchors; its anchors name only themselves (the single address
  and its balance). In the classification its type is `mixed`, not `unidentified`.
  - Who sets it: **only the analyst**, by a sheet row with `cluster = mixed`. A rule merely
    points at candidates: a wallet group with ≥ 3 different names in it and no anchor
    [owner 2026-12-05; 13 groups on 2026-12-04]. A named entity's group that also holds other
    labels (its customers' deposit addresses labelled by third parties) is listed apart as
    "foreign labels inside an entity" (3 groups: OKX, HTX, Bitfinex), not as a candidate.
  - Cases that are mixed: a custodian spending two exchanges' coins in one transaction; reward
    addresses of different mining pools routinely spent together by one unknown operator
    (Binance Pool | F2Pool 17 242 times, F2Pool | SecPool 15 131 times [M 2026-11-18] – this
    is how a 40.3 M-script wallet group was wrongly named "Carbon Negative" from one address); a
    payment or shared-wallet service that sweeps many customers' addresses (wallet group `91101`
    [V]); a CoinJoin the L0 filter missed.
  - Cases that are not: the same name from two sources (Binance's own list and a pack's
    "Binance.com"); 40 addresses of one exchange and a single stray third-party hint (a wrong
    label, looked at individually); an exchange's hot wallet absorbing its customers' deposit
    addresses (coins in the exchange's custody).
- **Label scopes [D 7]:** every entity membership is computed twice – with all anchors and
  with `public_use` anchors only.
- Wallet group → entity is a small table (named wallet groups only), not a pass over 1.6 billion scripts.

**As built (R4, 2026-12-05)** – `blockchain/bitcoin/naming.py`, one directory per run under
`durable/naming/<UTC stamp>/` (`group_entities`, `anchors`, `conflicts`, `candidates`,
`refused_merges`, `_done.json`); it reads `parent.u32` and never writes it.
- The entity is decided with every anchor (scope `all`); the `public` scope shows the same
  entity only where one of its `public_use` anchors lies in the group – it never names a
  group the full scope does not.
- A group with anchors of several entities: the entity the **previous run** gave it stays and
  the newcomers are refused (`anchor_in_other_entity`); without a single previous entity
  nobody gets it (`several_entities`). Both are listed (table + Grafana).
- The guard lives in `wallet_groups.py` (`EntityGuard`, `advance --naming <run>`): a block
  whose merges would join two entities is replayed transaction by transaction in block
  order and the offending transaction is left out whole; `refused_merges.jsonl` is cut back to
  the checkpoint after an interruption. Not switched on anywhere yet (the tip is followed
  from R7 on); on today's chain and registry it would refuse nothing (0 shared groups).
- Each run also stores per named group its scripts and unspent BTC (one pass over `tx_io`).
- **Server run 2026-12-05 [V]** (`20261205T083706Z`, height 977 999, 30 min): 75 927 named
  wallet groups (public 75 713), 0 conflicts, 0 refused merges; candidates 2 619 cold-wallet
  addresses (2 566 groups, most of them empty today – Grafana lists those apart), 38 914
  label hints, 13 mixed candidates. Loaded into the test database (insert-only verified).
  Memory peak reported by systemd 3.5 G against an estimate of ~40 GB – not explained.

### 2.5 Candidates – what rules may do

Rules never write names [D 3]. They write rows to `analytics.btc_address_candidates`
(insert-only: address, proposed entity, rule, rule version, evidence figures, first proposed,
`public_use`) shown in Grafana. the analyst copies accepted candidates into the sheet – a row with a
`entity_name` is then a name from the next weekly read [A 1, A 3]. Rules:

1. **Cold wallet** – an unnamed wallet group that received ≥ 90 % of everything it ever received
   from one entity and ≥ 1 000 BTC. No listing limit, evaluated for every unnamed wallet group,
   re-evaluated on a schedule – removes the hidden 10 000 BTC / 1 M-script condition and the
   "one round only" limit [X 1].
2. **Third-party hint** – an address named by a third-party pack. The hint proposes the
   address only, whatever the size of its wallet group [X 6]. `not_public_use`.
3. **Own list of the named party** – addresses of a published list that are not anchors yet,
   proposed with the list as evidence. (The 59 listed Binance addresses are already sheet
   rows and become anchors at the first import [A 1].)
4. **Deposit link** (later, after V7): addresses that pay only into one entity.

**As built (R4, 2026-12-05):**
- `cold_wallet` (`cold-wallet/2`): "received" excludes what a group pays to itself (change);
  "from an entity" = every input of the paying transaction lies in groups of that entity.
  One row per address, the richest 20 of the group, with the group's balance.
- `label_hint` (`label-hint/1`): every labelled address that is not an anchor and whose group
  is not already that entity's (all label types; the cluster column tells them apart).
- `mixed_names` (`mixed-names/1`): ≥ 3 different names and no anchor [owner 2026-12-05]; one
  row with one labelled address of the group (the analyst needs an address for the `mixed` row).
- Rule 3 (own list of the named party) needs no code: `signed` / `self_published` lists are
  anchors already [A 1]. Rule 4 (deposit link) is not built.
- Table `analytics.btc_address_candidates` stores a candidate once, with the figures of the
  run that first proposed it; the view `reporting.btc_address_candidates` hides those that
  are names by now.

A candidate proposed again is not repeated; a candidate the analyst marked `rejected` in the
sheet is not proposed again by the same rule version.

### 2.6 Wallet group state and classification (R5)

- Kept per wallet group while the follower runs, as arrays indexed by wallet group id: balance, unspent
  outputs, last incoming block, last outgoing block, cost basis (value × price at creation of
  its unspent outputs – the same definition as the realised price of Phase 3; a transfer
  between two addresses of one wallet group therefore re-prices those coins. Accepted as version 1
  with its own method version [A 9]; an "internal transfers ignored" variant would be a
  separate later metric). On a merge the
  absorbed wallet group's state is added to the survivor. First-seen comes from the id itself.
  About 58 GB of files [E], memory-mapped.
- Published state [D 6]: every wallet group with ≥ 0.01 BTC (12.6 million today [V]).
- Classification [D 10], computed from the state, never stored as a name:
  **activity** by the last outgoing spend (≤ 30 d, 30–155 d, 155 d–1 y, 1–2, 2–3, 3–5, 5–7,
  7–10 y, 10 y +, never spent; `reactivated` after ≥ 1 y / ≥ 5 y; first-seen year; 30 / 90-day
  direction); **size** in the decimal bands of the brief from 0.01 BTC; **type** = the
  entity's `cluster` and the anchor's `wallet_role`, `mixed` for a marked wallet group, else
  `unidentified`. Exchanges and
  custodians are a type, not a size class.
- Own time series [D 6]: named wallet groups and wallet groups with ≥ 100 BTC (about 20 000 [V]) – daily
  balance, received, sent; a wallet group gets its past series when it first qualifies (targeted
  backfill, §2.8).

**As built (R5, 2026-12-06; code only, not yet run on the server)** –
`blockchain/bitcoin/group_state.py`, one directory per run under
`durable/group_state/<UTC stamp>/` (`state.parquet`, `cohorts.parquet`, `_done.json`).
- A **snapshot by one replay** of `tx_io` with the grouping at the tip (so a merge is the sum
  of both by construction); it is recomputed, not advanced block by block. The arrays kept
  with the follower are part of R7, where the follower switches to the new grouping.
- In memory (about 50 GB [E]), indexed by a dense group number, not memory-mapped files.
- Cost basis exact: satoshi × `price_e8` of the creating block (`tx_io.prev_height` for a
  spend), the block prices of the on-chain indicators (base + follower); coins of a block
  without a price are counted apart (`unpriced_sats`).
- `reactivated` = spent in the last 30 days after ≥ 1 y / ≥ 5 y without a spend (counted from
  the previous spend, else from the group's first block). Direction (`direction/2`) over 30
  and 90 days from received / sent netted per transaction: `idle` (both below 0.001 BTC –
  dust is no movement), `pass_through` (within 10 % of each other), `accumulating`,
  `distributing`.
- **Server run 2026-12-06 [V]** (`20261206T091154Z`, 52 min): 56 793 242 groups hold
  20 118 721.04 BTC, cost basis 1 066.75 bn USD, 12 603 915 published; one snapshot is
  3.1 GB in PostgreSQL and loads in 7 min. That run used `direction/1` and is replaced.
- **In production 2026-12-06 [V]:** rerun `20261206T193035Z` (`direction/2`, same totals),
  migration `0025`, 12 603 915 group rows + 277 cohort rows. Gate against the on-chain
  indicators: cost basis +0.0002 %, supply **+201.19363593 BTC** – `tx_io` carries every
  output, the indicators only spendable ones (read on the server [V]: genesis 50 BTC, BIP30
  100 BTC, `OP_RETURN` 51.19363593 BTC in 294 294 735 outputs – exactly the difference). R6 leaves unspendable outputs
  out of supply and cohorts and reports them apart; `tx_io` itself is not changed.
- Type = the entity's `cluster` in the naming run (both label scopes), `mixed`, else
  `unidentified`; the anchor's `wallet_role` is not used yet. No name is stored with the
  state: the reporting view joins today's naming.
- Checks inside the run: balances = created − spent per creating block; cost bases = the
  exact total per creating block; cohorts = totals in both scopes; no negative balance.
- **Moved to R6:** the tracked wallet groups' daily series (named and ≥ 100 BTC), next to
  their tables.
- Migration `0025`: `analytics.btc_group_state_runs`, `btc_wallet_group_state` (≥ 0.01 BTC,
  insert-only snapshots), `btc_group_cohorts`; views `reporting.btc_group_state_runs`,
  `btc_wallet_group_state`, `btc_group_cohorts`. How often a snapshot is stored is decided
  after the size is measured on the test database.

### 2.7 Series: two views × two scopes (R6)

| View | Meaning | Storage |
|---|---|---|
| `at_time` [D 5] | what was known when the day became final: grouping up to that day, names whose effective date is ≤ that day | insert-only, written once, never rewritten – for ML |
| `today` [D 5] | today's grouping and names applied to the whole past | insert-only **versions** (`computed_at`), the view shows the newest – for Grafana |

- Finality unchanged: a UTC day is final one day after it ended. In `at_time` a deposit counts
  on its own day only if its address was in the entity within that lag (the present rule); in
  `today` it always counts on its own day. The two views therefore differ, by design.
- `at_time` for the days before go-live is **reconstructed once**: merges by block height,
  names by effective date. After go-live its rows are frozen: a name added later with an old
  `source_first_seen` changes `today` only [A 5].
- New tables (the `exchange-flows/1` tables keep their rows, nothing is rewritten):
  entity flows 1d / 1h, entity reserve 1d, tracked wallet-group series 1d, cohort aggregates
  (size × activity × type) 1d and 1h from 2018, each with `view` and `label_scope`. Method
  version `exchange-flows/2`. Flows and reserves stay lower bounds.
- **Cohort aggregates of unnamed wallet groups in the `today` view [A 6]:** the named entities and
  the tracked wallet groups are exact after each change. For *unnamed small* wallet groups a merge
  changes their past cohort cells and their per-day history is not stored, so their `today`
  aggregates are brought up to date by a periodic replay of `tx_io` with the current grouping
  (no regrouping; [E] 1–3 hours, low priority) – the same practice as Glassnode's "mutable"
  entity metrics (its word for our wallet groups) next to its point-in-time data. Each row carries the height of the grouping
  it was computed with. Rhythm: proposed weekly, on Sunday after the registry read; the analyst
  fixes it in R6 when the run time is measured. `at_time` needs no such refresh.

### 2.7a R6 in detail (R6a approved 2026-12-06 and coded – see "R6a as built" below; not run)

Split into two deliverables, each with its own server run, test-database load and production
approval, so that each can be verified on its own:

**R6a – entity flows and reserves** (`exchange-flows/2`)

1. *Unspendable outputs.* New durable file `unspendable/` = a bit per script id for `OP_RETURN`
   scripts (a script that starts with `OP_RETURN` is unspendable as a whole) + the three
   explicit outputs (genesis, two BIP30). Built once from the scripts dataset; check: the value
   it selects in `tx_io` = 20 119 363 593 sat at height 977 999 [V: measured on
   `utxo_lifecycle`]. `tx_io` is not changed. The state (new method `wallet-group-state/2`)
   and every series leave these outputs out and report them apart; the supply gate against
   the on-chain indicators becomes an exact match. Stored `/1` rows stay.
2. *Effective date of a name.* The naming run gets one more column per anchor,
   `effective_date`: the registry's `source_first_seen` when given, else the day Node1 learned
   the address (`effective_from` / the pin date of a trusted list). No hindsight is invented:
   an address without a first-seen date is not back-dated. A read-only count per class
   (dated / not dated, per entity) is shown before any run.
3. *Join height.* For every script of a named wallet group: the first block at which it was in
   one group with an already effective anchor of its entity (from the merge log, which keeps
   the height of every merge, and the anchors' effective dates). File `entity_join/<scope>`.
   Uses today's final decisions (conflicts, `mixed`, withdrawn anchors) – the reconstruction
   says "what could have been known", not "what a past Node1 printed".
4. *One pass over `tx_io`* per label scope, both views at once, `tx_flows` reused unchanged:
   - `today`: owner of a script = its entity at the tip;
   - `at_time`: owner on day D = its entity if the join height is ≤ the last block of day
     D + 1 (finality lag 1 day, the present rule), else nobody. The reserve of day D counts
     the balance of exactly those scripts (a script that joins brings its balance on the
     day it joins – shown as its own column `joined_sats`, not as an inflow).
   Then `build_series` (reused): flows 1d, flows 1h from 2018, reserve 1d, exact USD.
5. *Tables, migration `0026`* (the `exchange-flows/1` tables untouched): run registry;
   `btc_entity_flows_1d`, `btc_entity_flows_1h`, `btc_entity_reserve_1d`, each with `view`,
   `label_scope`, `entity`, `cluster`, `computed_at`. `at_time`: one row per key, written
   once, flagged `reconstructed`. `today`: **row versions** – a new computation inserts only
   the rows whose values changed (a vanished row gets a zero row); the reporting view shows
   the newest version of each key. Insert-only, and a weekly refresh does not copy the whole
   history each time. Public reporting views read `label_scope = 'public'` only.
6. *Checks.* In the run: reserve at the tip = sum of the entity's wallet-group balances in
   the state (both scopes); hourly sums = daily sums; `today` ≥ `at_time` reserve never
   required, but both end at the same reserve once every join has happened; no public row
   for a `not_public_use` entity. On the server: `today` / `all` against label version
   `2026-12` on the common days, per entity, every difference attributed
   (`exchange_flows_compare.sh` extended).
7. *Grafana:* the exchange-flows page gets variables `view` and `label_scope` (INTERNAL);
   the old `/1` panels stay until R7.

**R6b – tracked wallet groups, cohort history, targeted backfill**

1. *Tracked wallet groups* (named, or ≥ 100 BTC at the tip: about 20 000 + the named ones):
   daily balance, received, sent (netted per transaction), with today's grouping; days
   without movement are not stored. `btc_tracked_group_1d`.
2. *Cohort history 1d* (label scope × type × size × activity: groups, coins, cost basis):
   one replay keeping a table "last spend day × type × size" updated only for the groups a
   block touches, so a day costs its transactions, not a scan of 750 million groups; the
   activity bands are range sums of that table. Daily for the whole history. **Hourly cohort
   rows are proposed to wait** until the daily ones are measured (about 3.6 million rows per
   scope daily, about 20 million hourly from 2018). `btc_group_cohorts_1d`; check: the last
   day = the stored state snapshot, every day's supply = the on-chain indicators' supply.
3. *Targeted backfill* (§2.8): `today` rows of one or two entities recomputed from `tx_io`
   filtered to their scripts; test: equals the full recomputation.

**R6a as built (2026-12-06; code and tests only, nothing run on the server)**

- design decisions: a name's effective date = the sheet's `source_first_seen` when given, else
  the day Node1 learned the address (no back-dating); hourly cohort rows wait for R6b
  measurements. The registry already carried exactly this value (`effective_from`); the
  naming run now writes it per anchor as `effective_date`, so a **new naming run** is needed.
- Files: `<durable>/unspendable/h<height>/` (`blockchain/bitcoin/unspendable.py`, built from
  the `unspendable` column of the UTXO run, not from the scripts dataset; checks: outputs pair
  up with `utxo_lifecycle`, an OP_RETURN script has no spendable output and is never spent);
  `<durable>/entity_series/<stamp>/` = `flows_1d`, `flows_1h`, `reserve_1d` + `_done.json`
  (`blockchain/bitcoin/entity_series.py`, CLI `scripts/bitcoin_entity_series.py`).
- Only FINAL buckets are written: `today` days before the tip's day, `at_time` days one day
  earlier (lag 1 day), hours before the tip's hour. A balance that joins later is booked as
  `joined_sats` on the day it becomes known; balances not yet joined are reported as
  `not_yet_joined_sats` in the summary. Unspendable outputs belong to nobody.
- Checks in the run: `today` reserve + owned unspendable = the naming balance per entity and
  scope; `at_time` reserve + pending joins = `today`; hours = days; public scope holds only
  public groups.
- Database (`0026_entity_series.sql`, loader `scripts/import_entity_series.py`): insert-only.
  `today` = row versions (changed rows + `removed` tombstones, not zero rows). `at_time`: the
  first load is a `reconstruction`; later loads only `append` the days after the stored final
  day and never restate; `--reconstruct-at-time` (analyst's order only) stores a new complete
  reconstruction, the old rows stay, the reporting views show the newest one.
- Grafana: its own INTERNAL page `node1-btc-entity-flows` (variables view, label scope,
  cluster, entity, interval) instead of changing the `/1` page.
- **Moved to R6b:** `wallet-group-state/2` (state without unspendable outputs, exact supply
  gate). The stored `/1` state still contains the 201.19363593 BTC.
- Server: `scripts/bitcoin_entity_series_run.sh plan|run|chain`, `scripts/h20_entity_series_db.sh
  test|production`.

**R6a measured [M, server 2026-12-07]:** unspendable file 829 s (20 119 363 593 sat, exact);
naming run 1 765 s; series run 822 s with 8 workers, 3.4 GB peak, 82 MB of files, 1 824 328
rows; test-database load 212 s, repeat 0 rows. `today`/`all` equals `exchange-flows/1` label
version `2026-12` to the satoshi where the names are the same (OKX, BitMEX, US Government).
Details and the attributed differences: `docs/DEVELOPMENT_STATUS.md`, entry of 2026-12-07.

**R6a in production [V 2026-12-07]:** migration 0026 and series run `20261207T211705Z`
(1 824 328 rows, load 212 s, repeat 0 rows); Grafana page `node1-btc-entity-flows`
installed. The real pre-0026 backup is `pre_m24_20261207T214558Z` (see the status entry).

Estimates [E], to be replaced by measurements: R6a one `tx_io` pass per scope ≈ the R5 pass
(52 min [M]) + join heights (unknown, expected minutes to an hour); R6b cohort replay 1–3 h.
Nothing here starts a service or a timer; the follower switch is R7.

### 2.7b R6b in detail (proposed 2026-12-09 – plan approved as a text, nothing built)

Three deliverables, one after the other; each gets its own approval for the code, for the
server run with the test-database load, and for production. On the server each is one `plan`
(read only) and one `chain` run, as R6a was.

**R6b-1 – `wallet-group-state/2` (the state without unspendable outputs)**

- The `Replay` pass of `group_state.py` leaves out the unspendable outputs with the mask that
  exists already (`blockchain/bitcoin/unspendable.py`, `Mask.rows`, used the way
  `entity_series.py` uses it). `tx_io` is not changed.
- Gate: the supply equals the on-chain indicators' supply **exactly** (the 500 BTC tolerance
  goes); the unspendable total is reported apart (`unspendable_sats` = 20 119 363 593 at
  height 977 999 [V]). The cost-basis difference (+0.0002 % in `/1`) is printed; its cause is
  looked for in this step, and a tolerance is proposed only from the measured number.
- A new run with a new `method_version`; the stored `/1` rows stay (insert-only). No
  migration if the 0025 tables are general enough – decided when the code is read; a needed
  column goes into migration 0027.
- Expected: like the R5 pass, about 52 min [M from R5], about 50 GB of memory [E].

*R6b-1 as built (2026-12-09; code and tests only, not run on the server):*
`group_state.py` is now `wallet-group-state/2`: each `tx_io` file is filtered with
`unspendable.Mask.rows` before the replay; the run fails unless the outputs left out equal
the unspendable file (count and value); `_done.json` carries `unspendable_sats` /
`unspendable_outputs`. No migration: the 0025 tables hold any method version (the
unspendable total stays in the run's file, not in the database). `import_group_state
--compare-onchain` requires the supply to be **equal** from `/2` (500 BTC only for `/1`);
the cost-basis tolerance stays 0.5 % until the number is measured – my expectation
[assumption] is that the +0.0002 % of `/1` was the priced OP_RETURN outputs and goes to 0.
Server scripts unchanged in behaviour (`bitcoin_group_state_run.sh`, `h19_group_state_db.sh`).

*R6b-1 measured (server, 2026-12-09, commit `393a7db`; test database only):*
run `group_state/20261209T205843Z`, 3 307 s, 250 MB, memory peak 4.5 GB as reported by
systemd. Supply **20 118 519.84791503 BTC** = the `/1` supply (20 118 721.04155096) minus
201.19363593 BTC, to the satoshi; 294 294 738 outputs left out; 7 323 967 537 rows replayed
+ 294 294 738 left out = 7 618 262 275, the row count of the R6a pass. Cost basis
1 066 751 983 519 USD (`/1`: 1 066 754 470 844, i.e. −2 487 325 USD); 0 sats without a
price. 56 660 491 wallet groups hold coins (`/1`: 56 793 242 – 132 751 groups held only
unspendable outputs), 12 603 822 published (`/1`: 12 603 915). Cohorts agree with the R6a
reserves at the tip: exchanges 1 397 876.38 BTC, government 164 013.67 BTC (scope `all`).
Test database: load 1 = 397 s, 1 run + 12 603 822 group rows + 277 cohort rows; load 2 =
0 rows; 5 denials; `btc_wallet_group_state` 9.4 GB with three runs (≈ 3.1 GB per run).
**Not verified yet:** the exact supply gate and the cost-basis difference against the
on-chain indicators – the test database's indicators end on 2026-11-13, so the comparison
runs only in production (`h19_group_state_db.sh production`, before anything is written).

*R6b-1 in production (server, 2026-12-09 22:28–22:38 UTC, commit `97c94cf`):*
the read-only gate passed before anything was written: supply 20 118 519.84791503 BTC on
both sides (difference +0.00000000 BTC) and cost basis 1 066 751 983 519 USD = the realised
capitalisation of `onchain-core/1` for 2026-11-28, to the dollar. So the +0.0002 % of `/1`
**was** the unspendable outputs (assumption confirmed). Backup
`/backup/node1/pre_load_20261209T222826Z` (1 323 277 084 bytes). Load 1 = 403 s, 1 run +
12 603 822 group rows + 277 cohort rows; load 2 = 0 rows; 5 denials; `production DONE`;
`btc_wallet_group_state` 6 269 MB with two runs (`/1` of 2026-12-06 kept, insert-only).

**R6b-2 – daily series of the tracked wallet groups**

- Tracked = a named group, or ≥ 100 BTC at the tip (about 20 000 + 75 927 named [V]) [D 6].
  "Ever held ≥ 100 BTC" is not proposed now: its count is unknown; the run measures and
  prints it, the analyst decides afterwards.
- Per day: balance, received, sent (netted per transaction – change is no movement), with
  **today's** grouping; a day without movement is not stored (the view carries the balance
  forward). Final days only. Unspendable outputs do not count.
- One pass over `tx_io` filtered to the scripts of the tracked groups – the pattern and the
  helpers of R6a (`naming.members`, the structure of `entity_series._range`, 8 workers). The
  whole R6a pass took 14 min [M]; this is expected in the same range [E].
- Table `analytics.btc_tracked_group_1d` (migration 0027), insert-only with **row versions**
  like the `today` view of R6a: a new run writes only the rows that changed (after a merge
  the rows of the absorbed group get `removed`). No name in the table; the view joins
  today's naming, the public view shows public names only.
- Checks: the last day's balance = the `/2` state balance per group; the named groups summed
  per day = the R6a `today` / `all` reserve per entity.
- Size unknown [E: a few million to a few tens of millions of rows]; measured on the test
  database, and the threshold is agreed with the analyst before production if it is too large.

*R6b-2 as built (2026-12-09; code and tests only, not run on the server):*

- `blockchain/bitcoin/tracked_groups.py`, method `tracked-group-series/1`, schema
  `tracked-groups/1`; output `<durable>/tracked_groups/<UTC stamp>/` (`tracked_1d.parquet`,
  `_done.json`). Inputs: the newest `wallet-group-state/2` run (the ≥ 100 BTC list and the
  balances to check against), the naming run that state run was built with, the unspendable
  file, the block times, and a full entity series run of the same naming run (check only).
- Row = (wallet group, UTC day) on which the balance moved: `balance_sats`, `received_sats`,
  `sent_sats` (netted per transaction), `txs`. The day is the block's own time, as in R6a.
  **Deviation from the plan:** "the balance is never negative" cannot be a hard check with
  that day definition – a block time that steps back over midnight can book a spend a day
  before its receipt. Such rows are counted (`negative_balance_rows`, printed, stored in the
  run row), not hidden; the hard checks are: every tracked group's balance at the tip = the
  state run's balance (a group it does not publish holds less than its publishing limit),
  no group ends below zero, and the named groups of every entity add up to the R6a
  `today` / `all` reserve on every day of the series run.
- **Deviation from the plan:** the count of groups that *ever* held ≥ 100 BTC is not
  measured here – this pass reads only the tracked groups' scripts. The R6b-3 replay holds
  every group's balance and will print it.
- Migration `0027_tracked_groups.sql`: `analytics.btc_tracked_group_runs`,
  `analytics.btc_tracked_group_1d` (insert-only row versions, `removed` tombstones, no name
  column), views `reporting.btc_tracked_group_runs`, `btc_tracked_group_1d` (names of the
  newest naming run, every label – internal) and `btc_tracked_group_1d_public`.
- Loader `scripts/import_tracked_groups.py`; server scripts
  `scripts/bitcoin_tracked_groups_run.sh plan|run|chain` (unit
  `node1-bitcoin-tracked-groups`, 8 workers, MemoryMax 64G; `chain` queues the test load) and
  `scripts/h21_tracked_groups_db.sh test|production`.
- `--entities "A,B"` on `scripts.bitcoin_entity_series build` (§2.8 simplified): a partial
  run under `entity_series_partial/`, marked `entities_filter`; its received / sent / joined /
  reserve equal the full run, inflow / outflow do not (the other entities are unknown
  counterparties); the loader and the tracked-group check refuse it.
- No Grafana page yet (proposed after the row count is measured).

*R6b-2 measured (server, 2026-12-14, commit `3a8b280`; test database only):*
run `tracked_groups/20261214T202921Z`, 371 s with 8 workers, memory peak 8.0 GB (systemd),
32 MB. 95 739 tracked groups (75 927 named, 19 966 with ≥ 100 BTC, 154 both) with
75 768 698 scripts; **2 972 776 daily rows** of 95 726 groups, 2009-01-15 … 2026-11-27; the
tracked groups hold 12 489 802.38482680 BTC at the tip; **0 rows below zero**; the named
groups add up to the R6a reserve on every day; all checks passed. Test database: 0027
applied, 3 denials, table 551 MB with indexes, `test DONE`.
An earlier run (`20261209T225307Z`) had already been loaded there on 2026-12-09 (run row
with 2 972 776 rows inserted; its output was not pasted). The two loads of the 2026-12-14
run therefore inserted **0 rows** (269 s each to compare): identical rows make no new
version – confirmed at real size. As with the naming runs, a run that changes nothing gets
no row in the run registry. 279 groups differ between their last final day and the state
run's tip balance: movement on the tip day (2026-11-28, not final); the builder's own
check, which includes the tip day, found every group equal.
**Not verified:** the speed of the reporting views in Grafana; row versions on a real
change (a merged group) – only a run at a later height shows that.

*R6b-2 in production (server, 2026-12-14, commit `d4bfd06`):*
backup `/backup/node1/pre_m27_20261214T214250Z` (1 630 987 135 bytes) taken before the
migration; migration 0027 applied to `node1`; load 1 = 293 s, 1 run + 2 972 776 rows
(0 tombstones); load 2 = 0 rows; the 3 denials hold; `production DONE`. Table 551 MB with
indexes. Same figures as the test database (95 726 groups with rows, 2009-01-15 …
2026-11-27, 0 rows below zero); the run registry holds the run of 2026-12-14 20:35:32Z.
By type: exchange 75 918 groups / 2 506 236 rows, unidentified 19 799 / 465 258,
custodian 7 / 1 003, government 2 / 279.

**R6b-3 – daily history of the cohorts**

- Row: day × label scope × type × size band × activity band → groups, coins, cost basis. The
  bands are the R5 definitions (`SIZE`, `ACTIVITY`, `naming_types`). Type comes from
  **today's** naming and the grouping is today's – hindsight, stated with the data.
- One replay of the whole history. Per group: balance, cost basis, day of the last spend (as
  in R5); next to it a small table "type × size × last-spend day" changed only by the groups
  a block touches. The activity bands are range sums of that table, so a day costs its
  transactions, not a scan of 750 million groups. 1–3 h [E], about 50 GB of memory [E].
- Daily rows for the whole history (about 3.6 million rows per scope [E]). **No hourly
  cohort rows yet** (design decision 2026-12-06: after the daily ones are measured).
- Table `analytics.btc_group_cohorts_1d` (migration 0027 or 0028, depending on whether it
  ships with R6b-2), insert-only; one run = one complete history, a new run is a new
  version, the view shows the newest.
- Checks: the last day = the cohort snapshot of the `/2` state; **every day's** supply = the
  on-chain indicators' daily supply, exactly; the cost basis is printed next to the
  indicators' realised capitalisation with the difference.

*R6b-3 as built (2026-12-14; code and tests only, not run on the server):*
`blockchain/bitcoin/cohort_history.py` (`group-cohorts-1d/1`), `scripts/bitcoin_cohort_history.py`
(`plan` / `build` / `status`), `scripts/bitcoin_cohort_history_run.sh` (`plan|run|chain`, unit
`node1-bitcoin-cohort-history`, one process, MemoryMax 64G), migration
`0028_group_cohorts_1d.sql`, `scripts/import_group_cohorts.py`,
`scripts/h22_group_cohorts_db.sh`, `tests/test_bitcoin_cohort_history.py`.
- It reuses the replay of `group_state.py` (`Replay.add` got an optional `before` hook and
  returns the touched groups; without the hook it behaves as before, the `/2` rows are
  unchanged) and feeds it the `tx_io` rows day by day. The table "type pair (all, public) x
  size band x last-spend day" holds count, coins and the cost limbs (exact integers).
- **Day end** = the state after the last block up to which no later day had been seen
  (block times step back; a cohort needs a real state of the chain). **Activity** = whole
  days since the `seen` day of the last spend. **A block without a price stops the run.**
- Deviations from the plan above, with the reason:
  - "every day's supply = the on-chain indicators, exactly" is **not a gate of the build**:
    the indicators sum by each block's own day, the cohorts follow the block order. `h22`
    prints the comparison (days equal / different, the largest difference, the days) – read
    only. Gates of the build: every day the rows add up to all coins that exist and nothing
    is negative; the cost adds up to the exact total per creating block every 365 days and
    at the tip; at the tip count, coins and cost per scope x type x size band equal the
    cohorts of the `/2` state run, and supply, cost and groups with coins equal its totals.
  - The activity split is not compared with the state run (days there, seconds at the tip
    block's time here would put a group next to a band edge into the neighbouring band).
  - The table stores one complete history per run (`computed_at` in the key) instead of row
    versions: with a new grouping most rows change anyway. A run with the content of a
    stored run inserts nothing; an older run is refused.
- The run also counts the wallet groups that held ≥ 100 BTC at the end of any day
  (`groups_ever_at_or_above`; the question left open in R6b-2). It is stored with the run,
  not in the rows.
- Measured here only at small size: 1.4 million touched groups per second for the table
  update, 5 ms per day for the band sums (25 type pairs, 6 600 days). **Not measured:** run
  time (1.5–3 h [E]), memory, the number of rows, the load time and the table size.
- No Grafana page yet.

*R6b-3 measured (server, 2026-12-14, commit `31e669a`; test database only):*
run `cohort_history/20261214T221423Z`, 3 414 s in one process, memory peak 4.6 GB (systemd),
12 MB. **1 315 191 rows** (all 659 849, public 655 342) for 6 538 days, 2009-01-09 …
2026-11-27; every gate of the build passed; the tip equals the state run (56 660 491 groups,
20 118 519.84791503 BTC, 1 066 751 983 519 USD). 74 blocks are dated before a day already
seen. **750 519 wallet groups held ≥ 100 BTC at the end of some day** (19 966 at the tip).
Test database: 0028 applied, load 127 s, second load 0 rows, 3 denials, table 289 MB,
`test DONE`. Against the on-chain indicators (6 518 days in both; the test database's
indicators end on 2026-11-13): supply equal to the satoshi on 6 483 days, different on 35
(largest 400 BTC, all in 2009–2013, the cohorts lower on the earlier day – the blocks dated
back); cost basis equal to the dollar on 6 489 days, largest difference 0.029 %.
**Not verified:** the view's speed in Grafana. Rows exist for 6 532 distinct days; the 6
days without a row are taken to be 2009-01-03 … 08, before any spendable coin [A].

*R6b-3 in production (server, 2026-12-15, commit `a6ec12e`):*
backup `/backup/node1/pre_m28_20261215T111356Z` (1 674 678 154 bytes) before the migration;
migration 0028 applied to `node1`; load 125 s, 1 run + 1 315 191 rows; second load 0 rows;
the 3 denials hold; table 289 MB; `production DONE`. Against the on-chain indicators, now
to the last final day (6 532 days in both = every day with rows): supply equal to the
satoshi on 6 497 days, different on 35 (≤ 400 BTC); cost equal to the dollar on 6 503 days,
largest difference 0.029 %; 2026-11-25 … 27 equal in supply and cost. With this all three
parts of R6b are in production.

*Grafana page for the history rows (2026-12-15; code only, not installed):*
`scripts/build_grafana_group_history_dashboard.py` → `node1-btc-group-history.json`
("Bitcoin wallet groups: history"). Cohort charts from `reporting.btc_group_cohorts_1d`
(coins and group counts by size band, coins by time since the last spend, share of coins in
groups that have not spent for 1 / 5 years, cost basis per coin by band, named types) with
the variables label scope, type and "every N days"; tracked-group panels from
`reporting.btc_tracked_group_1d` (the 10 largest groups of the chosen entities, their daily
net movement, the largest unidentified groups). Internal page. The queries ran here against
the small test run on PostgreSQL 16; **speed at real size is not verified.**

**Targeted backfill (§2.8) – simplified.** The full R6a recomputation takes 14 min [M], so
no separate backfill machinery is built. The series builder gets an `--entities` filter
(only the scripts of the given entities) with a test that its rows equal the matching rows
of the full run. After a new name the full run is the normal path; the filter is for a
quick check. It ships with the R6b-2 code.

Not in R6b: the follower switch and live updating (R7), MCP (R8), hourly cohorts,
`wallet_role`, a cost basis that ignores internal transfers, any change to the `/1` code,
rows or follower.

### 2.8 Targeted backfill

A new anchor, a withdrawn anchor or a `mixed` mark changes the membership of one or two
entities. Their `today` series are recomputed from `tx_io`, filtered to the scripts of the
affected wallet groups and to the blocks since the oldest of them; new versions are inserted.
[E] minutes for an ordinary wallet group, at most the time of one full flows pass (33 min today
[M: `flows` 1 973 s]) for the largest. A full rebuild of the grouping is needed only when rule
L0 / L1 itself changes – that is a new `grouping_version`, not a routine.

### 2.9 MCP servers (R8) [D 7]

Internal: on Node1, read-only database role, only the MCP port, behind Tailscale Funnel with a
secret key – enabling Funnel is a network change and needs its own approval (hard rule 7).
Public: on Cloud Run, fed with rows already filtered on Node1 to `label_scope = public`;
`not_public_use` rows and unverified names never leave Node1. Detailed design is written when
R6 is done; nothing earlier depends on it.

---

## 3. Steps

Order and why: R1 first – it is independent of everything else, small, and gives the analyst the
tool he approves names with. R2–R3 rebuild the base once. R4–R6 are useless before R2–R3 and
build on each other. R7 switches production only when R6 is verified against `2026-12`.

Common to all steps: tests in `tests/` (DB tests only on `node1_restore_check_20261026`),
ruff + full pytest before every commit, server commands given read-only first, status document
updated. "DB" lists every database write; "none" means files only.

### R0 – Preparation (no effect on the running system)

- Record the server venv's package versions and add a constraints file so the server and the
  tests use the same versions [X 8] (read-only `pip freeze` on the server first).
- Read-only tools: default stamp `20261202/l1` (the November stamps are deleted).
- `h15_exchange_flows_live_db.sh`: check tables filtered by label version [X 7].
- Dashboard note: Binance flows are movements between its own cold / hot wallets, not customer
  deposits [X 9] – a text panel; other Grafana changes are a separate topic.
- Rewrite the project rules rule 13 (exchange-flow part) and `PHASE5_PLAN.md` §2 for [D 3–5] and
  [A 1, A 5, A 8].
- Optional: install `smartmontools` [D 9] (a package install on the server – own approval).
- DB: none. Services: none. Time: one working round.

### R1 – Address registry from the sheet (first deliverable)

- Builds: `collectors/address_registry_sheet.py` (parse, validate, fetch, pins),
  `scripts/address_registry_fetch.py`, `scripts/import_address_registry.py`, migration `0023`
  (table + view, insert-only grants), `scripts/h17_address_registry_db.sh test|production`,
  a read-only check report (for each named address: seen on chain or not, its present
  wallet group, balance, present owner in `2026-12` – reuses `entity_checks.check_addresses`).
- Reuses: the ETF sheet pattern end to end; `labels.address_to_script`.
- Also builds: the take-over of the trusted lists (`origin` = source name) from the pinned
  label registry; the conflict list; units `node1-address-registry.service` / `.timer`
  (weekly, Sunday) and their installer.
- Tests: header / enum / date refusals; every named row loaded whatever its status,
  `rejected` not; a row naming an address known under another name (other sheet row, trusted
  list) is kept out and listed, the rest loads; trusted `signed` / `self_published` / curated
  (`proven`, and `indirect` as internal) addresses are names, third-party ones are not; second import inserts 0 rows;
  changed row = new version; withdrawal; the `--max-withdrawn` stop; UPDATE / DELETE denied
  for the writer role; the link is never printed.
- Owner's part: put the CSV link of the `addresses` tab into the server `.env` as
  `BTC_ADDRESS_REGISTRY_CSV_URL`.
- DB: migration `0023` + import – test DB first, then production with a `pg_dump` backup
  (`/backup/node1/pre_m23_<UTC>/`), each on its own approval.
- Services: the weekly timer [A 3] – installed as the last part of R1, on its own approval,
  after the production import was verified.
- **Effect on the running system: none.** The table is filled but nothing reads it until R4;
  the `2026-12` series do not change. Before the production import a read-only report shows
  every row that would become a name (the 59 Binance rows among them) and every conflict.
- Time: [E] seconds per import.

### R2 – Durable script id

- Builds: `blockchain/bitcoin/durable_ids.py` + launcher: permutation, new index,
  `script_sha.bin`, `height_first_id.npy`, `tx_io/` for the whole history; the append path
  for new blocks (used from R7).
- Reuses: `script_ids.Index`, `output_scripts`, `tx_inputs`, scripts dataset of `20261202`.
- Tests: ids follow first appearance; a second build is byte-identical; appending blocks one
  by one gives the same files as a build to the same height; full-hash confirmation rejects a
  forged prefix; restart after an interrupted append.
- Verification on the server: every old id maps to exactly one new id; `tx_io` row and satoshi
  totals equal the December run's (3 998 471 052 outputs at the November height [M], December
  figures from its `_done.json`); supply at the tip equals the UTXO run.
- DB: none. Services: none (a waiting unit for the long run, as the existing launchers).
- **Measured on the server 2026-12-04 [M]:** 2 h 3 min (ids 833 s, hash file + index +
  lookup check 4 951 s, `tx_io` 1 587 s); memory peak 101.9 GB (limit 128 G); 129 GB on disk.
  All six checks true; unspent value at block 977 999 = 20 118 721.04 BTC.

### R3 – Grouping on disk + merge log

- Builds: `blockchain/bitcoin/wallet_groups.py` (parent array, union "older survives", merge
  log, checkpoint / restart), history replay from `tx_io`, block-by-block advance.
- Reuses: L0 flags and the L1 edge construction of `entity_cluster.py` / `entity_inputs.py`.
- Tests: older id always survives; replay in one run = replay block by block = replay with a
  restart in the middle; membership at a past height rebuilt from the merge log; truncation
  after a crash.
- **Verification on the server (the acceptance test of R2 + R3):** the partition of all
  scripts must be identical to December's `entity_map.npy` mapped through the permutation –
  751 740 321 wallet groups [M], 0 scripts in a different group. (December was run with the analyst
  guard; if its `_cluster_done.json` shows refused merges, exactly those are the allowed
  differences and are listed.)
- DB: none. Services: none.
- **Measured on the server 2026-12-04 [M]:** about 78 minutes (4 354 s at block 950 000);
  memory peak 38.9 GB (limit 64 G); 11 GB on disk. 845 249 024 merges, 751 740 321 wallet
  groups (the December number), 1 234 784 transactions left out by L0.

### R4 – Naming layer and candidates

- Builds: anchors → wallet group → entity (both label scopes), entity guard with
  `refused_merges`, conflict report of the import, `mixed` mark, candidate rules 1–3 and
  their table (migration `0024`), a Grafana page for candidates, refused merges and conflicts.
- Reuses: `by_block_pairs` logic of `exchange_flows.py` for the cold-wallet figures;
  `labels.py` registry as the source of hints.
- Tests: a wallet group with an anchor is in the entity from the anchor's block, absorbed scripts
  follow; two-entity transaction → no union at all, listed, independent of input order;
  anchor inside another entity → conflict, not applied; `mixed` blocks naming; a rule never
  writes to the registry; public scope ignores `not_public_use` anchors; cold-wallet rule
  proposes the dropped Binance wallet (wallet group of script `bc1qmckt…zlu5`, 9 972.5 BTC [V]).
- Verification on the server (read-only report): with the anchors in force by then, each
  entity's wallet groups and balance next to the `2026-12` owner's – every difference explained
  by a named cause (named in the registry or not; rule now only proposes).
- DB: migration `0024` + candidate rows (test, then production with backup).
- Services: none yet (rules run by hand until R7).
- Guard and history: when R3's grouping is replayed for R4 the guard is applied with the
  anchors in force at that moment; a refused merge changes the grouping, so this replay
  (R3 time, [E] 20–40 min) is repeated once here if any anchor pair is ever co-spent.

### R5 – Wallet group state and classification

- Builds: state arrays advanced with the grouping, history replay over `tx_io` + prices,
  published state for ≥ 0.01 BTC (migration `0025`: current-state table + daily cohort
  source), classification functions, tracked wallet-group series files.
- Reuses: price lookup and cost-basis rules of Phase 3 (pre-market zero cost, external
  reference rate 2010–2011, daily reference to 2017, minute reference from 2018).
- Tests: state after a merge = sum of both; balance bands of a synthetic chain; activity
  bands at their exact boundaries (30 d, 155 d, 1 y …); `reactivated`; replay = block by block.
- Verification on the server: wallet groups and BTC per balance band equal the validation table of
  the brief §1.5 at the December height (56 660 491 wallet groups, 20 118 519.85 BTC [V]); total
  balance = supply; total cost basis = realised capitalisation of Phase 3 at the same height.
- DB: migration `0025` + load (test, then production with backup). 12.6 million current-state
  rows; **this table is a snapshot replaced by versions, its size and refresh rhythm are
  measured on the test DB before the production step is proposed.**
- Time [E]: 1–3 hours for the history replay (7.5 billion `tx_io` rows); storage [E] 58 GB.

### R6 – Series, cohort aggregates, backfill, Grafana

- Builds: `exchange-flows/2` entity flows / reserves in both views and scopes, tracked wallet-group
  series, cohort aggregates, the reconstruction of `at_time` for the past, targeted backfill,
  loader, migration `0026`, dashboard variables `view` and `label_scope`.
- Reuses: `tx_flows` / `build_series` definitions of `exchange_flows.py` unchanged;
  `import_exchange_flows.py` conflict check; `exchange_flows_compare.sh` extended to compare
  `exchange-flows/2` with a `/1` label version.
- Tests: `today` = a from-scratch computation with the final grouping and names; `at_time`
  row of a day does not change when a later name or merge arrives; backfill after a new
  anchor = full recomputation; reserve at the tip = sum of wallet group balances per entity; hourly
  sums = daily sums; public scope never contains a `not_public_use` entity.
- Verification on the server: `today`, scope `all`, against `2026-12` on the common days –
  per named owner, every difference attributed (addresses named or not, cold-wallet rule
  now a candidate, third-party hints no longer names).
- DB: migration `0026` + loads (test, then production with backup).
- Time [E]: one flows pass per view × scope (33 min each today [M]) + cohort replay 1–3 h.

### R7 – One code path, follower switch, retiring the monthly recomputation

- Builds: service + timer `node1-wallet-groups-live` (advance ids → grouping → naming → state →
  final days → import), health-check entry, runbook; `monthly_recompute.sh` and the
  `exchange-flows/1` follower marked retired.
- Tests: follower from height H to the tip = history build to the tip (same files, same rows);
  crash at every stage boundary resumes without loss or duplicate; a reorg stops it.
- Switch (each line its own approval): run the new follower by hand next to the old one →
  compare final days for at least 7 days → enable the new timer → disable
  `node1-exchange-flows-live` (its `2026-12` rows stay) → dashboard default to
  `exchange-flows/2`.
- Rollback: the old follower's state under `20261202/l1` is not touched; re-enabling its
  timer continues `2026-12` from where it stopped.
- DB: rows of final days only (insert-only). Services: one timer added, one disabled.

#### R7 in detail (proposed 2026-12-15 – a plan only; nothing built, every sub-step needs approval)

Where we start [M, server]: ids, grouping, naming, state and all series stand at height
977 999 (2026-11-28). Every derived step is a full pass from genesis and was measured:
naming 1 765 s, entity series 822 s, tracked groups 371 s, state 3 307 s, cohort history
3 414 s. What does not exist yet: anything that brings new blocks into the durable files
(`Durable.append` is written and tested, nothing calls it), and the unspendable outputs of
new blocks (`unspendable.build` reads the frozen UTXO run `20261202`).

**Proposal: the daily job recomputes, it does not patch.** New blocks are appended to the
ids and the grouping (both incremental by design); then naming, entity series and tracked
groups are rebuilt from genesis every day – about 50 minutes [M]. "Follower = history
build" is then true by construction (it is the same code), there is no adoption list and no
second code path to keep equal [X 5]. The loaders already store only what changed (row
versions) and final days only. An incremental series follower would save the 50 minutes and
is not proposed now.

**R7a – block feeder (files only, by hand).** `scripts/bitcoin_group_follow.py`:
- reads new blocks from Bitcoin Core (localhost RPC, read only) up to the last block the
  on-chain follower has followed – that follower owns the reorg guard, the confirmation
  depth and the block prices (`live/tail/blocks.parquet`), as §2.2 says;
- per block `Durable.append` (refuses a block that does not build on the checkpoint), then
  `WalletGroups.advance()`;
- unspendable outputs of the new blocks: an OP_RETURN script is recognised from the block
  itself (script starts with 0x6a); the three listed coinbase outputs are history. New
  function `unspendable.extend` writes the mask of the new height from the previous one;
  a test proves `extend` over a range = `build` over the same range;
- stores address text for new scripts (the naming report's candidates read addresses from
  the frozen scripts dataset today; without this a new script has no address in a
  candidate row).
Tests: feeder from height H to the tip gives byte-equal `tx_io`, ids, merge log and mask as
the history build to the tip; a crash after every write resumes without loss or duplicate;
a block with a wrong previous hash stops it. Server: one run by hand from 978 000 to the
tip (about 2 500 blocks [E]); read-only comparison of the tip totals with the on-chain
indicators (the `/2` state gate is exact).

**R7b – the daily chain (by hand first).** One script `bitcoin_groups_daily.sh`:
feeder → naming build (registry as loaded) → dates → entity series → tracked groups →
loads of the three runs into the database. Sundays, after the registry's sheet read, also
state → cohort history (+ about 2 h). A stage that fails stops the chain; the next start
continues after the last finished stage (each stage's `_done.json` is its checkpoint).
Health-check entry: age of the newest loaded final day. Telegram on end.

**R7c – parallel run.** The new chain writes only `exchange-flows/2` tables, the running
`exchange-flows/1` follower only its own – they do not touch each other. The chain runs
for at least 7 days (by hand or by its timer, the analyst's choice) next to the old
follower; a read-only script prints, per day and per entity that both name alike, the
reserve of `/2` (today, all) next to `/1` (`2026-12`). OKX, BitMEX, Crypto.com and the two
government wallets were equal to 0.01 BTC on 2026-11-27 [M]; they must stay so.

**R7d – switch (each line its own approval, as in the step list above).** Enable
`node1-wallet-groups-daily.timer` → disable `node1-exchange-flows-live.timer` (its rows and
its state under `20261202/l1` stay) → the dashboards default to `exchange-flows/2` →
`monthly_recompute.sh` and the `/1` follower marked retired in the runbook.

**Decisions the analyst is asked for before R7b (R7a does not depend on them):**
1. Daily full recomputation as proposed (about 50 min a day, one code path), or build an
   incremental series follower (more code, a second path to verify)?
2. State and cohort history weekly. A state run stores 12.6 million groups ≈ 3.1 GB in the
   database [M]; weekly that is ≈ 160 GB a year. Proposed: from R7 on the state run
   publishes groups from 1 BTC (972 532 groups, ≈ 0.25 GB a run [E]); the cohorts keep
   every group. Alternative: keep 0.01 BTC and store the state monthly.
3. Run directories on disk (per day ≈ 0.4 GB [E] for naming + series + tracked): the job may
   delete all but the newest 14 of each kind – a standing approval for that deletion is
   needed (hard rule 9) – or nothing is deleted and the analyst clears by hand.
4. Start time: proposed 02:30 UTC daily (the day before is final after midnight; the
   on-chain follower runs every 15 minutes), Sunday's registry read moved before it.
5. `at_time` at the live edge: a name counts from the day after the registry first held it
   (the rule of R6a, unchanged) – confirm.

**design decisions (2026-12-15) on the five points above:**
1. Daily **full recomputation**; no incremental series follower.
2. From R7 the state run publishes wallet groups from **1 BTC**, weekly; the cohorts keep
   every group (code change in R7b).
3. Run directories: the daily chain keeps **the newest 14 of each kind and deletes the
   older ones by itself** – a standing approval that covers only the chain's own run
   directories (naming, entity series, tracked groups, state, cohort history, unspendable
   mask). It does not cover database rows, backups, the stamp `20261202` or any `/1` file.
4. Start daily at **02:30 UTC** (3:30 GMT+1); the Sunday sheet read moves before it.
5. `at_time`: a name counts from the day after the registry first held it – confirmed.

**R7a as built (2026-12-15; code and tests only – not run on the server).**
`blockchain/bitcoin/group_follow.py`, CLI `scripts/bitcoin_group_follow.py plan|run|status`,
server wrapper `scripts/bitcoin_group_follow_run.sh plan|run [max blocks]` (one transient
unit by hand; no timer, no database).
- Per block: the bytes of the scripts the block creates go to the script log
  `<durable>/follow/script_bytes.bin` + `script_end.u64` (script id → bytes for every id
  from the history's script count on), then `Durable.append`. A crash in between is cut off
  at the next start. Then `WalletGroups.advance()` and `unspendable.extend`.
- Stops, writing nothing more: stored tip not on Core's chain; a block not building on the
  stored one; a block whose time, spendable or unspendable satoshis differ from the on-chain
  follower's row (`live/tail/blocks.parquet` – an exact per-block gate); the on-chain tail
  not holding the next block.
- `unspendable.extend`: the file of the new height from the newest older one and the script
  log – OP_RETURN scripts as bits, outputs of scripts longer than 10 000 bytes listed; a
  spent unspendable script stops it. `build` / `load` unchanged. Simpler than planned: no
  per-block journal of unspendable outputs is kept, the script log is enough.
- Addresses of followed scripts for the naming candidates come from the script log
  (`group_follow.addresses`, wired into `scripts/bitcoin_naming.py`).
- Found while reading: naming, entity series, state, tracked groups and cohort history
  already read `tx_io_tip/`; nothing had to change there.
- Tests (7, synthetic chain): feeding from block 30 gives byte-equal ids, `tx_io`, merge
  log, `parent.u32` and the same mask as the history build; a second run changes no file;
  crashes after the script bytes, before the checkpoint, before the wallet groups and before
  the mask resume to the same bytes; reorg / differing block leave every file unchanged.
  Not tested here: real blocks from Bitcoin Core, speed and memory at 1.6 billion scripts,
  a state run on fed files (its inputs are byte-equal, so it was not repeated).

**R7a measured – first server trial (2026-12-15 16:26:58–16:28:44 UTC, `bd8225e`).**
- 20 blocks (978 000 … 978 019), `DONE`; ids, wallet groups and the unspendable mask all at
  978 019 with the same block hash; masks `[977999, 978019]`.
- 40 516 new scripts; 30 635 new merges; 0 refused merges; the per-block gate against the
  on-chain follower (time, spendable and unspendable satoshis) held on all 20 blocks.
- Unspendable outputs: +50 494 outputs, +2 satoshi.
- 106 s wall clock, 42 s CPU, 4.4 GB memory peak. The last 14 blocks took 47 s
  (≈ 3.4 s per block) [M]; the process mostly waits – assumed to be Bitcoin Core's
  `getblock … 3`, not proven (the next run logs seconds per stage). Estimate [E]: the
  backlog of ≈ 2 300 blocks 2–2.5 h, a day's 144 blocks ≈ 8 min.

**R7a measured – run to the tip (server, 2026-12-15, `cd6a1d8`).**
- 2 297 blocks (978 020 … 980 316), `DONE`; ids, wallet groups and mask all at **980 316**
  with the same block hash, the tip on Core's chain; 12 newer blocks were waiting at the end.
- 5 467 736 scripts since the history; 0 refused merges; the per-block gate against the
  on-chain follower held on all 2 297 blocks.
- 1 411 s = **0.61 s per block** [M] (the trial's 3.4 s was a cold start; the 2–2.5 h
  estimate was too cautious): Core 820 s (58 %), append 296 s, decode 146 s, index lookup
  116 s, wallet groups 26 s, mask 8 s. Memory peak 2.6 GB. A day's 144 blocks ≈ 1.5 min [E].
- Unspendable at 980 316: 298 862 234 outputs, 201.22185872 BTC, 28 171 904 OP_RETURN scripts.

**Design decision (2026-12-15): the state is computed daily, loaded weekly.** Tracked groups
need a state run of the same height (selection of the groups with >= 100 BTC and the balance
check), so the daily chain builds the state every day (+55 min [M]) and loads it into the
database only on Sundays. The daily chain is therefore about 1 h 50 min [E]
(02:30 → about 04:20 UTC), not the 50 minutes stated above.

**R7b as built (2026-12-15; code and tests only – not run on the server).**
`scripts/bitcoin_groups_daily.py` (the chain), `scripts/bitcoin_groups_daily.sh
plan|run [files|test|production] [auto|yes|no]` (one transient unit by hand).
- Stages, each an existing command: follow → naming → entity series → state
  (`--publish-min-btc 1`, new switch of `scripts/bitcoin_group_state.py`) → tracked groups →
  weekly: cohort history → loads (naming, entity series, tracked groups daily; state and
  cohorts weekly) → prune. The inputs are passed explicitly (`--naming`, `--state`,
  `--series`), so a stage never picks up a run of another height.
- A failed stage stops the chain; nothing after it runs. A result that exists for the
  present height and the same inputs is not computed again.
- Weekly = Sunday (UTC), or no weekly load into this target for 7 days (so a failed Sunday
  is made up for on Monday); `--weekly yes|no` overrides. What was loaded where is kept in
  `<durable>/daily/_loaded.json`, per target database.
- Loads only with a target (`test` / `production`); default is files only. Production needs
  `--confirm-production`. No backup per load: the nightly `node1-pg-dump` runs at 01:37 UTC,
  the loaders are insert-only.
- Prune: of naming, entity_series, group_state, tracked_groups, cohort_history the newest 14
  finished runs stay; of the unspendable masks the newest 14 and the history's own. Never
  deleted: the runs of this chain run, the runs last loaded into either database, unfinished
  (`.tmp`) directories, anything else. A path that leaves the durable root is refused.
- Health check: `entity_flows_1d` (newest row of `analytics.btc_entity_flows_1d`, alert at
  60 h), live only once `/var/lib/node1/groups_daily.enabled` exists.
- Written but NOT installed (R7d): `deploy/systemd/node1-groups-daily.service` / `.timer`
  (02:30 UTC, production), `scripts/install_groups_daily_timer.sh`.
- Consequence of the 1 BTC limit: from the first weekly load the lists of the Grafana page
  "wallet groups" (largest, reactivated, accumulating / distributing) hold only groups with
  at least 1 BTC; the size and activity cohorts still count every group.
- Tests (11): order; weekday vs Sunday vs overdue week; a failure at four different stages
  stops and the next start continues without repeating a build; parts at different heights
  refused; prune; plan writes nothing; production needs the confirmation; the real command
  lines of series / state / tracked / cohorts run through the chain on a test chain.
  Not tested here: the naming command inside the chain (same arguments as
  `bitcoin_entity_series_run.sh`), the loaders against PostgreSQL for a second run at a
  later height, times on the server.

Not in R7: MCP (R8), `wallet_role`, hourly cohorts, any change to stored `/1` rows, deleting
the December stamp `20261202` (it stays as the rollback until the analyst decides).

### R8 – MCP servers

Designed after R6 (§2.9). Internal server first; Funnel on its own approval; public server
last, with `label_scope = public` data only.

---

## 4. Remaining validation and where it fits

| Item | What | When |
|---|---|---|
| V7 | how often does L1 alone find a published address | **done 2026-12-04 [V]** as leave-one-out on the wallet groups (share of an entity's anchors whose group holds another anchor of the same entity): CheckSig 98.8 %, OKX 97.8 %, MEXC 97.0 %, BitMEX 83.7 %, KuCoin 75.9 %, HTX 60 %, Deribit 35.3 %, Binance 28.0 %, Bybit 11.1 %, Bitget 10.7 %, Kraken / Gate / Crypto.com / Bitfinex / Robinhood 0 %. L1 finds hot wallets and deposit addresses; single-address cold wallets are found only by naming. Wallet groups with anchors of two entities: **0** (no guard replay for R4). `mixed` candidate threshold [owner 2026-12-05]: ≥ 3 different names and no anchor (13 groups); groups of a named entity holding other labels are listed apart (3) |
| V9 | check of the CoinJoin filter L0 | **deferred [owner 2026-12-05]** – needs an external CoinJoin list (a new source, to be approved); the filter is unchanged and the grouping equals December's script by script; if it ever changes L0 that is a new `grouping_version` and R3's replay is repeated (78 min measured), the ids of R2 stay |
| ~75 000 BTC | Binance-named wallet groups not on Binance's list (e.g. third-party-hint wallet group `1155275338`) | answered by R4's report: hints stop naming; what remains is listed per wallet group |
| `218451905` | the largest wallet group (40.4 M scripts) unidentified | R4 candidates page (which entities pay into it, where it pays) – a read-only analysis, no name without the owner |

## 5. The present data

- `2026-11` and `2026-12` rows in `analytics.exchange_flows_*` stay as they are; nothing is
  updated or deleted. The dashboard keeps showing `2026-12` until the R7 switch.
- The follower keeps running on `2026-12` (`20261202/l1`); January 2027 has no monthly cycle
  [D 8]. Its unbounded `adopted` list [X 5] is tolerated until R7; its size is reported by
  `status` and is to be watched (912 206 scripts after one month in November [M]).
- The December stamp `20261202` stays on disk at least until R3's acceptance test passed and
  R7 is switched – it is the input of R2 and the rollback of everything.
- `monthly_recompute.sh all` is not used.

## 6. Defects of the brief §4 – what happens to each

| # | Defect | Fate |
|---|---|---|
| 1 | hidden listing limit, one round only, in `cold_wallets()` | gone in R4: rule evaluates every unnamed wallet group and only proposes |
| 2 | unstable script / wallet group ids | gone in R2 / R3 |
| 3 | 20 % hold-out inside the production run | gone in R4 (no hold-out); validation is a separate run (V7) |
| 4 | edge order decides in `_union_guarded()` | gone in R4: a two-entity transaction makes no union |
| 5 | follower's `adopted` unbounded | gone in R7 (no adoption list); tolerated and watched until then |
| 6 | one third-party address names up to 10 000 scripts | gone in R4: hints propose a single address |
| 7 | H15 check tables ignore the label version | fixed in R0 |
| 8 | no constraints file for the server venv | fixed in R0 |
| 9 | Binance dashboard flows are cold / hot movements | note in R0; real customer flows need deposit addresses nobody publishes [V] |

The present code is not patched for 1–6: it stays as it is until it is retired.

## 7. Rollback points

- R1: a table nobody reads yet – no rollback needed; the backup precedes the migration.
- R2–R5: new files under `bitcoin_entities/durable/`; deleting them (with approval) restores
  the previous state completely. Production is untouched.
- R4–R6 migrations: additive (new tables / views), each after a `pg_dump`.
- R7: the old follower can be re-enabled at any time before its stamp is deleted.

## 8. What this plan does not contain

- No change / deposit heuristics (5b-2), no coinbase-tag attribution (5b-3) – separate
  proposals after V7.
- No new label source is collected by this plan. By [A 8] a source whose use cannot be
  legally supported may be used, marked `not_public_use` (it never leaves Node1 and never
  enters the public scope); starting the collection of any new source still needs the
  analyst's approval for that source (hard rule 2).
- No identification of company treasuries from the chain (not possible, result of 2026-11-25).
- No Satoshi / Patoshi attribution until the licence of the block list is checked [D 10].
- No Grafana redesign beyond the variables and pages named above.
- No other chains: the registry has a `network` column, only `bitcoin` is read.

## 9. the analyst's answers of 2026-12-04 [A n]

The nine questions of the first version of this plan, as answered by the analyst.

1. **[A 1] What is a name.** (a) The trusted lists already in use (`signed`,
   `self_published`, curated `proven`) count as named and need not be copied into the sheet;
   third-party hints stay candidates. (b) Every sheet row with a `entity_name` is a name from
   the next read, whatever its `status` (only `rejected` keeps a row out) – this replaces
   "only `approved` rows" and the `candidate` state of the 59 Binance rows. (c) An address
   already known under another name is not applied; it is listed and handled case by case.
2. **[A 2]** `.env` names `BTC_ADDRESS_REGISTRY_CSV_URL` and `BTC_ADDRESS_SOURCES_CSV_URL`.
3. **[A 3]** The registry is read by a timer, weekly, on Sunday.
4. **[A 4]** `mixed` as in §2.4: a rule only points (≥ 3 different names in one wallet group), the
   owner sets the mark by a sheet row; threshold fixed after V7.
5. **[A 5]** `at_time` is frozen: a name added later with an old source date changes the
   `today` view only.
6. **[A 6]** The cohort aggregates of unnamed wallet groups are kept in the `today` view too, by a
   periodic replay; rhythm fixed in R6 (proposed weekly).
7. **[A 7]** V7 and V9 run after R3, before R4.
8. **[A 8]** A source whose use cannot be legally supported is used with `not_public_use`.
   (Starting the collection of a new source stays an approval per source, hard rule 2.)
9. **[A 9]** Wallet-group cost basis: version 1 = the Phase 3 definition.
10. **[A 10] Words:** entity = the named party (Binance), cluster = the kind of party
    (exchange), wallet group = the computed group of addresses spent together. Sheet columns
    `entity_name` and `cluster` (were `cluster_name` and `category`).

Still to be approved: each step R0–R8, and inside them every database write, service and
network change named in §3.
