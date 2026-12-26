# Shared-cloud sync: why it is broken, and the plan to make it work

> Status: diagnosis + plan — 2026-12-26. **Phase 0 landed** (ack counts,
> ack-gated push watermark, accepted-only pull watermark, per-server
> watermarks, tie carry, `ROW_BATCH = 1000`, lock released around network I/O,
> regression tests). **Phase 1 landed** (per-install `cloud_device_id` sent as
> `p_device`, `DeviceIdentity` echo filter with hash fallback, additive slices
> per order id, `ix_observed_orders_slice_rank` + `ix_observed_orders_server_time`
> in schema 7, `meta.data_version` counter with one-row read, `change_versions`
> poll read, pending computed on the pass's own store, foreign-server pull rows
> skipped, three-device mock test). **Phase 2 landed** (`insert_cloud_rows` is
> an upsert that refreshes `last_seen_at`/`observed_at`, keeps the existing
> row's `source`, refreshes histories/gold the same way, and reports
> `inserted` vs `updated` separately; pull-side `SyncStats`/status/CLI carry
> the `updated` counts). **Phase 3 landed** (monotonic `ingest_seq` pull
> cursor `cloud_pull_seq_watermark:<server>`, `p_since_seq`/`p_limit`/`next_seq`
> on `cloud_pull`, 500-row pagination, clock-skew rows still delivered,
> stalled-page termination; `observed_at` fallback kept for old servers).
> **Phase 4 landed** (truthful per-pass log line with device/selected/stored/
> pull counts and both watermarks, `PassRecord` persisted to `meta.cloud_last_passes`
> (last 5, ≤2 KB), status line reads ack not selected with Neutral/Warn/Error
> tones, `last_ack_at`/`last_pull_landed_at`, diagnostics last-five-passes block
> with device/server/endpoint, `cloud status` CLI device/ack/pull figures and
> `--last-passes`, pending read from the pass record). **Phase 5 landed**
> (three-device mock test with deterministic `PassClock` assertions on
> returned/inserted/own/dup and watermarks, README multi-PC checklist, schema-6
> migration transaction + busy retry with `migration_index_failed` /
> `schema_version_newer` logs, blocked-gate local-only invariant). **Phase 6
> landed** (docs only: `PROTOCOL.md` §9 carries the ack shape, `p_device` vs
> `p_key`, `ingest_seq`/`p_since_seq`, upsert-on-pull, per-server watermarks,
> the additive-slice rule and the pass-record/local-only invariants;
> `DEVIATIONS.md` explains upsert, device identity and per-order slices with
> the 24 h age bound; `README.md` documents the status-line wording, the
> diagnostics checker and the multi-PC checklist).
> Companion: `docs/FRESHNESS_CLOUD_PLAN_2026-12-26.md`, `docs/FIX_PLAN_2026-12-26.md`,
> `docs/PROTOCOL.md`, `docs/DEVIATIONS.md`.

## The flow that must work

This is the product contract every phase is measured against, for **any**
number of players (N ≥ 2) sharing one password, all on the same game server:

- Player A browses `T8_SOUL` in Thetford. A's **Live** shows the fresh
  capture (his local data is already correct — this must not regress).
- A's capture **pushes** to the shared cloud.
- Player B opens **Best price** or **Price Checker** for `T8_SOUL` and sees
  A's price as fresh, without restarting, without pressing anything.
- Player C and Player D see the same, whenever they look.
- Player B then searches `T8_RELIC`. B's capture of that item (in whatever
  city B is in, or from any city B queried) is fresh in B's **Live** and
  pushes to the cloud.
- C, D and A now see `T8_RELIC`'s fresh prices for the city **B** clicked —
  Thetford, Brecilien, Martlock, wherever — regardless of where A, C or D
  themselves are standing.

The same must hold in the other direction and for histories/gold: *anything
any player captures is visible to all other players within a tiny bounded
latency, and every player keeps seeing their own local freshness.*

## Symptom (partner PC A → my PC B, both on `asia`)

- A: Live capture works, 18–23k packets, `T6_RELIC` refreshed seconds ago. The
  cloud header says `last successful sync 3s/9s ago — pushed 0 (o0 h0 g0) ·
  pulled 0 (o0 h0 g0) · pending 0`. **Nothing is pushed, ever.**
- B: `cloud_pull_watermark = 1798254673144` (12 min ago), `cloud_push_watermark
  = 1798247126553` (2 h ago), and `SELECT COUNT(*) FROM observed_orders WHERE
  source LIKE 'cloud%'` = **0**. Price Checker shows only its own local rows
  plus the `T6_RELIC` row it captured; T7/T8 (visible on A) are absent.
- B's log has exactly one cloud line, an `ERROR` from an older build:
  `open local store … no such index: ix_observed_orders_slice`.
- A's "push log" shows `pushed 0` every pass but is painted green because a
  green line only means the last pass *finished*, not that rows moved.

So: **the push watermark advances while nothing is pushed, and the pull
watermark advances while nothing is inserted.** Row counts are 0 on both sides
of the wire, so the two PCs never exchange a single row, yet the UI reports a
successful sync and the watermarks move forward, so every pass has less to do
than the last. That is the whole bug.

## Root causes (ranked)

### RC-1 — The push watermark is advanced to *our own* newest local row even when nothing was pushed  *(blocker)*

`sync.rs:782-845` reads `cloud_push_rows(server, watermark)`; if the three
tables come back empty it returns `Ok(())` without touching anything — good.
But when rows *are* selected, `newest = max(order.observed_at)` **over the
selected rows only**, then `write_watermark(store, PUSH_WATERMARK_KEY, newest)`
is called **after the ingest calls return `Ok(())`**. If the ingest route is
misconfigured (wrong table, misnamed RPC, a server that accepts and drops, an
RPC that succeeds but stores 0 rows), the watermark still advances past rows
the server never stored. The next pass then correctly reports "no local rows
newer than push watermark X", so `pushed 0` forever, with a green status line.

Concretely, on A the header shows `pushed 0 … pushed 22s ago` — the second
`pushed` is `last_pushed_at`, i.e. "the last pass that *called* ingest", not
"the last pass whose rows the server stored". The UI has no notion of a row
that was *acknowledged*.

### RC-2 — `cloud_ingest` returns `{ok:true}` and nothing checks what landed  *(blocker)*

`client.rs:126-133` accepts `{"ok":true}` as proof of a push. There is no
row-count echo. If the RPC ignores the `kind` tag, or only stores the `orders`
branch, or the Postgres table differs from the payload, a push is a silent
success. This is why the header can say `pushed 0` on a PC that is visibly
capturing rows every second.

### RC-3 — The pull watermark is advanced to the newest *returned* row even when every row was filtered out  *(blocker for B)*

`sync.rs:927-929` `ingest_pull` ends with
`if let Some(newest) = pull.newest_observed_at() { write_watermark(store, PULL_WATERMARK_KEY, newest)?; }`.
`newest_observed_at` is the max over **all** returned rows, including rows that
were dropped as `own-device` or as duplicates. So:

- A pull that returns 50 of our own rows (because the server echoes
  `p_since < observed_at` without excluding the caller) advances B's pull
  watermark to A's newest stamp **without inserting one row**. Next pass:
  `pull returned 0 (pull watermark …)`. Exactly the observed state: pull
  watermark 12 min old, zero cloud rows, no log line after the one error.
- A pull that returns only rows already stored locally does the same.
- Worse: if the echo filter is keyed on a different device identity than the
  one the server stored (RC-4), *every* pull is all-own-device and the two PCs
  can never see each other, while both report success.

### RC-4 — Device identity is `sha256(password)` (one key for every PC), not per-device  *(blocker)*

`gateway.rs:73` `device_key(password) = sha256(password)` and
`sync.rs:958` filters `row.device != own_key`. Both PCs run the same password,
so both derive the same `own_key`. If the server stamps the row's `device`
with that same hash (the only key the client sends), then **every row every
machine ever pushed is "own device" to every machine**, so `pulled_rows` drops
100% of them. That is RC-3's mechanism with no partial case at all. The
client has no per-install id and the gate has no device column.

Even if the server stamps something else, the client cannot tell "A's row" from
"B's row" vs "B's own echo" by any identity that is stable per install — only
the shared password.

### RC-5 — `insert_cloud_rows` uses `INSERT OR IGNORE` against a snapshot-hash unique index  *(blocker for warm DBs)*

`store/lib.rs:1221-1251`. The unique key is
`(server_id, snapshot_hash, order_id)`. The snapshot hash is
`fnv1a(server | source | json(orders))` (`dispatch.rs:488-502`). Two
consequences:

1. A re-pull of rows already local is a duplicate, and the watermark still
   advances (RC-3).
2. More importantly for the UI: `source` differs between the local capture
   (`offers`) and the pulled copy (`cloud:<dev>:offers`), so a pulled row for
   an order the local PC already captured **never replaces the local row**;
   it is dropped by the unique index. On a PC with a populated DB (my B has
   38 688 local rows) the only rows that can land from the cloud are for
   slices B has *never* seen, which for a city B visits is almost none. That
   matches "only 1 data added" and "T7 in DB but T8/T6 missing".

The correct semantics: a pull must be able to *update* `last_seen_at` of an
existing order (the same order re-observed by the partner is fresher data), not
only insert unseen rows.

### RC-6 — Pushed rows carry `observed_at` from the capture clock; a PC with a skewed clock can poison the shared table  *(design)*

`payload.rs:146-166` sends the row's own `observed_at`. Both PCs default to
`ServerId::Asia` and use local wall clock. A 2 h-fast A makes every row B pulls
appear "in the future" and every subsequent pull with `p_since` = that stamp
returns nothing for rows stamped earlier. The shared table has no server-side
monotonic sequence.

### RC-7 — `reports push 0` is indistinguishable from "push failed"  *(observability)*

The status line (`cloud.rs:145-200`) shows the *last pass's* stats and a
`last successful sync` age that only means "the pass returned `Open`". It never
reports "rows were selected and acknowledged", "rows were selected and the
server returned 0", or "the pull returned N rows and 0 were inserted because
they were all filtered". The per-pass log (`sync.rs:743-780`) only writes at
`info` when `changed`, and `changed` counts *selected* rows, not *acknowledged*
rows. So a pass that pushed 5 000 rows the server dropped logs the same
`pushed_orders = 5000` as one that stored them. This is the "checker that the
data is actually being pushed" the user is asking for.

### RC-8 — `cloud_sync` runs only as a side effect of a store write or a 60 s tick, and the UI cannot tell  *(design)*

On A, `pushed 22s ago` with `paused 0` means the worker is alive. On B, the
only log line is an old error; nothing shows the worker is attached. There is
no "last pull attempt / last pull that returned rows / last insert that
changed a row" visible. For "I should be able to live fetch it because it is in
the cloud", B needs to see the pull actually land rows, not just read `pulled
0`.

### RC-9 — One slice holds exactly one snapshot, so a partner's single-item query can *replace* your whole-market snapshot  *(blocker for the N-player flow)*

This one is not visible in the current two-PC test and will bite the moment
the flow works, so it is called out here explicitly.

`latest_orders_query` (`store/lib.rs:1363-1386`) does:

```sql
DENSE_RANK() OVER (
    PARTITION BY item_type_id, location_id, auction_type,
                 quality_level, enchantment_level
    ORDER BY last_seen_at DESC, (local before cloud), observed_at DESC
) AS slice_rank
... WHERE slice_rank = 1
```

Every snapshot for the same `(item, city, side, quality, enchant)` competes
for rank 1. In a real DB the snapshots for one item/city are whole listings of
that market query (my data: `T6_RELIC` Thetford has 7 offer snapshots of
~50–203 rows each). Two consequences:

- **The newest snapshot wins wholesale.** If A pushes a 50-row Thetford
  offer snapshot at `t=100` and B pushes a 40-row Thetford offer snapshot at
  `t=101`, C sees only B's 40 rows; the 10 rows that were in A's snapshot and
  not B's vanish from C's view even though nobody sold them. The "cheapest
  price" can jump *up* just because a different player re-queried the market.
- **A narrow query can erase a broad one.** If B clicks `T8_RELIC` in
  Thetford (a 1-row snapshot) at `t=101`, it outranks A's 50-row snapshot from
  `t=100` and C's Price Checker for `T8_RELIC` Thetford collapses to that one
  row — which is exactly the "T6 missing, T7 present" shape the user reported
  seeing on his own PC.

The flow this plan must serve is *additive*: every player's capture
contributes rows for a slice, and the newest *row* per order is what the slice
shows. That is the opposite of "one snapshot per slice".

Measured on B's real DB (2026-12-26): `T6_RELIC` Thetford `offer` holds 203
rows / 106 distinct orders spread over 7 snapshots; the snapshot-rank rule
keeps only the newest snapshot (50 rows) and **drops 153 rows** that are still
in the DB. Those dropped rows are absent from Price Checker and Best price.

### RC-10 — An `observed_at` watermark is a *global* cursor, but the shared table is *per server* and the client filters per server  *(design)*

`cloud_pull_watermark` / `cloud_push_watermark` are single `meta` keys. The
client runs one server per config (`SyncConfig.server`) and the push selects
`server_id IN (?1, 0)`; the pull passes `p_server`. A player who changes the
game server (or whose `server_id` rows are 0 / unknown) leaves the other
server's rows behind the same watermark and they will never be delivered once
the cursor moves past them. RC-6 compounds this: one fast clock moves the
single global cursor.

### RC-11 — `source` namespacing makes a pulled row a *different order* from the local one  *(design, interacts with RC-5)*

`cloud_source(device, original) = "cloud:<first8 of device>:<original>"` is
part of the pushed row, so the same underlying order captured locally and
pulled from a partner has two `source` values. The slice partition includes
`source` via the tie-break order (local first) but the unique index includes
`snapshot_hash` which itself includes `source`. So the pulled copy is a
distinct row by construction. Combined with RC-5 it means "a pulled row never
merges into a local row"; the slice then picks one of them by `last_seen_at`
and hides the other. The upsert fix in Phase 2 has to decide the source
identity deliberately, not inherit it.

### RC-12 — The FreshnessGuard and the source-collision rule assume two writers, not N  *(design)*

`latest_orders_query` ties `last_seen_at DESC` with "local before cloud". That
is a reasonable rule for two writers, but with N players a local row captured
*hours* ago (still `source = offers`, local) beats a partner's row captured
*seconds* ago only when `last_seen_at` ties; when the partner is newer the
partner wins (good). But the freshness utilities and the cross-tab
`freshness_report` (`market/src/freshness.rs`) only compare "local" and
"cloud" samples — they have no notion of *which partner* or *how many
partners* contributed a slice, so a "stale" banner cannot say "30 s old but
from player C". That is fine for correctness but the diagnostics must say it.

### RC-13 — Push batching drops the tail of a batch at a shared timestamp  *(blocker)*

`push` (`sync.rs:782-845`) loops: read rows with `observed_at > watermark`,
send them, set `watermark = max(selected.observed_at)`, loop again. On the next
iteration it re-queries with the **strict** `observed_at > watermark`. A pair of
consecutive snapshots with identical millisecond stamps (`observed_at` with
several rows each, which is what a capture produces), or a batch whose boundary
falls in a timestamp, leaves the remaining same-`observed_at` rows behind the
new watermark: those rows are **never pushed**. On a fast machine one
`insert_observations` batch already shares one stamp (`store/lib.rs:1225` writes
the same `observed_at` for every row of a snapshot), so the *tail of every
batch that spans a timestamp is silently skipped*. RC-3 does the same on the
pull side (all rows of one snapshot share one `observed_at`).

Measured on B's real DB: 50 rows share one `observed_at` (`1798247126508`),
and the whole DB's top three stamps each carry 50 rows. Any batch boundary
that lands inside a 50-row timestamp drops the rest of that timestamp from
the push — a silent, repeatable loss.

### RC-14 — Status line "last successful sync" and the green tone are not tied to rows moving  *(observability)*

`CloudStatus::line` (`ui/cloud.rs:145-200`) computes tone from
`pending`/`stalled`/`stale`, where "stale" is `last_success_at` age and
`last_success_at` is set whenever a pass returns `GateState::Open`. A pass
that returns `Open` with `selected=0 / pull=0` every minute is "successful"
and the line is green forever (`last successful sync 0s ago — pushed 0 ·
pulled 0`). That is the exact text on the screenshot.

## Edge cases

Every one of these is a case the implementation must handle *explicitly*, with
a named log line and a test. If a phase cannot solve it, it must at least
detect and report it instead of hiding it.

### E1 — Watermark correctness

| # | Case | Required behaviour | Log (always) |
|---|---|---|---|
| E1.1 | Push selected rows but ack says 0 stored | Do not advance; error + pending stays > 0 | `warn push_ack_zero step=push batch k/n selected=S stored=0` |
| E1.2 | Ack says stored < selected (partial) | Do not advance; the un-acked suffix retries next pass | `warn push_partial_ack selected=S stored=A unacked=U` |
| E1.3 | Ack field absent (old server) | Treat as unknown, log once, do **not** claim "verified" | `debug push_ack_unknown (server has no counts; advancing optimistically)` + `warn` in the status tooltip |
| E1.4 | Push batch k fails after k-1 succeeded | Earlier batches stay stored (idempotent), watermark stays at the last fully-acked batch; error names the step | `error push_batch_failed step=push batch k/n rows=N` |
| E1.5 | A capture lands with `observed_at == new watermark` | `>=`-semantics for the retry window, or a synthetic 1 ms bump; never lose a row that shares a snapshot's timestamp | `warn watermark_tie skipped=N at=ts` |
| E1.6 | Pull returns rows but all filtered (own-device) | Advance only over what we own; if a device-id mismatch is the cause, name it | `debug pull_all_own_device returned=R own=R device_id=...` |
| E1.7 | Pull returns rows but all duplicates | Do **not** advance; keep reporting them so the UI is not green | `debug pull_all_duplicate returned=R dup=R since=ts` |
| E1.8 | Pull returns 0 with watermark > 0 | Report watermark and time since it moved; do not update `last_pull_landed_at` | `debug pull_empty since=ts age_ms=...` |
| E1.9 | Pull fails after the response decoded but before the insert commit | Watermark unchanged; next pass re-pulls (idempotent) | `error pull_insert_failed step=insert pulled rows returned=R` |
| E1.10 | Watermark is unreadable/corrupt | Start from 0 with a warning; a corrupt pull watermark re-pulls everything (idempotent, but log the cost) | `warn watermark_unreadable key=... value=...` |
| E1.11 | Watermark is ahead of every local row (clock jump, DB restore) | Never move backwards by design; but a push watermark `> max(observed_at)` means "nothing to push" and must be visible, not inferred | `debug push_nothing_new watermark=... newest_local=...` |
| E1.12 | Two passes race (manual `Sync now` + worker) | Serialized by `PASS_LOCK`; the loser must re-read the watermark after the winner, not reuse the stale one | `debug pass_waiting_for_lock` |
| E1.13 | Player switches game server (`asia` → `west`) | One watermark per `(server, direction)`, e.g. `cloud_push_watermark:2`; changing server must not inherit the old cursor | `info watermark_server_switch from=... to=...` |
| E1.14 | Row `server_id` is 0 (unknown at capture time) | Push it under the active server (existing behaviour) but log that it was relabelled, and never let a 0-server row's timestamp move a *named* server's watermark | `debug push_server0_relabelled rows=N to=server` |

### E2 — Identity and multi-player fan-out

| # | Case | Required behaviour | Log |
|---|---|---|---|
| E2.1 | 3+ players, same password, same server | Each has its own `cloud_device_id`; a pull excludes only own rows | `debug pull_partner_breakdown devices={d1:12,d2:40}` |
| E2.2 | A player reinstalls / new DB, same machine | New device id; rows it pushes look like a new device to others (no false dup) | `info device_id_generated id=...` |
| E2.3 | Same PC, two app versions (old without `p_device`) | Server stamps old client's rows with the password hash; new client must not treat all of them as own-device if the hash differs from its id | `warn legacy_device_rows returned=R hash_device=R` |
| E2.4 | A player pushes the same row twice (restart, retry) | Idempotent on the server (same primary key) and at home (`INSERT OR IGNORE`/upsert) | `debug push_duplicate rows=N` |
| E2.5 | A player's row arrives and they also have it locally | Local row keeps `source`, `last_seen_at` takes the max; no duplicate | covered by Phase 2 test |
| E2.6 | Partner's rows for a city nobody else is in | They must still land (the pull is not filtered by the local session location) | `debug pull_cities c=COUNT` |
| E2.7 | Partner pushes a city id we don't know (new zone) | Keep the raw id; `canonical_location` only folds known ids; quote shows it | `debug quote_unknown_location id=...` |
| E2.8 | Two devices both capture Thetford `T8_RELIC` at nearly the same time | Both snapshots contribute rows (see RC-9 / Phase 1.5), newest *row* wins per order, not newest *snapshot* wins per slice | `info slice_merge layout=...` |
| E2.9 | One device pushes 5 000 rows (a whole market dump) | Other devices pull them in `CLOUD_PULL_CHUNK` transactions without blocking capture; the status shows the chunk progress | `info pull_chunked chunks=N rows=R` |
| E2.10 | Two devices push concurrently | Server primary key makes it idempotent; client watermarks are independent; no lost update on `last_seen_at` (`MAX`) | `debug push_concurrent_ok` |
| E2.11 | A device stops playing (offline) | Its rows age out of the freshness window; the other devices must not be stuck waiting for it | `info device_stale id=... last_seen=...` |
| E2.12 | Password changes (all devices) | Old rows are unreachable; a pull must report "nothing since X" with the *auth* reason if rejected, not "empty" | existing `Unauthorized` path + `error auth_rejected` |
| E2.13 | One device on `west`, another on `asia` | Pulls are per server (`p_server`); a row for one server must never advance the other's cursor | `info pull_server_mismatch rows=N server=...` |
| E2.14 | Player B looks at an item A pushed but B never captured | B's Price Checker / Best board must include cloud rows in their query (see RC-9: the slice must merge, not replace) | `debug price_check_includes_cloud rows=N` |

### E3 — Freshness and the "local must stay fresh" contract

| # | Case | Required behaviour | Log |
|---|---|---|---|
| E3.1 | A's local capture advances `last_seen_at`, no new rows | Already correct; a pulled row must never *regress* it (`MAX`), only raise it | covered |
| E3.2 | Pulled row older than the local one | Local row wins the slice; the older cloud row is not shown as "newest" | Phase 2.3 test |
| E3.3 | Pulled row newer than the local one | Pulled row wins; the local capture is still in the DB and still visible in Live | Phase 2.3 test |
| E3.4 | Freshness banner compares Live vs Price Checker across local+cloud | The report must know a slice can have N partners; "stale" means older than the newest sample from *any* source | `debug freshness_samples local=N cloud=M` |
| E3.5 | A's row is fresh but A's PC is offline | B does not falsely mark it stale; age is age | — |
| E3.6 | `max_local_age` (24 h) hides a partner row that's 25 h old | The board shows "showing no local prices" with the age it saw (existing behaviour), and the status names the cloud row's age | existing `newest_skipped_at` |
| E3.7 | Histories / gold from partners | They follow the same slice/watermark rules; gold has a unique `(server, ts)` so a partner's gold must update `observed_at`, not collide | `debug gold_upsert` |
| E3.8 | Freshness adoption (`adopt_price_check_freshness`) raises a tab's timestamp to a *partner's* sample | Adopt only if the sample is genuinely newer; log which device it came from | `info freshness_adopted from_device=... lag_ms=...` |

### E4 — Wire, server and schema

| # | Case | Required behaviour | Log |
|---|---|---|---|
| E4.1 | `cloud_ingest` returns 200 with `ok:false` | Treat as failed push (already `Decode`), do not advance | `error ingest_ok_false` |
| E4.2 | `cloud_ingest` returns 200 with extra/unknown fields | Ignore unknown fields, parse the counts | `debug ingest_unknown_fields` once |
| E4.3 | `cloud_pull` returns `{orders:null}` / missing `histories` | `#[serde(default)]` already tolerates; a `null` must not crash the chunky insert | test |
| E4.4 | Server returns a row whose `snapshot_hash` is empty or missing | Reject the row (do not insert a hash-less row that defeats dedupe) and report how many were skipped | `warn pull_row_invalid reason=no_snapshot_hash rows=N` |
| E4.5 | Server returns a row for another `server_id` | Skip it and count it, don't let it poison the local table | `warn pull_row_foreign_server rows=N server=...` |
| E4.6 | Server truncates the response (PostgREST row limit) | The pull must be **paginated** (`p_since_seq` cursor + loop until fewer than the page), not assume one response is everything | `info pull_page rows=R next_seq=...` |
| E4.7 | Old client against the new server (no `p_device`, no `p_since_seq`) | Server must keep the old contract alive until the client is upgraded; new client must tolerate counts being absent | `debug ingest_legacy_shape` |
| E4.8 | New client against the old server (no counts, no seq) | Degrade: optimistic ack + `observed_at` cursor, with a visible "unverified" status, never pretend it's verified | `warn server_missing_ack_counts` once |
| E4.9 | The `ix_observed_orders_slice` migration failure (`store/lib.rs:288-311`) | Wrap drop+create in one transaction, retry on `SQLITE_BUSY`; a failure must leave the DB usable and the worker retrying | `error migration_index_failed step=... busy=...` |
| E4.10 | Two `Store::open` at once (capture + UI + sync) during migration | One wins, others wait past busy timeout and re-check; a schema version higher than ours must be refused clearly | `warn schema_version_newer found=... expected=...` |
| E4.11 | Clock skew between devices (RC-6) | The seq cursor (Phase 3) makes the client immune; until then, the pull must not drop rows whose `observed_at < since` if their seq is unknown | `debug pull_observed_at_behind since=... rows=N` |
| E4.12 | A corrupted row in the shared table would make every pull fail | Validate per row; skip+count a bad row instead of returning the whole `CloudPull` as `Decode` | `warn pull_row_skipped reason=... rows=N` |
| E4.13 | Network drops mid-push batch | Batch k fails, earlier batches stored, watermark only at k-1; next pass retries the suffix (idempotent) | covered E1.4 |
| E4.14 | Request times out (30 s) on a large pull | Paginate; a timeout must not advance any cursor | covered E4.6 |
| E4.15 | `CLOUD_PULL_CHUNK` = 2000 rows and a 3rd-party pull of 40k rows | UI stays responsive; the store writer is released between chunks; the pull reports progress | `info pull_inserted chunk=...` |
| E4.16 | The pull lands rows while the user is typing in a filter | UI must not lose the filter or jump; `data_version` bumps, the table refreshes in place | existing `a_cloud_pull_moves_the_revision...` |

### E5 — UI, diagnostics and observability

| # | Case | Required behaviour | Log |
|---|---|---|---|
| E5.1 | Push selected 12, ack 0 | Status line says `push selected 12, ack 0 — server stored nothing`, Error tone | `warn` |
| E5.2 | Push selected 12, ack 12 | `pushed 12 (ack 12)`, green only when this is true | `info` |
| E5.3 | Pull returned 5, inserted 0 (own 4, dup 1) | Warn tone, text `pull returned 5, all filtered (own 4, dup 1)`; never green | `debug` |
| E5.4 | Pull returned 5, inserted 2, updated 1 | `pulled 3 (inserted 2, updated 1)`; green | `info` |
| E5.5 | `last_pushed_at` semantics | Only when a pass got a non-zero ack | — |
| E5.6 | Two PCs, different failure modes | Diagnostics must show both: pushed/acked and returned/inserted/updated per pass, per server, with device id | `diagnostics` |
| E5.7 | The green "last successful sync 0s ago" while nothing moved (RC-14) | Tone derived from *rows moved*, not from the pass returning `Open`; a 0/0 pass is at best Neutral | — |
| E5.8 | Diagnostics must include the device id + server + endpoint so two PCs can be compared | `device=... server=... endpoint=...` line | — |
| E5.9 | A player asks "did my T8_SOUL reach the cloud?" | Diagnostics shows that item's last push ack time and the last pull that returned rows for that item | `info item_pushed item=T8_SOUL ack=...` |
| E5.10 | Flap: push succeeds, then pull fails | Both are reported separately, never collapsed into one line | — |
| E5.11 | No `cloud` config / disabled | Zero network calls, existing "off" text unchanged | existing |

### E6 — Performance and local-only invariants

| # | Case | Required behaviour |
|---|---|---|
| E6.1 | 100k-row local DB, 4 players, each pushing a market dump | Push selects only `observed_at > watermark`; the pull inserts in chunks; no full-table scan on every pass (indexes on `(server_id, observed_at)`) |
| E6.2 | A pass every second (store-write wakes) | No network call unless something is pending; coalesce wakes (existing 500 ms guard) |
| E6.3 | Local-only mode (`enabled=false`) | Identical to today; no cloud tables touched |
| E6.4 | Cloud rows are excluded from the push (`source NOT LIKE 'cloud%'`) | Must not become a chain: A's pulled copy must not be re-pushed as A's row |
| E6.5 | A pulled row is a duplicate of a local row in a different slice | The upsert merges, not duplicates (Phase 2) |
| E6.6 | A pulled row is a duplicate of a local row in a daily market dump | Same; newness is that the store is refreshed, not that the rows pile up |
| E6.7 | `CLOUD_PUSH_LIMIT` = 5000 rows per query and one snapshot has >5000 | The loop must keep going (it does) but the `newest` it computes must be the *last fully-sent* row, not the max (RC-13); log `push_loop pass=2 rows=...` |
| E6.8 | A batch of 5000 spans several timestamps, so the boundary is only partly sent | The tie-pending set (0.5) holds the boundary rows; the next pass sends them before advancing |
| E6.9 | A player captures a snapshot *out of order* (a clock step, a replay) whose `observed_at` is lower than the watermark | It is not pushed (`observed_at > watermark` is false) — document that as acceptable (older data is already in the cloud or should not overwrite newer) and log `push_older_than_watermark rows=N` at `debug` so it is not silent |
| E6.10 | `observed_at` is 0 or negative on a row (bad capture) | Never let a 0 stamp move a watermark; the push filters `observed_at > watermark` so a 0 is never selected after the first pass — log `row_bad_timestamp rows=N` at `warn` and exclude it |
| E6.11 | The shared table has rows from a *deleted* device id that never syncs again | They still pull once (they are data); their `last_seen_at` ages out of the freshness window normally, and the diagnostics can name them |
| E6.12 | A history/gold row pulled from a partner has the same `(server, ts)` as a local one | `observed_gold` unique `(server, ts)` and `observed_histories` unique `(server, snapshot_hash, ts)` — the upsert must advance `observed_at`/`last_seen_at`, not drop, so partner gold does not "disappear" behind a local row |
| E6.13 | A player has 10k pending rows at startup (first cloud enable) | Push in `CLOUD_PUSH_LIMIT` batches within one pass, log progress per batch, do not block the UI or capture (the worker is off the capture thread) |
| E6.14 | The pull returns a device id longer than 8 chars (UUID) | `cloud_source` takes the first 8; a collision between two devices' first 8 chars is possible — use a longer prefix (12) or the full id inside the source namespace, and test uniqueness |
| E6.15 | The push is trimmed to top-K price levels (P1–P15) | Every order at the best price level is kept so `amount` stays an exact sum; deep rows are dropped from the payload but still advance the watermark (`push_trimmed selected=S kept=K dropped=D`); local tables and `latest_orders` are never trimmed |
| E6.16 | A deep row later becomes top-K | Not re-pushed (its `observed_at` is behind the watermark); the *newer* capture that made it top-K carries it. Document that the cloud holds the ladder as seen at the newest capture, not a re-send of history |
| E6.17 | `CLOUD_PUSH_LEVELS` misconfigured to 0 | Clamp to ≥ 1 and log `push_levels_clamped k=1` at `warn` |

## Efficiency audit (measured on B's DB: 38 688 orders, 5 613 histories, 1 313 distinct stamps)

The plan above is functionally correct but naive on cost. These are measured
problems, not hypotheticals, and each has a fix below (new items marked
**0.7**, **1.7**, **1.8**, **1.9**, **3.4**, **4.8**, **4.9**).

Baseline numbers, timed on a copy of B's DB with `node:sqlite` (same SQLite
engine, same query text):

| Measurement | Value |
|---|---|
| `data_version()` single call | 10.2 ms |
| `cloud_pending_counts` orders COUNT | 17.0 ms |
| per-order slice query ×10 | 79.2 ms (full scan + temp B-tree) |
| same query ×10 with `ix_observed_orders_slice_rank` | 26.4 ms (index search) |
| rows matched by the push `observed_at > ?` filter at a 1-day watermark | 32 462 of 38 688 |

### EF-1 — `data_version()` costs ~10 ms per call on 38k rows, every 5 s, forever

```
data_version  203 ms / 20 calls = 10.2 ms per call
```
The query (`store/lib.rs:604-616`) does five full scans: `MAX(observed_at)`,
`MAX(last_seen_at)`, `COUNT(*)` on each table. On a 100k-row DB it is ~26 ms,
i.e. **half a second of CPU per second of idle UI** at the 1 s cloud poll, on
the same SQLite file the capture is writing to. It also holds a read
transaction that blocks a writer's checkpoint.

Fix: the version is only ever consumed as "did anything change". Maintain a
single `meta.data_version` integer bumped inside the same transaction as every
write (capture, pull, migration) and make `data_version()` a one-row
`SELECT value FROM meta` (~µs). The existing fingerprint can stay as a
fallback for a DB whose counter is missing.

### EF-2 — `pending_for` opens a new connection and runs 3 full scans per pass

```
pending (one COUNT)  340 ms / 20 = 17 ms
```
`pending_for` (`sync.rs:481-488`) calls `Store::open` (new SQLite connection +
`PRAGMA`s + `migrate()` on every call) and then counts orders with
`server_id IN (2,0) AND observed_at > ?` — which scans **32 462 of 38 688
rows** because there is no `(server_id, observed_at)` index. `current_push_watermark`
opens another connection per call. Each pass opens the store 2–3 times *in
addition* to the pass's own `Store::open`.

Fix: (a) add `CREATE INDEX ix_observed_orders_server_time ON
observed_orders (server_id, observed_at)` — also fixes the push select's temp
B-tree sort; (b) do not re-open the store to compute pending: the pass already
has an open `Store`, compute pending at the end of `run_pass` while it is
still in scope; (c) for the error path, read the watermark from the same
handle. Remove `Store::open` from `pending_for`/`current_push_watermark`
entirely.

### EF-3 — every pass scans the whole `observed_orders` slice set

`latest_orders_query` (`store/lib.rs:1363-1386`) plans as:

```
SCAN observed_orders USING INDEX ix_observed_orders_order
USE TEMP B-TREE FOR LAST 7 TERMS OF ORDER BY
```
It reads **all 38 688 rows** to produce one item's slice, on every refresh and
every tab. With N players the row set grows ~4×. The `DENSE_RANK` partition has
no index to lean on: `ix_observed_orders_slice` is
`(server_id, location_id, source, auction_type, quality_level, enchantment_level, item_type_id, last_seen_at)`
— `item_type_id` is 7th, so a query filtered by item cannot use it.

Fix: an index whose leading columns are the filter and whose trailing columns
are the window's order: `CREATE INDEX ix_observed_orders_slice_rank ON
observed_orders (item_type_id, location_id, auction_type, quality_level,
enchantment_level, last_seen_at DESC)`. That turns the slice into an index
range scan (one slice, not 38k rows). Measured on a copy of B's DB: the
per-order slice query goes 79 ms → 26 ms for 10 runs, and the plan changes
from `SCAN observed_orders … USE TEMP B-TREE` to `SEARCH … USING INDEX
ix_observed_orders_slice_rank`. Add it with the Phase 1.5 query change and
assert the plan with `EXPLAIN QUERY PLAN` in a test
(`a_slice_query_uses_the_rank_index`).

### EF-4 — `cloud_pull` fetches every column of every row, every pass, with no server-side `LIMIT`

No limit in `client.rs:144-172`; a `p_since` of 0 on a new PC pulls the whole
shared table into one JSON body, parses it in memory, and only then chunks the
insert (2000 rows/transaction). With 4 players that is one process holding a
multi-MB string.

Fix: server-side page limit + `p_since_seq` cursor (Phase 3), plus a client
cap (`p_limit = min(ROW_BATCH, 500)`). Parse the page, insert it, advance,
repeat — memory stays bounded by one page.

### EF-5 — one network round trip per 500-row batch, serially, per pass

`ROW_BATCH = 500` and the loop `for batch in batches { transport.ingest(...) }`
is sequential: a 5 000-row push is **10 serial HTTPS requests**, each with a
30 s timeout — a pass can run for minutes, holding `PASS_LOCK` the whole time
(blocking the worker's next wake and the manual `Sync now`).

Fix: (a) raise `ROW_BATCH` to 1000–2000 (server = param only, not a schema
change) or do up to K concurrent ingests bounded (e.g. 2–3) and stop on the
first failure; (b) `PASS_LOCK` should be held only around the watermark
read/write, not around the network I/O, so a second pass (or manual sync) can
interleave safely — the watermark advance is what must be serialized, and the
idempotent server makes concurrent same-row pushes harmless.

### EF-6 — `run_loop` recomputes pending even when nothing changed

`run_loop` calls `pending_for` after **every** pass, including the empty ones
(every 60 s idle tick), each time with a fresh connection and a full scan
(EF-2). With EF-2(a/b) this is one indexed COUNT (< 1 ms); keep the call but
cheap.

### EF-7 — the poll loop's `data_version` and `orders_revision` run twice per frame

`refresh` reads `data_version` (10 ms) and a separate `orders_revision`, both
on every poll. Fold them into EF-1's single `meta` read; both become one row
read.

### EF-8 — `suppress stale writes` is missing: the capture writer and sync writer contend

`BUSY_TIMEOUT_MS = 5000` is generous, but the pull inserts in 2000-row
transactions that can hold the single writer for ~100 ms+ (more at N players),
right when capture is writing a new snapshot every second. A failed capture
write shows as "store failed" rows. With EF-2/EF-4 the pull transactions stay
short; add a `synchronous=NORMAL` check (already set) and keep the chunk size
at ≤ 2000 (do not raise it). Optionally lower `CLOUD_PULL_CHUNK` to 1000 if
measurement shows contention.

### EF-10 — the payload itself is 4 MB because every row is pushed

The biggest efficiency win is not a query or an index — it is **what leaves the
machine**. `cloud_push_rows` sends every local row; the target is the top-K
price levels per `(item, city, side)` (79% fewer rows, exact sums preserved).
See **What gets pushed — the payload is a price ladder, not a transcript**
below, including the measured numbers and Phase 2.5.

### EF-9 — where each fix lands

EF-1/EF-2/EF-3 are items **1.7/1.8/1.9** (Phase 1, local-only, no wire change);
EF-5 is **0.7**; EF-4 is **3.4**; EF-6/EF-7 become **4.8/4.9**; EF-8 is covered
by keeping `CLOUD_PULL_CHUNK` at ≤ 2000 (no code change); EF-10 is **Phase 2.5**
(top-K push). The ordering that matters is in **Ordering and risk** at the end
of this document.

## What gets pushed — the payload is a *price ladder*, not a transcript

**Current behaviour (measured):** `cloud_push_rows` (`store/lib.rs:1055-1160`)
sends **every** local row with `observed_at > watermark`. Nothing is trimmed
by price, amount, or relevance. On B's DB that is **38 688 rows** for 906
distinct `(item, city, side)` slices; the largest single slice holds **388
rows** (`T4_RUNE` Martlock offers). A 38-row buy-order ladder for one item in
one city (example: `T5_RELIC` Thetford requests) is pushed in full even though
the Price Checker only ever reads the **best** price and its summed amount
(`price_check.rs:107-152`, `observe_min`/`observe_max`).

That is the opposite of what the cloud is for. The cloud exists so that player
B can open **Price checker** or **Best price** and see what player A saw *at
the top of the book*. Nobody needs the 30th-buy-order-deep tail of another
player's local capture.

### Target: top-K price levels per `(item, city, side)`

Per `(item_type_id, canonical_city, auction_type)` push the top **K price
levels** (K = 3 by default, `CLOUD_PUSH_LEVELS`), taking **every order at those
levels** so the summed amount stays exact:

- offers: the K *lowest* price levels, all orders at each level;
- requests: the K *highest* price levels, all orders at each level.

Measured on B's DB with the real ladder query:

| Partition key | Kept at K=3 | Saved |
|---|---|---|
| `(item, city, auction_type)` only (uneven: merges qualities/enchants) | 6 666 of 38 688 | 82.8% |
| `(item, city, auction_type, quality, enchant)` (correct) | 8 067 of 38 688 | **79.1%** |
| top-3 *levels* per `(item, city, side)` ignoring quality (earlier estimate) | 2 583 | 93.3% (wrong: merges ladders) |

The correct number is **79.1%**: 38 688 → 8 067 rows. A 38-row slice goes to
~4 rows. The push payload shrinks roughly 4–5×, and the 5 000-row push batch
stops splitting on most passes. (The 93.3% figure from the earlier section was
a top-3-*rows* estimate that merged quality levels; use 79.1%.)

### Why K price levels and not K rows

`observe_min`/`observe_max` (`price_check.rs:46-75`) **sum `amount` across all
orders at the same price**. Real data shows two orders at the same best price
(`T5_RELIC` Thetford: 2 × 9 990 = 19 980 at 10 000 silver). Cutting by *rows*
would keep one of them and report a **wrong amount**. Thus:

> A level is indivisible: if 5 orders sit at the best price, all 5 are pushed.

### What it costs to compute (and how to make it cheap)

The shrink has to happen **inside the store query**, not in Rust after loading
38k rows, or the query cost (EF-3) is not reduced. Add to `cloud_push_rows`:

```sql
WITH ranked AS (
    SELECT *, DENSE_RANK() OVER (
        PARTITION BY item_type_id, location_id, auction_type, quality_level, enchantment_level
        ORDER BY CASE auction_type WHEN 'request' THEN -unit_price_silver ELSE unit_price_silver END
    ) AS price_level
    FROM observed_orders
    WHERE server_id IN (?1, 0) AND observed_at > ?2 AND source NOT LIKE 'cloud%'
)
SELECT ... FROM ranked WHERE price_level <= ?4
```

with an index `ix_observed_orders_ladder (server_id, item_type_id, location_id,
auction_type, quality_level, enchantment_level, unit_price_silver)` so the
window is an index order, not a temp sort. (Qualify the partition key with
`quality_level, enchantment_level` so a `T8_SOUL` Q1 offer and a Q2 offer are
separate ladders — the price checker already keys rows by them at
`price_check.rs:130-140`.)

**Measured caveat — the index alone did not take.** With that index added on a
copy of B's DB, the query plan still showed
`SEARCH observed_orders USING INDEX ux_observed_orders_snapshot (server_id=?)`
+ `USE TEMP B-TREE FOR ORDER BY`, and 5 runs took 665 ms (≈133 ms each, vs
the 10 ms `data_version`). SQLite picks the `IN (2,0)` range on the snapshot
index because it matches all rows on this DB (every row is `server_id=0`).
If the cost is unacceptable, the ladder window can be computed in **two cheap
passes**: (1) a per-slice `GROUP BY` with `MIN`/`MAX` per side to find the
K-th price per slice, (2) a plain indexed range read `unit_price_silver <=
kth_offer OR >= kth_request`. That avoids the window sort. Measure before
choosing; do not assume the window function is free.

### Semantics that must be pinned down (edge cases)

| # | Case | Required behaviour |
|---|---|---|
| P1 | One price level has 5 orders | Push all 5 (level indivisible); sum of `amount` at that price must match the local aggregate exactly |
| P2 | Fewer than K levels exist | Push what exists; no synthetic rows |
| P3 | The partner pushes the same slice again with a *different* top-K | Both sets land (additive, RC-9) — the union is what the partner's best price needs |
| P4 | A level that was top-K locally is pushed, then a *later* capture makes it deep | The old row stays in the cloud (age bound applies); it does not become "best" because a newer row at a better price outranks it in the slice |
| P5 | The local PC has a `quality_level` the partner never sees | Ladder partitioning includes quality/enchant, so each is a complete top-K on its own |
| P6 | Histories and gold | Histories are **not** ladders (a time series) — keep pushing every new point, they are small (5 613 vs 38 688 rows in B's DB). Gold is one row per `(server, ts)` — keep all |
| P7 | An order sits at the same price in two *different* cities | Separate ladders (location is part of the partition); both are pushed if they are top-K in their own city |
| P8 | The push watermark advances past skipped (deep) rows | It **must**: the skipped rows still need to be considered "processed" or every pass would re-seat the same deep rows forever. Advance the watermark over *all* selected rows (top-K and deep) — log `push_trimmed selected=S kept=K dropped=D` |
| P9 | A deep row later becomes top-K (prices move up/down) | It will not be re-pushed because its `observed_at` is behind the watermark. That is **correct**: the partner's view of the top of book comes from the *newer* snapshot that made it top-K, not from re-sending the old row. Document that the cloud keeps *the ladder as seen at the newest capture* |
| P10 | A deep row is the only one the partner needs because their own top-K is stale | The slice outranks by `last_seen_at`, so the newest ladder wins; a stale local top-K does not hide a fresh partner top-K. No extra push needed |
| P11 | `K` changes in a config update | New pushes use the new K; already-pushed rows stay; no backfill needed |
| P12 | Push trimmed every row of a snapshot (K=0 by misconfig) | Refuse K=0 (clamp to ≥1), log `push_levels_clamped k=1` at `warn` |
| P13 | The local `amount` at the best level is huge (whale order) | Push it; amount is a value, not a size driver. The saving is from *depth*, not from order size |
| P14 | Cloud pull now stores only the top-K of a partner's ladder; our local `latest_orders` still shows our full book | Keep local untouched: trimming applies to `cloud_push_rows` only, never to `latest_orders*` |
| P15 | The user asks "did my T8_SOUL reach the cloud?" | Diagnostics reports `push_trimmed` counts per slice so a trimmed push is visible, not a mystery |

### Does this break the "local stays fresh" rule?

No: trimming touches only what leaves the machine. `latest_orders`,
`price_check`, `local_quotes_detailed` and the Live table read local rows
exactly as today (P14). The one thing to verify is that a trimmed push does not
make a *partner's* Price Checker disagree with ours at the best level — that is
P1/P4/P10 and is covered by the tests below.

### Phase 2.5 — Trim the push to top-K levels (P1)

- Implement the ranked query in `cloud_push_rows`, with
  `CLOUD_PUSH_LEVELS: i64 = 3` (clamped ≥ 1) and the ladder index from Phase
  1.7.
- Report `CloudPushTrim { selected, kept, dropped }` in the pass report and the
  status line (`pushed 5 kept, trimmed 33`), and log
  `push_trimmed selected=S kept=K dropped=D`.
- Add tests: `push_keeps_every_order_at_the_best_price_level`,
  `push_keeps_the_top_three_levels_per_item_city_side`,
  `push_trim_does_not_touch_latest_orders`,
  `push_watermark_advances_past_trimmed_rows`,
  `push_trim_keeps_quality_and_enchantment_ladders_separate`.
- Measure and record the DB-size and payload-size effect on B's data.

### Phase 2.6 — Trim histories only if they are the large side (P2)

Measure first: B has 5 613 history rows vs 38 688 order rows. Only if a
deployment shows histories dominating the payload, cap them to the newest N per
`(albion_id, location_id, quality_level, timescale)`; skip the change if the
measurement does not justify it (avoid speculative complexity).

An alternative that was considered and rejected: pushing a **pre-aggregated
summary** row ("best offer = X, amount = Y") instead of order rows. Rejected
because the summary loses the ability to re-derive freshness per order,
conflicts with the existing schema/upsert, and makes the partner's
`amount` (a sum across orders) impossible to recompute. The top-K ladder keeps
the existing row shape and the existing consumers unchanged.

## What "working" means (acceptance criteria)

Given any N ≥ 2 installs, same shared password, same server:

1. Player A captures `T8_SOUL` in Thetford. Within one store-write wake A's
   push reports `stored=N` where `N` equals the selected rows; `last_ack_at`
   moves; `pending` returns to 0.
2. Players B, C, D open **Best price** or **Price Checker** for `T8_SOUL` and
   see A's price as fresh, without restarting, without pressing anything,
   within one pull interval (≤ 60 s idle, or immediately if they have a store
   write).
3. Player B captures `T8_RELIC` in Brecilien. C, D and A see Brecilien's
   `T8_RELIC` price regardless of which city *they* were in.
4. A's local capture is unchanged by the pull: it stays fresh in Live, no
   duplicate rows, no regression of `last_seen_at`.
5. A pull that returns 0 rows does **not** advance the pull watermark past
   rows that were filtered out.
6. If `cloud_ingest` does not store a row, the client can tell: the RPC echoes
   stored counts, and the client does not advance the push watermark past rows
   with a 0-stored ack.
7. If the pull returns rows that all filter out, the status line/log names it
   and is not green.
8. Killing and restarting any PC resumes from the watermarks without
   re-pushing everything or re-pulling forever.
9. A player's snapshot is **additive**: two players capturing the same
   item/city at nearly the same time must not erase each other's rows for that
   slice (RC-9).
10. Local-only capture/display is unchanged when `[cloud] enabled = false`.
11. Cost stays bounded at N players / 100k rows: an idle pass performs no full
    scan (`data_version` and pending are O(1) reads), the slice query uses its
    rank index, a pull streams in pages of 500, and a manual `Sync now` is not
    blocked behind a large background push (see **Efficiency acceptance
    gates**).

## Phases

Each phase is independently shippable and lands with its tests.

### Phase 0 — Stop the bleeding: the two watermark bugs (P0)

- **0.1 Push watermark only advances over acknowledged rows.**
  Change `CloudTransport::ingest` to return a **stored count** (`IngestAck {
  stored_orders, stored_histories, stored_gold }`), sourced from the RPC's
  response (see 0.2). Advance the push watermark only to the newest
  `observed_at` among rows whose table acknowledged ≥ its selected count (or
  better: only to the largest watermark such that *every* selected row in the
  batch is acknowledged). If `stored == 0` for a non-empty batch, treat it as a
  failed push: **do not** advance, log `push_ack_zero` at `warn!` with the
  batch step (`E1.1`), and surface it as `SyncErrorKind::Server` in the status
  line. A partial ack (`stored < selected`) is `push_partial_ack` (`E1.2`) and
  also does not advance past the un-acked suffix.
  Files: `cloud/src/sync.rs:782-845`, `cloud/src/client.rs:98-134`.
- **0.2 Make the RPC answer with counts.** `cloud_ingest` already returns
  `{"ok":true}`; require it to return
  `{"ok":true,"orders":N,"histories":N,"gold":N}` and parse those into
  `IngestAck`. Client keeps backward compatibility: a body with only `ok`
  means "unknown" (`E1.3`): treat as selected count, log once at `debug` with
  the `push_ack_unknown` message and show "unverified" in diagnostics — never
  print "verified". `ok:false` (`E4.1`) is a failed push. Unknown extra fields
  are ignored (`E4.2`).
- **0.3 Pull watermark: advance only past rows the pull actually accepted.**
  Split `ingest_pull`'s watermark advance:
  - drop `own-device` rows and re-read the max over the **kept** rows;
  - advance to that max **only when `inserted + updated > 0`**;
  - when nothing was kept, advance to the max of the rows we *did* see only if
    the filter was `own-device` (they are ours and already local, `E1.6`) —
    never for duplicate-filtered rows; instead **do not advance**, so the next
    pass re-reports them and the UI can say `pull returned N, all duplicates`
    (`E1.7`), and the reason is `pull_all_duplicate returned=R dup=R`.
  - a pull that returns 0 with a non-zero watermark logs
    `pull_empty since=... age_ms=...` (`E1.8`) and does not touch
    `last_pull_landed_at`.
  Files: `sync.rs:886-931`, `store::insert_cloud_rows`.
- **0.4 Watermark keys are per server** (`E1.13`): `cloud_push_watermark:<server>`
  and `cloud_pull_watermark:<server>` (with the legacy unsuffixed key read as
  the migration seed for the current server, then rewritten). A server switch
  logs `watermark_server_switch from=... to=...` at `info`.
- **0.5 Tie handling** (`E1.5`, RC-13): a cursor that lands on a timestamp
  shared by a whole snapshot must not skip rows with that same timestamp.
  Because the loop re-queries **after** advancing, use an exclusive cursor
  that still admits the same-stamp rows: select rows with
  `observed_at > watermark OR (observed_at = watermark AND row not yet sent)`
  — in practice track the highest sent `rowid`/`(observed_at, order_id)` pair
  per table and use `(observed_at, order_id) > (watermark_at, watermark_id)`
  as the push cursor. Simpler equivalent that is safe: advance the watermark
  to `max(observed_at)` only after every row with that stamp was sent, and
  keep a `push_tie_pending=[order_id,...]` set in `meta` for the boundary
  rows. Log `watermark_tie pending=N at=ts` at `info` when the set is
  non-empty. Do the same for the pull cursor in Phase 3 (`next_seq` removes
  the issue entirely, so this is the bridge until then).
- **0.7 Acknowledge-before-advance, batched (EF-5).** Raise `ROW_BATCH`
  (`payload.rs:15`) to a server-safe 1000 (keep it a pure constant — no schema
  change) and allow up to 2 concurrent requests inside a batch group with the
  first failure aborting the group and leaving the watermark at the last fully
  acked group. Move the `PASS_LOCK` critical section so it covers only the
  watermark read/write and the pending computation, **not** the network
  `ingest`/`pull` calls: a manual `Sync now` must not block behind a 5 000-row
  push for minutes. Because the server dedupes on its primary key, a
  concurrent same-row push is harmless. Test:
  `a_manual_sync_does_not_wait_for_a_large_push_to_finish`.
- **0.6 Tests.**
  - `a_push_that_stores_nothing_does_not_advance_the_watermark`
  - `a_partial_ack_does_not_advance_past_the_unacked_suffix`
  - `a_pull_of_only_filtered_rows_does_not_move_the_pull_watermark`
  - `an_ack_of_zero_is_a_failed_push`
  - `a_watermark_tie_does_not_lose_the_rest_of_a_snapshot`
  - `watermarks_are_per_server_and_switch_does_not_inherit`
  - extend the mock RPC in `tests/cloud.rs` to return counts and add a mode
    that silently drops rows so RC-1/RC-2 are regression-locked.

### Phase 1 — Per-install device identity so all N players can see each other (P0)

- **1.1** Add a stable per-install `device_id` (random UUID generated on first
  run, stored in `meta` as `cloud_device_id`), sent as `p_device` on ingest
  and returned as `CloudRow.device`. `pulled_rows` filters
  `row.device != cloud_device_id`. Remove `row.device != own_key`
  (`sync.rs:958`): the shared password hash stays the auth key and the
  server-side gate, the device id is the identity.
  Files: `gateway.rs`, `client.rs`, `payload.rs`, `sync.rs`,
  `store/lib.rs` (`meta`), `app`/UI if it surfaces an id.
- **1.2** Server: `cloud_ingest` stamps `device` from `p_device` (not from the
  password hash). Keep `cloud_pull` returning `device` per row. If a server
  cannot change, the client falls back: filter on `device != p_key` only when
  `p_device` was absent (unknown device) and log the decision once at
  `debug` (`E2.3`).
- **1.3** Backfill/upgrade: existing rows have the password hash as `device`;
  a first pull after upgrade shows them as `own-device` until re-pushed. Add a
  one-time `meta` marker `cloud_device_id_seeded = 1` and re-push rules
  documented in `docs/PROTOCOL.md`.
- **1.4** Tests. Round-trip three fake devices through the mock: P1 pushes, P2
  and P3 pull and land the row; P2's own push does not come back to P2; a
  reinstalled P2 (new id) sees P1's rows as partner rows (`E2.1`, `E2.2`,
  `E2.4`).
- **1.5 Additive slices** (RC-9, E2.8). Change `latest_orders_query` so the
  slice resolves **per order id**, not per snapshot: for each
  `(item, location, auction_type, quality, enchantment)` take the newest
  `last_seen_at` **row** (and its `unit_price_silver`/`amount`), with the
  existing local-before-cloud tie-break. Equivalently: `ROW_NUMBER() OVER
  (PARTITION BY item_type_id, location_id, auction_type, quality_level,
  enchantment_level, order_id ORDER BY last_seen_at DESC, local ASC) = 1`,
  then no per-slice filter. A partner's 1-row snapshot then **adds** its row
  to the slice instead of replacing the whole snapshot. This is the change
  that makes `T8_RELIC` visible from *any* city, by *any* player, without
  erasing someone else's rows.
- **1.5b Bounded staleness — the explicit trade-off.** A snapshot that
  *dropped* an order (sold/delisted) no longer removes it; the order remains
  visible until its own `last_seen_at` falls outside `DEFAULT_MAX_LOCAL_AGE`
  (24 h, `market/src/lib.rs:51`) — the same `local_quotes_detailed` cutoff that
  already reports `skipped_stale`/`newest_skipped_at`
  (`market/src/source.rs:104-152`). Decide and document the bound (24 h is
  safe; a shorter per-side TTL is better for price accuracy), and when the
  bound hides a row log `quote_stale_hidden rows=N newest_at=...`. Test:
  `a_sold_order_ages_out_of_the_slice_at_max_age`. Document the new semantics
  in `PROTOCOL.md`.
- **1.6** Cross-server rows (`E2.13`) and foreign-server rows in a pull
  (`E4.5`) are skipped with a `warn pull_row_foreign_server rows=N` count.
- **1.7 Slice index (EF-3).** Add
  `CREATE INDEX IF NOT EXISTS ix_observed_orders_slice_rank ON observed_orders
  (item_type_id, location_id, auction_type, quality_level, enchantment_level,
  last_seen_at DESC)`
  in the schema-7 migration, and change the per-order slice query (1.5) to
  filter by `item_type_id` first so it uses this index as a range scan instead
  of scanning all 38k rows. `EXPLAIN QUERY PLAN` must show
  `SEARCH ... USING INDEX ix_observed_orders_slice_rank` and no
  `TEMP B-TREE`; assert it in a test.
- **1.8 Register O(1) (EF-1, EF-2, EF-7).** Add a single `meta.data_version`
  counter bumped inside the same transaction as every write (capture insert,
  cloud pull, migration), and make `data_version()` a one-row read. Add
  `CREATE INDEX ix_observed_orders_server_time ON observed_orders (server_id,
  observed_at)` so the push select and the pending count stop temp-sorting
  32k rows. Do **not** re-open the store inside `pending_for` /
  `current_push_watermark` — compute pending from the pass's own `Store` at
  the end of `run_pass` and pass the watermark through. Tests:
  `data_version_is_a_single_row_read`,
  `a_push_select_uses_the_server_time_index`,
  `pending_is_computed_without_reopening_the_store`.
- **1.9** Merge `orders_revision` into the same `data_version` read where both
  are consumed (EF-7); keep `orders_revision` as a column for the existing
  test expectations.

#### Phase 1 — landed (2026-12-26)

Implemented across `albion-rust-cloud` (`gateway.rs`, `client.rs`, `payload.rs`,
`sync.rs`), `albion-rust-store`, `albion-rust-ui`, `albion-rust-app`:

- **1.1** `gateway::{DEVICE_ID_META_KEY, DEVICE_ID_SEEDED_META_KEY, new_device_id}`;
  `ensure_device_id` generates a UUID v4 once per install and persists it in
  `meta`, logging `device_id_generated`. `client::ingest`/`pull` and
  `CloudTransport::ingest`/`pull` take `device` and send it as `p_device`.
  `PassReport.device` records the id; `DeviceIdentity { device_id,
  password_key }` replaces the bare `own_key` in `pulled_rows` /
  `pulled_rows_with_stats`. `albion-rust cloud test` and the sync worker use
  the same id (`device_id_for` in the CLI).
- **1.2** The mock server stamps `device` from `p_device` (toggle
  `stamp_device = false` reproduces a pre-Phase-1 server that stamps
  `sha256(password)`), and `cloud_pull` returns the stored `device`.
  `DeviceIdentity::is_own` treats a row as own when its device equals the
  per-install id **or** the password hash, so legacy rows / an old server keep
  working; `pull_own_device_rows` logs when own rows were filtered.
- **1.3** `cloud_device_id_seeded = 1` is written beside the id. Legacy rows
  stay hash-stamped until re-pushed (documented in `docs/PROTOCOL.md` §9).
- **1.4** `crates/albion-rust-cloud/tests/cloud.rs`:
  `three_devices_sharing_a_password_see_each_others_captures` (P1 pushes
  Thetford `T8_SOUL` → P2/P3 land it; P2 pushes Brecilien `T8_RELIC` → P1/P3
  land it; re-run is a no-op; three distinct ids, none the hash),
  `a_reinstalled_device_gets_a_new_id_and_sees_partner_rows`,
  `legacy_hash_stamped_rows_are_still_filtered_as_our_own_echo`.
- **1.5** `latest_orders_query` now uses
  `ROW_NUMBER() OVER (PARTITION BY …, order_id ORDER BY last_seen_at DESC,
  local ASC, observed_at DESC)` with `order_rank = 1` (additive slice). Store
  tests `additive_slice_keeps_every_order_and_refreshes_the_still_listed_ones`,
  `a_dropped_order_keeps_its_old_last_seen_at_for_the_age_cutoff`,
  `cloud_row_never_supersedes_a_newer_local_row` (rewritten for additive
  semantics); `albion-rust-market` `newer_snapshot_supersedes_older_listing`
  replaced by `a_newer_snapshot_adds_to_the_listing_and_supersedes_the_same_order`.
- **1.6** `filter_pull_server` skips pulled rows whose `server_id` is neither
  the active server nor `0`, counts `pull_rows_foreign_server`, logs `warn`.
  Test `a_pull_row_for_another_server_is_skipped_and_counted`.
- **1.7** Schema 7 (`SCHEMA_VERSION = 7`) adds `ix_observed_orders_slice_rank`
  and `ix_observed_orders_server_time` with idempotent `CREATE INDEX IF NOT
  EXISTS` (also installed on an existing schema-6 DB). Plan asserted by
  `a_slice_query_uses_the_rank_index` (`SEARCH … slice_rank`).
- **1.8** `meta.data_version` is bumped in the same transaction as every write
  (`insert_observations`, `insert_cloud_rows`, and seeded on migration);
  `data_version()` is a one-row `meta` read with the old fingerprint as the
  missing-counter fallback (and a hard `Err` when `meta` is unreadable).
  `PassReport.pending` is filled on the pass's own store at the end of
  `run_pass`; the worker no longer opens a second store per pass on the
  success path (`current_push_watermark` removed). Tests
  `data_version_is_a_single_row_read`,
  `a_push_select_uses_the_server_time_index`,
  `pending_is_computed_without_reopening_the_store`.
- **1.9** `Store::change_versions()` returns `(data_version, orders_revision)`
  from one `meta` query; the UI poll uses it instead of two reads
  (`change_versions_returns_both_counters_in_one_read`).

Not done in this phase: the plan's `warn legacy_device_rows returned=R
hash_device=R` line is covered by the identity fallback and its test, but not
emitted as its own log record (pull-side counting is `pull_rows_own_device`).

### Phase 2 — Pulled rows must update, not only insert (P1)

- **2.1** `insert_cloud_rows` becomes an upsert on
  `(server_id, snapshot_hash, order_id)`: on conflict update `last_seen_at =
  MAX(last_seen_at, excluded.last_seen_at)` and `observed_at = MIN(...)`
  (keep the first-seen capture time; freshness moves). Report
  `CloudPulled { inserted, updated }` separately (`E3.7` for gold/histories).
- **2.2** Decide `source` (`RC-11`): keep `cloud:<dev>:<orig>` on insert so
  the push filter excludes it; do **not** rewrite an existing local row's
  `source`. A re-pulled row for an existing local row updates `last_seen_at`
  only.
- **2.3** `latest_orders` slice rule (already Phase 1.5): a pulled row that is
  *newer* must win over an older local row for the same `(item, city, side,
  quality, enchant)` and still leave the local row visible in Live — cover
  with `a_newer_pulled_row_supersedes_an_older_local_row_in_price_checker`.
- **2.4 Tests.** `a_re_pulled_row_advances_last_seen_at_without_duplicating`,
  `updated_counts_are_reported_separately_from_inserted`,
  `a_partner_row_for_a_city_we_never_visited_lands_unchanged` (`E2.6`),
  `gold_re_pull_updates_observed_at_not_a_duplicate`.

#### Phase 2 — landed (2026-12-27)

`crates/albion-rust-store/src/lib.rs`, `crates/albion-rust-cloud/src/sync.rs`,
`crates/albion-rust-ui/src/cloud.rs`, `crates/albion-rust-app/src/main.rs`:

- **2.1 / E3.7** `CloudPulled` carries `orders` / `histories` / `gold`
  (inserted, as before) plus `orders_updated` / `histories_updated` /
  `gold_updated`, with `inserted()`, `updated()`, `total()`. `insert_cloud_rows`
  is now a real upsert:
  - orders `ON CONFLICT(server_id, snapshot_hash, order_id)` →
    `last_seen_at = MAX(...)`, `observed_at = MIN(...)`;
  - histories `ON CONFLICT(server_id, snapshot_hash, ts)` → `observed_at =
    MAX(...)`;
  - gold `ON CONFLICT(server_id, ts)` → `observed_at = MAX(...)` and the price
    of the newer observation.
  A row counts as `updated` only when the pull actually raises freshness; an
  identical re-pull is still a duplicate/no-op (E1.7 watermarks unchanged), so
  the "all duplicates" reporting from Phase 0 is preserved. `orders_revision`
  and `data_version` bump on inserts *and* updates.
- **2.2** The existing row's `source` is never rewritten: a local `offers` row
  stays local, a pulled copy stays `cloud:<device>:<orig>` (push filter still
  excludes `cloud%`). The conflict branches deliberately do not touch `source`,
  `item_type_id`, `location_id`, price or amount.
- **2.3** The additive slice from 1.5 already picks the newer row per order id;
  the integration test now locks both directions: a newer partner snapshot wins
  the Price Checker slice for that order while the local capture stays visible
  in Live (`latest_orders_filtered_with_cloud(..., include_cloud=false)`).
- **2.4** Store tests: `a_re_pulled_row_advances_last_seen_at_without_duplicating`,
  `updated_counts_are_reported_separately_from_inserted`,
  `a_pulled_row_never_rewrites_a_local_rows_source`,
  `a_partner_row_for_a_city_we_never_visited_lands_unchanged`,
  `gold_re_pull_updates_observed_at_not_a_duplicate`,
  `history_re_pull_updates_observed_at_not_a_duplicate`,
  `a_newer_pulled_row_supersedes_an_older_local_row_in_the_slice`.
  Sync/cloud tests: `a_re_pulled_row_advances_last_seen_at_without_duplicating`
  (pass level: update counted, `changed` true, re-pull a duplicate again),
  `a_newer_pulled_row_supersedes_an_older_local_row_in_price_checker`,
  `a_partner_row_for_a_city_we_never_visited_lands_unchanged`.
- **Observability hook for Phase 4** `SyncStats` gained
  `pulled_orders_updated` / `pulled_histories_updated` /
  `pulled_gold_updated` (`pulled_updated()`, `pulled_total()`), filled from
  `CloudPulled`; `report.changed` counts updates as a change; the per-pass log
  line, `albion-rust cloud sync` output and the UI status/manual-sync text show
  the updated counts.
- **Docs** `docs/PROTOCOL.md` §9 documents the upsert rule.

Not done in this phase (intentionally, still Phase 4): the status line still
says `pushed N` for selected rows and a 0/0 pass is still green; those are
items 4.1–4.5/4.7–4.9. Server-side `cloud_ingest` must also keep
`last_seen_at` fresh (plan's open question #2) for updates to be observable in
the shared table; the client-side pull/upsert does not depend on it.

### Phase 3 — Transport: a monotonic pull cursor, not `observed_at` (P1)

- **3.1** Add a server-side `ingest_seq bigint` (sequence or `bigserial`) per
  shared row, and make `cloud_pull` take `p_since_seq` instead of/in addition
  to `p_since`. Keep `p_since` (observed_at) for old clients; new clients send
  both and advance only the seq watermark.
- **3.2** Client: store `cloud_pull_seq_watermark` in `meta`; `CloudPull` gains
  `next_seq`; `ingest_pull` advances it to the server's `next_seq` only after
  the ack/inserts succeed. Paginate (`E4.6`): loop until a page returns fewer
  than the server's page limit, advancing `p_since_seq` per page and logging
  `pull_page rows=R next_seq=...`.
- **3.3** This kills RC-6 (skewed clocks) and the "pull returns the last row
  again" tail: a row inserted with `observed_at` slightly older than the
  watermark is still delivered because its seq is new.
- **3.4 Pagination and bounded memory (EF-4).** Send `p_limit = 500` on the
  pull; parse one page, insert it, advance `p_since_seq`, repeat until a page
  returns fewer than the limit (or the same `next_seq` twice → stop and log
  `pull_page_stalled` at `warn`). Never hold more than one page in memory.
  Log `pull_page rows=R next_seq=...` at `info` per page. Test:
  `a_pull_of_1100_rows_is_three_pages_and_lands_all_of_them`.
- **3.5 Tests.** A row inserted with `observed_at` *less* than the current
  watermark still arrives (`E4.11`); a replay with the same seq does not; a
  multi-page pull delivers every page exactly once (`E4.6`); a stalled page
  (same `next_seq`) terminates instead of looping.

#### Phase 3 — landed (2026-12-27)

Implemented across `albion-rust-cloud` (`payload.rs`, `client.rs`, `sync.rs`,
`tests/cloud.rs`), `albion-rust-app` (`main.rs` CLI), `docs/PROTOCOL.md` §9:

- **3.1** `cloud_pull` request gains `p_since_seq` and `p_limit`;
  `CloudPull` gains `next_seq: Option<i64>` (skipped when absent, so a
  pre-Phase-3 server's response still decodes). `CloudPull::row_count()` /
  `is_last_page(limit)` drive the paging loop.
- **3.2** `sync::pull_seq_key(server)` = `cloud_pull_seq_watermark:<server>`;
  `read_seq_watermark` / `write_seq_watermark` (monotonic, unreadable → 0 with
  `watermark_unreadable`). `ingest_pull` takes a `seq_mode` flag: in seq mode it
  does not move the legacy `observed_at` watermark (the caller advances seq).
- **3.3** A row with `observed_at` behind the legacy pull watermark still
  arrives because the seq cursor, not `observed_at`, decides what is new.
- **3.4** `CLOUD_PULL_PAGE = 500` (`payload.rs`); `pull()` loops pages,
  inserts each page in its own transaction, logs `pull_page rows=… next_seq=…`
  at `info`, and stops on a short page or a repeated `next_seq`
  (`pull_page_stalled`, `warn`). Memory is bounded by one page.
- **3.5** Unit tests in `sync.rs`: `a_pull_of_1100_rows_is_three_pages_and_lands_all_of_them`,
  `a_clock_skewed_row_behind_the_observed_at_watermark_still_arrives`,
  `a_stalled_page_terminates_the_pull_loop`,
  `a_replay_with_the_same_seq_does_not_re_deliver_rows`. Integration test in
  `tests/cloud.rs`: `a_large_pull_pages_by_seq_and_lands_every_row_once`
  (1 100 rows from P1 → P2 in three 500-row pages → second pass empty).
  The mock server (`tests/cloud.rs`) now assigns `ingest_seq` per stored row,
  pages by `p_since_seq`/`p_limit` and returns `next_seq`; a `seq_paging=false`
  toggle keeps the legacy `observed_at > p_since` contract covered.

### Phase 4 — Truthful logging, status and a push/pull checker (P0 — the user's explicit ask)

- **4.1** Per-pass log line (`sync.rs:report_push`) must carry, at `info` when
  anything was *attempted or changed*:
  `trigger, server, device, push: selected=S stored=A ack=M batches=B,
  push_watermark before/after, pull: returned=R inserted=I updated=U
  own=O dup=D, pull_watermark before/after, duration_ms`.
  Empty passes stay `debug` with the exact reason (already done), but the
  reason list gains `push_ack_zero`, `push_partial_ack`, `pull_all_own_device`,
  `pull_all_duplicate`, `pull_empty since=...`, `push_nothing_new
  watermark=... newest_local=...` (`E1.1`–`E1.11`).
- **4.2** Status line (`ui/cloud.rs:CloudStatus::line`) stops saying
  `pushed N` for selected rows. It reads from the last *acknowledged* outcome:
  - `pushed 12 (ack 12)` vs `push selected 12, ack 0 — server stored nothing`
    (error tone) (`E5.1`/`E5.2`);
  - `pulled 3 (inserted 2, updated 1)` vs `pulled 0, returned 0` /
    `pull returned 5, all filtered (own 4, dup 1)` (warn tone, never green)
    (`E5.3`/`E5.4`);
  - a separate `last_ack_at` and `last_pull_landed_at` so the line can say
    "last row stored 4s ago" and "last row received 12s ago", distinct from
    "last pass finished".
- **4.3** A **Push/Pull checker** in diagnostics (`Copy diagnostics`): last 5
  passes with trigger, device, server, selected/stored/ack,
  returned/inserted/updated, and the watermark before/after for both
  directions; plus the device id, server and endpoint so two PCs can be
  compared (`E5.6`, `E5.8`). This is the "checker that the data is actually
  successfully pushed" the user asked for.
- **4.4** The `last_pushed_at` field must mean "last pass that got a
  non-zero ack", not "last pass that ran a push" (`E5.5`).
- **4.5** Tone from rows-moved, not pass-finished (RC-14, `E5.7`): a 0/0 pass
  is at best Neutral, never green.
- **4.6** `albion-rust cloud status` (`app/src/main.rs:1294-1330`) prints only
  `watermarks: push=… pull=…` and local table counts — it never says whether
  a pull returned rows or whether a push was acknowledged. Add `device`,
  `pushed_ack`, `pull_returned`, `pull_inserted`, `pull_updated` (last pass,
  from the store's `meta` last-pass record written by the worker) and a
  `--last-passes` listing so a CLI user can verify the same thing the UI
  shows (`E5.9`).
- **4.8 Last-pass record in `meta` (the worker writes, the CLI/UI reads) (EF-6).**
  Persist the last 5 `PassReport` summaries as one JSON value in `meta` under
  `cloud_last_passes` (written at the end of each pass, inside the same
  connection the pass already has, and **not** re-opening the store). This is
  what `albion-rust cloud status --last-passes`, the diagnostics dump and the
  status line read — none of them re-run a query per pass. Bound the JSON at
  2 KB. Test: `last_five_passes_are_persisted_and_read_by_the_cli`.
- **4.9** The status line must not call `pending_for` per frame; it reads the
  pending count from the last persisted pass record (the `meta` value of 4.8).
  Test: `status_line_reads_pending_from_the_pass_record`.
- **4.7 Tests.** `status_line_reports_ack_not_selected`,
  `a_zero_ack_pass_produces_an_error_tone`,
  `a_filtered_pull_is_warn_not_ok`, `a_zero_zero_pass_is_not_green`,
  `diagnostics_lists_last_five_passes`,
  `cloud_status_cli_reports_ack_and_pull_figures`.

#### Phase 4 — landed (2026-12-27)

Implemented across `albion-rust-cloud` (`sync.rs`, `lib.rs`),
`albion-rust-store` (`lib.rs`), `albion-rust-ui` (`cloud.rs`, `app.rs`) and
`albion-rust-app` (`main.rs`):

- **4.1** `report_push` (per-pass log line) now names `trigger, server, device,
  push_selected, push_stored (ack), push_batches, push_watermark before→after,
  pull_returned, pull_inserted, pull_updated, pull_own, pull_dup,
  pull_foreign, pull_watermark before→after, duration_ms`; empty passes stay
  `debug` with the reason.
- **4.2/4.5** `CloudStatus::line` renders the last persisted `PassRecord`:
  `pushed N (ack N)` vs `push selected S, ack 0 — server stored nothing`,
  `pulled N (returned R, inserted I, updated U, filtered F)` vs
  `pull returned R, all filtered (own O, dup D)`. `CloudTone::Neutral` covers a
  0/0 pass; `last_ack_at` and `last_pull_landed_at` are separate from
  `last_pushed_at`/`last_success_at`.
- **4.3/4.8** `PassRecord` (serialisable, bounded) is persisted at the end of
  every pass on the pass's own `Store` under `meta.cloud_last_passes`
  (`CLOUD_LAST_PASSES_KEEP = 5`, `CLOUD_LAST_PASSES_MAX_BYTES = 2048`); the
  worker seeds its status from it at start. `CloudStatus::diagnostics_block`
  renders the last five passes with `device=… server=… endpoint=…` and each
  pass's push/pull counts and watermarks; `App::diagnostics` embeds it.
- **4.6** `albion-rust cloud status` prints `device`, `server`,
  `pull_seq_watermark`, the last pass's `pushed_ack` / `pull_returned` /
  `pull_inserted` / `pull_updated` / `pending`, reads per-server watermark keys
  (`cloud_*_watermark:<server>` with the legacy key as seed), and gains
  `--last-passes` listing the persisted records. `cloud sync` (CLI) also
  persists a record so `--last-passes` sees it.
- **4.9** `CloudController::status` reads the pending count from the worker's
  in-memory status, or from `meta.cloud_last_passes` when no worker has run
  yet; it never runs a pending COUNT per frame.
- **4.7** Tests: cloud `last_five_passes_are_persisted_and_read_by_the_cli`,
  `the_persisted_record_is_readable_after_a_reopen`,
  `a_zero_ack_pass_records_selected_but_no_ack`; ui
  `status_line_reports_ack_not_selected`,
  `a_zero_ack_pass_produces_an_error_tone`, `a_filtered_pull_is_warn_not_ok`,
  `a_pull_that_lands_rows_is_ok_and_names_inserted_and_updated`,
  `a_zero_zero_pass_is_not_green`, `diagnostics_lists_last_five_passes`,
  `status_line_reads_pending_from_the_pass_record`; app
  `cloud_status_cli_reports_ack_and_pull_figures`.

### Phase 5 — End-to-end proof, not words (P0)

- **5.1** `crates/albion-rust-cloud/tests/cloud.rs`: a **three-device**
  integration test over the mock server — P1 store insert → `run_pass` → P2
  and P3 `run_pass` → assert both have P1's row in `latest_orders` and report
  `returned=1 inserted=1 own=0 dup=0`; P2 then pushes its own row and P1/P3
  pull it; a re-run is a no-op with `changed=false` and watermarks unchanged.
  Add the city case: P1 in Thetford pushes `T8_SOUL`, P2 in Brecilien sees
  Thetford's `T8_SOUL`, P2 pushes Brecilien `T8_RELIC`, P1 and P3 see
  Brecilien's `T8_RELIC` (`E2.1`, `E2.6`, `E2.14`).
- **5.2** Deterministic clock (injected `now`) so tests are not wall-clock
  dependent (`AGENTS.md` rule).
- **5.3** A manual end-to-end checklist in `README.md` (2–4 PCs, same
  password, watch the status line for `ack` and `inserted`, `Copy
  diagnostics` shows the last five passes) so the user can verify on the real
  machines (`E5.9`).
- **5.4** Fix the schema-6 migration error seen in B's log: `no such index:
  ix_observed_orders_slice` (`store/lib.rs:288-311`). Wrap drop+create in one
  transaction, retry on `SQLITE_BUSY`, refuse a newer schema clearly
  (`E4.9`, `E4.10`) with `migration_index_failed` / `schema_version_newer`
  logs. (This is what stopped B's worker in the first place.)
- **5.5** Assert the local-only invariant (`E6.3`): with `enabled=false` no
  cloud transport is constructed, no `meta` cloud key is written, and the
  existing workspace suite still passes.

#### Phase 5 — landed (2026-12-27)

Implemented across `albion-rust-cloud` (`sync.rs`, `lib.rs`,
`tests/cloud.rs`), `albion-rust-store` (`lib.rs`, `Cargo.toml`),
`albion-rust-ui` (`cloud.rs`), `albion-rust-app` (`main.rs`), `README.md`:

- **5.1** `three_devices_sharing_a_password_see_each_others_captures` now
  asserts the surfaced figures at every step: P1's push is acknowledged
  (`rows_acknowledged == 1`), P2 and P3 each report
  `pull_rows_returned == 1, own == 0, dup == 0` and land the row in
  `latest_orders`; P2's second pass reports `returned == 1, own == 1, dup == 0`
  (its own echo behind its advanced seq cursor), lands nothing, and keeps its
  own capture local; P1 and P3 land Brecilien's `T8_RELIC` from any city; a
  re-run reports `changed == false`, `rows_acknowledged == 0`, and unchanged
  push/pull watermarks.
- **5.2** `PassClock { System, Fixed(i64) }` on `SyncConfig`; `run_pass`,
  `set_error`, `record_error` and `pull`'s `pull_empty` age use
  `config.clock.now_millis()` instead of `SystemTime::now()`.
  `sync_once_with_transport_clock` drives a fixed clock; the three-device test
  pins `finished_at` and asserts it equals the injected value; unit test
  `the_pass_clock_is_injected_not_the_wall_clock`.
- **5.3** `README.md` "Verifying shared cloud between machines (2–4 PCs)"
  checklist: ack vs selected, inserted/updated/filtered, per-install device id in
  `Copy diagnostics`, cross-city visibility, restart resume, and local-only off
  wording.
- **5.4** The schema-6 drop+create pair and the schema-7 index creation each run
  in one `unchecked_transaction` with a bounded `SQLITE_BUSY` retry
  (`migration_busy_retry`), logging `migration_index_failed` with `busy=` on a
  non-busy failure and leaving the previous index intact for the next open; a
  stored `schema_version` higher than ours logs `schema_version_newer` and
  returns `StoreError::SchemaNewer` without writing. Store tests
  `schema_6_index_recreation_is_atomic_and_leaves_both_indexes` (schema-5 DB
  migrates; both indexes rebuilt on `last_seen_at`, backfill ran) and
  `a_newer_schema_version_is_refused_clearly`.
- **5.5** `run_pass` refuses a `GateState::Blocked` gate with
  `SyncErrorKind::Auth` before opening the store: no transport call, no
  `cloud_device_id`, no watermark `meta` keys. Tests
  `local_only_mode_constructs_no_cloud_transport_and_writes_no_cloud_meta`
  (integration) and `a_blocked_gate_makes_no_network_call_and_writes_no_cloud_meta`
  (unit); the full workspace suite passes.

### Phase 6 — Docs and release notes

- `docs/PROTOCOL.md`: the `cloud_ingest` ack shape, `p_device` vs `p_key`,
  `ingest_seq` and `p_since_seq`, the upsert-on-pull rule, per-server
  watermark keys, and the additive-slice rule (RC-9).
- `docs/DEVIATIONS.md`: why the shared-cloud pull is an upsert, why the device
  identity changed, and why slices now resolve per order id (and what the
  24 h age bound does).
- `README.md`: the status-line wording (`stored`/`ack`, `inserted`/`updated`),
  the diagnostics checker and the multi-PC checklist.
- `THIRD_PARTY_NOTICES.md`: only if any code is ported.

#### Phase 6 — landed (2026-12-27)

Documentation-only phase; no code or wire change, no ported code so
`THIRD_PARTY_NOTICES.md` is unchanged.

- `docs/PROTOCOL.md` §7/§9: the additive `ROW_NUMBER` per-order slice (replacing
  the old `DENSE_RANK` slice wording), `p_key` vs the per-install `p_device`
  (`cloud_device_id`, legacy password-hash fallback), the `ingest_seq` /
  `p_since_seq` / `p_limit` page cursor, the upsert-on-pull rule and `updated`
  counts, per-server watermark keys, `cloud_push_watermark:<server>:tie`, the
  `meta.cloud_last_passes` pass record, and the `enabled=false` local-only
  invariant.
- `docs/DEVIATIONS.md` "Shared cloud sync" and "Freshness model": the
  insert-ignore → upsert change, the per-install device identity and why (the
  shared password hash made every PC's rows "own"), per-order additive slices
  with the 24 h `DEFAULT_MAX_LOCAL_AGE` bound, the truthful status line
  (ack, inserted/updated, neutral 0/0, pending/ack/pull ages) and the
  server-assigned seq cursor.
- `README.md` "Shared cloud", "Verifying shared cloud between machines" and
  "Copy diagnostics": the `pushed N (ack N)` / `pulled N (returned R, inserted
  I, updated U, filtered F)` wording, the `device/server/endpoint` + last-five
  pass checker, the per-install device id and the additive slice/freshness
  behaviour.

## Server-side unknowns to verify first (cannot be answered from this repo)

The Supabase RPC bodies live outside the repo (only the client contract is
checked in: `client.rs`, `payload.rs`, `tests/cloud.rs`). Several fixes depend
on what the server actually does today, so verify these **before** assuming
Phase 1/3 are possible as written:

1. **What does `cloud_ingest` stamp in `device`?** The client sends no device
   field at all (`CloudOrderRow` has no `device`; the mock invents it from the
   password hash at `tests/cloud.rs:186-189`). If the real server stamps the
   `p_key` hash, RC-4 means every row is own-device for every player. Confirm
   by pushing one row from A and `SELECT device FROM` the shared table.
2. **Does `cloud_ingest` dedupe on the payload's primary key?** If it
   `ON CONFLICT DO NOTHING`s, a re-patch of a row (new `last_seen_at`) never
   updates — the upsert in Phase 2 needs the server to update `observed_at`
   too, or the client must send `last_seen_at` and the server must keep it.
3. **What does `cloud_pull` return as `device`, and does it exclude the
   caller?** If it already excludes `p_key`, the RC-4 echo filter is
   redundant; if it does not, it must be excluded by device id.
4. **Is there a row limit on `cloud_pull`?** PostgREST caps a result set; if
   the RPC returns everything in one call, a 100k-row first pull will be a
   multi-MB response and may time out (E4.6/E4.14). Confirm the max and add
   pagination.
5. **Is there an `ingest_seq` / sequence column available?** Phase 3 needs
   one. If the table cannot be altered, fall back to `(observed_at, order_id)`
   as the cursor and keep the tie rules in 0.5.

Record the answers here when known, so the plan does not silently assume
them.

## Logging catalogue (every line name used above)

Every failure and every state transition has a stable `message` string so a
log search (or `--last-passes`) finds it:

| Message | Level | When |
|---|---|---|
| `push_ack_zero` | warn | non-empty batch, ack stored 0 |
| `push_partial_ack` | warn | ack stored < selected |
| `push_ack_unknown` | debug (once) | server returned no counts |
| `push_batch_failed` | error | a batch ingest failed |
| `push_nothing_new` | debug | push selected 0, watermark vs newest local |
| `push_older_than_watermark` | debug | local rows older than the cursor |
| `push_server0_relabelled` | debug | rows with `server_id = 0` pushed under the active server |
| `push_duplicate` | debug | idempotent re-send |
| `push_loop` | info | each 5000-row batch of a large push |
| `watermark_tie` | info | boundary rows with a shared timestamp |
| `watermark_unreadable` | warn | corrupt value, starting from 0 |
| `watermark_server_switch` | info | cursor per server changed |
| `pull_empty` | debug | returned 0 with watermark > 0 and its age |
| `pull_all_own_device` | debug | everything filtered as own |
| `pull_all_duplicate` | debug | everything filtered as duplicate |
| `pull_partner_breakdown` | debug | rows per partner device |
| `pull_own_device_rows` | debug | own echo rows filtered out of a mixed pull |
| `pull_rows_foreign_server` | warn | server mismatch rows skipped |
| `pull_row_invalid` | warn | row with missing/invalid fields skipped |
| `pull_page` | info | each page of a paginated pull |
| `pull_chunked` | info | chunked insert progress |
| `pull_insert_failed` | error | insert step failed, watermark untouched |
| `quote_stale_hidden` | info | age bound hid rows from the board |
| `quote_unknown_location` | debug | city id not in `canonical_location` |
| `freshness_samples` | debug | local vs cloud sample counts |
| `freshness_adopted` | info | a tab adopted a newer (possibly partner) sample |
| `device_id_generated` | info | first-run device id |
| `legacy_device_rows` | warn | rows with a hash-shaped device (old client) |
| `device_stale` | info | a partner device has not synced for a while |
| `ingest_ok_false` | error | RPC returned ok:false |
| `server_missing_ack_counts` | warn (once) | old server, unverified push |
| `migration_index_failed` | error | store index migration failed |
| `schema_version_newer` | warn | DB newer than the app |
| `cloud sync pass` | info/debug | the per-pass summary (existing name) |

## Ordering and risk

1. **Local-cost work first (EF-1/2/3 = items 1.8/1.9/1.7)**: the `data_version`
   one-row read, the `(server_id, observed_at)` and `slice_rank` indexes, and
   removing the `Store::open` calls from `pending_for`. These change no wire
   behaviour, are unit-testable, and remove ~95% of the per-poll and per-pass
   CPU before any network work starts. They also make every later measurement
   trustworthy (a 10 ms `data_version` otherwise masks the effect of the rest).
2. Phase 0 + Phase 4.1/4.2: they stop the watermarks from running away and
   make the next real attempt visible. Without these, every later phase is
   tested against a system that hides its own failure.
3. Phase 1 (per-install id + additive slices + slice index) next: the id is
   what lets N players see each other, and the additive-slice change is what
   makes a partner's single-item query **add** to the city's prices instead of
   wiping them (RC-9). Both are prerequisites for the T8_RELIC-any-city
   scenario.
4. Phase 2 (upsert) is what makes "live fetch it because it is in the cloud"
   true for a PC that already has a local row for the same item/city.
5. Phase 3 removes the clock-skew landmine and the unbounded-pull landmine
   (pagination, bounded memory) once 0–2 hold.
6. Phase 5.4 (migration) is a fix in the store that should land with Phase 0:
   B's worker is currently dead because of it.

### Efficiency acceptance gates

Add to the "working" definition, measured on a 38k-row DB:

| Metric | Before (measured) | Target |
|---|---|---|
| `data_version()` per call | 10.2 ms | ≤ 0.05 ms (one-row `meta` read) |
| `pending` count per pass | 17 ms + one `Store::open` | ≤ 1 ms, no reopen (indexed COUNT) |
| `latest_orders` slice plan | full scan + temp B-tree | index range scan, no temp b-tree |
| push 5 000 rows | 10 serial requests, lock held throughout | ≤ 5 requests, lock only around watermark |
| pull of 40k rows | one multi-MB parse, then chunked insert | pages of 500, bounded memory |
| `cloud status` CLI | opens store, 3 counts | reads `meta.cloud_last_passes` |

Out of scope: changing the Supabase project, RLS, or the password gate
semantics. Local-only capture and display must not regress: run the existing
workspace suite plus the new tests, and confirm `[cloud] enabled = false`
performs zero network calls.
