# Location tracking across city changes: why the offline-freshness flow breaks

> Status: **implemented** — 2026-12-27. Diagnosis + plan written first; all
> four phases (0–4) landed in the same change set and the full gate
> (`fmt`, `clippy`, workspace + `ui`/`desktop-lite` clippy, `cargo test
> --workspace`, `--help`) passes. Companion to
> `docs/CLOUD_SYNC_FIX_PLAN_2026-12-26.md` (which fixed the shared-cloud
> transport; this document fixes the **local** location/freshness pipeline that
> the partner hit while testing 0.3.0), `docs/PROTOCOL.md` §7 and
> `docs/DEVIATIONS.md`.
>
> Implementation map:
> - Phase 0: `albion-rust-market::locations` gained `5000`/`5001`/`5002` +
>   `canonical_id`; `albion-rust-albion::location` gained
>   `canonical_city`/`canonical_location`/`canonical_market_id` and the
>   `known_market_id` ids; the UI Location filter folds to canonical cities and
>   `Store::latest_orders_for_city` / `Store::non_market_location_rows` were
>   added. Docs: README location table + `PROTOCOL.md` §7.
> - Phase 1: `App::new` no longer auto-fills the override; a seed is never
>   pinned (`LocationSource`, `location_seeded` log); a decoded city replaces a
>   stale override and a cleared override releases the pin; zone/cluster
>   signals share one parser (`location_from_cluster_param`).
> - Phase 2: `PhotonParser::reset` + `ReceiveReport::identity`;
>   `Dispatcher::reset_for_connection` on cluster and challenge changes; the
>   stalled-decoder watchdog (`capture_stalled`, `CaptureStatus::is_stalled`);
>   queued Start during reap; slice-interruptible supervisor backoff.
> - Phase 3: header shows location source + market badge; the filter list is
>   canonical; location transitions are logged; diagnostics carry
>   `non_market_location_rows`.
> - Phase 4: docs only. The read-side fold was left in place (no row rewrite),
>   per L1.2 / L5.4.

## The flow that must work

A player travels between royal cities while capture is running, and **every**
tab agrees about what they are looking at, within a second, without stopping or
restarting anything:

- Standing in Thetford: Live shows Thetford rows, header says `Thetford (market)`.
- Travel to Brecilien: header says `Brecilien (market)`; the first market
  snapshot after arriving is attributed to **Brecilien**, not to a zone id, not
  to Thetford.
- Open **Best price**: Brecilien appears **once**, with a price. No `5000`, no
  `5002`, no second `Brecilien`.
- Travel to Lymhurst: capture **keeps working** — rows appear in Live, the
  header flips to `Lymhurst (market)`, no Stop/Start, no app restart.
- Travel to Bridgewatch: same, and the new rows are **immediately fresh**
  (not "pending", not "arriving late", not "only after opening the bank").
- `Stop capture` → `Start capture` is always a clean restart of the decoder:
  nothing from the previous session (location, pending queue, request contexts,
  override) leaks into the new one.
- Refreshing the Live tab (`Refresh` / `F5`) never returns fewer rows than
  before while the database is unchanged.

## Symptoms (partner PC, 0.3.0, asia)

Reported in order, one trip:

1. **Thetford → live ok.** Then travel to Brecilien. Opening the market shows
   `location 5000` in Live, and **Best price shows `5000`** as its own city.
2. **Walk to the bank, back to the market.** Live now says `Brecilien`, but Best
   price still lists `5000` **and** `Brecilien` **and** Thetford.
3. **Brecilien → Lymhurst.** Live stops updating. `Stop capture` / `Start
   capture` does not help. Only **close the app, reopen it, start capture** works
   — and then it captures again.
4. **Lymhurst → Bridgewatch.** Broke again. Same close/reopen workaround, but
   now the data arrives **late / "pending"** — not when the market is opened —
   and only when moving to the bank and reopening the app does the just-captured
   row show up.

So two independent faults are visible: the **location signal** is wrong for
Brecilien and the location **display/city list** accumulates, and the **capture
decoder stops producing rows** until the process is restarted.

## Root causes (ranked)

### LC-1 — `5000` is not a known location, so Brecilien splits into three cities  *(blocker)*

`5000` is the game's Brecilien **city hub** zone (`5000` hub, `5001` plaza,
`5002` bank, `5003` Brecilien **Market**). The repo only maps `5003`:

- `crates/albion-rust-market/src/locations.rs:16-38` — `CITY_IDS` has
  `(5003, "Brecilien")` and nothing for `5000`/`5001`/`5002`.
- `crates/albion-rust-albion/src/location.rs:80-107` — `known_market_id` lists
  the same ids (`0`, `6`, `7`, `1000-1002`, `2000-2004`, `3002-3008`,
  `4000-4002`, `5003`), so `5000` is **not** a known market. The two tables are
  pinned to each other by `location.rs:191-203`; both must gain the ids together.

`normalize_location_id` (`location.rs:10-32`) accepts any 3–6 digit id, and
`is_valid_location` (`location.rs:36-46`) accepts any all-digit id. So `5000`
is accepted as a *valid* session location, market orders ship
`LocationId:null` and get attributed to `"5000"`
(`dispatch.rs:455-476`), and `distinct_locations` (`store/lib.rs:708-719`)
returns `"5000"` because it selects the raw `location_id`. Because order rows
also own the received `LocationId`, the `location_id` column is
written literally.

Trail of what the partner saw:

| Observed | Source |
|---|---|
| header `location: 5000 (no market)` | `app.rs:716-718` → `is_known_market_location("5000")` = false |
| Live table shows `5000` | the row's `location_id` is `"5000"` |
| `5000` is its own row in Price checker | `price_check.rs:130-140` groups by `canonical_location(&order.location_id)` and an unknown id falls back to the raw string (`locations.rs:69-83`) |
| after moving to the bank, `Brecilien` appears **and `5000` stays** | the new rows are attributed to the market zone `5003` and **`latest_orders_query` is additive per `order_id`** (Phase 1.5), so the older rows filed under `5000` stay in the slice until they age out of the cut-off, and they are grouped separately |
| Thetford also stays in the list | the Live **Location filter dropdown** is the cumulative `DISTINCT location_id` over everything ever captured (`store/lib.rs:708-719`), and Price checker/Best aggregate every city present (`price_check.rs:130-140`, `source.rs:126-133`). There is no "this is the city I am in now" row at all. |

The bank trip is the trigger because the bank zone id (`5002`) resolves to a
city that prints as `5000`'s neighbour, and the display then catches up over
`persist_session`'s 1 s throttle (`capture.rs:437-440`). The `(no market)`
badge is honest but it is **too late to avoid the damage**: the rows were
already written under `"5000"`.

### LC-2 — `App::new` auto-fills the location **override** from `meta.last_location`, and `initial_location_override` pins it above the seeded session  *(blocker for LC-3)*

`app.rs:581-587`:

```rust
if app.location_override.is_empty() {
    if let Some(location) = app.session.location.clone() {
        app.location_override = location.clone();
        app.capture.set_location_override(Some(location));
    }
}
```

`app.session.location` is `meta.last_location` (`app.rs:709-731`), written by
`persist_session` from the decoder (`capture.rs:579-588`). On the next Start,
`consume` seeds the session from the same meta (`seed_session`,
`capture.rs:506-524`) and then calls
`initial_location_override` (`capture.rs:483-502`), which **pins** the override
(`state.rs:209-217`) — setting `location_pinned = true`.

The consequences:

- A **seeded** city silently becomes a **pinned** one. Any zone signal that
  cannot resolve (an unknown cluster, a non-city zone, a `<location>@<cluster>`
  form through `apply_zone_location`, which does not split the `@`,
  `state.rs:99-109` vs `316-331`) is then ignored because `clear_location`
  returns early on `location_pinned` (`state.rs:82-89`). The session keeps
  whatever city it had before.
- The override **string is never updated when the decoder learns a new city**
  (`persist_session` writes `state.location_id`, but nothing writes the new id
  back into `App.location_override` / the controller mutex,
  `capture.rs:579-588`, `app.rs:581-587`). So `App.location_override` keeps the
  city from **app launch**, however many cities the player has visited since.
- `Stop capture` → `Start capture` is therefore a no-op for location: it replays
  `seed_session` (the newest meta), then immediately **pins the stale override
  from app launch** (`capture.rs:353-355`, `483-502`). An **app restart**
  re-reads `meta.last_location` (the new city) into `location_override`, which
  pins the new city. That is exactly "Stop/Start doesn't help, closing and
  reopening the app works".
- The UI field is therefore not an override the user asked for; it is a stale
  snapshot that outranks decoded packets.

### LC-3 — the market orders of a new city can be withheld while the pinned old city keeps winning  *(blocker for the Lymhurst / Bridgewatch report)*

`market_orders` (`dispatch.rs:205-266`) attributes every `LocationId:null`
order to `state.location_id`; if it is empty the snapshot is buffered
(`buffer_pending`, up to 32, FIFO drop, `dispatch.rs:270-293`) and only flushed
when `is_valid_location()` becomes true (`dispatch.rs:296-344`). With LC-2:

- A **stale pin** keeps `location_id` non-empty, so the rows are not buffered —
  they are written under the **wrong** city (the one pinned at app launch).
  The header says `Brecilien` because it reads `meta.last_location` which
  `persist_session` keeps updating, while the rows went to Thetford. This is the
  shape the partner saw as "rows for the old city only".
- `apply_zone_location` (op 17 `opGetGameServerByCluster`) does **not** split
  `"<location>@<cluster>"` while `apply_cluster_zone` (op 41/372) does
  (`state.rs:99-124`, `316-331`). If the arriving city is reported in that form
  by op 17, the new city is resolved to `""`, `clear_location` is called, the
  pin blocks it, and the session stays on the old city forever. This is the
  concrete "stuck in Thetford while standing in Brecilien" mechanism.
- Orders buffered while the location was unknown are later flushed with the
  **new** city (`flush_pending` uses `session_location`), so a snapshot browsed
  in one city can land labeled with another.
- `set_session_meta` **never clears** `last_location` (`store/lib.rs:515-517`
  skips empty values), so when the decoder does clear to unknown, the UI header
  keeps showing the previous city and `App::new` re-seeds it next launch. A
  cleared location is indistinguishable from "no update yet".

### LC-4 — the Live tab has no "location" dependency, so the Location filter and `session` display are cumulative  *(observability)*

`App.locations` is rebuilt on every store change from
`store.distinct_locations()` (`app.rs:777-783`) — the set of every raw
`location_id` ever written. The Live table is filtered by `location_filter`,
defaulting to `None` (`app.rs:530`, `app.rs:765-766`), so the table mixes every
city. Neither the filter nor the header is reset or narrowed on a zone change.
Combined with LC-1's additive slices, "Thetford, 5000 and Brecilien" is the
expected rendering of a DB that now contains rows for all three ids.

### LC-5 — the decoder keeps its previous connection's state across a city change and is never reset  *(blocker for "capture stops until app restart")*

`PhotonParser` reassembles fragmented messages keyed only by `start_seq`
(`crates/albion-rust-photon/src/parser.rs:49-57`, `465-503`), bounded to
`MAX_PENDING_SEGMENTS = 64`. It has no `reset()` and is never told that a
connection changed; `receive_packet` splits packets by the first packet's
identity (`parser.rs:89-138`) but keeps no cross-datagram identity state. A city
change re-establishes the game socket (new challenge/peer id); fragments from
the previous connection can then be matched to the new one, and a partially
assembled segment can stay buffered.

`Dispatcher::reset_session` exists for exactly this and is **dead code**
(`dispatch.rs:84-90`; no production caller). `reset_transient` runs only on a
new `opJoin` with a changed character id, or on a server change
(`state.rs:149-154`, `219-224`). So request contexts (`contexts`,
`latest_context`, `history_contexts`) and the 512-entry `Deduplicator`
(`dispatch.rs:27`) can pair an old request context with a new response, and the
dedup set keeps suppressing snapshots that happen to hash the same.

Nothing in the capture path notices that **no observation has been written for
a while** while datagrams keep arriving — the pipeline can be stuck behind a
stale pin (`LC-3`) or a dedup/context mix-up, and the UI shows the same
`frames=N` counter with `records=0`.

### LC-6 — `Start` silently no-ops until the previous capture's threads are reaped  *(makes Stop/Start look broken)*

`CaptureController::stop` only sets the flag (`capture.rs:319-323`); `tick`
clears `self.stop` only after **both** threads have finished
(`capture.rs:326-338`); `start` returns immediately while `self.stop.is_some()`
(`capture.rs:233-237`). The producer can be up to a pcap timeout (1 s) per read
(`supervisor.rs:70-106`, `live.rs:130-202`), blocked in the blocking
`sink.send` when the 4096-slot channel is full (`live.rs:172`,
`capture.rs:245`), or inside the supervisor's **non-interruptible** backoff
sleep of up to 30 s (`supervisor.rs:35-43`, `96-103`). The consumer sees stop
only after a 250 ms quiet period or channel disconnect
(`capture.rs:369`, `442-447`). A user who clicks Stop then Start within that
window has **both** clicks do nothing for the location and the pipeline, then
concludes "Stop/Start doesn't help".

### LC-7 — `location_override` is a persisted city, not an override  *(design)*

The same field that the sidebar calls the location override (`app.rs:2324-2341`,
hint `"e.g. 4002 (Fort Sterling)"`) is auto-filled at launch and re-pinned at
every start (LC-2). There is no way for the user to say "no override, use the
decoded zone", and there is no way to tell whether the location shown is
**decoded**, **seeded from a previous run** or **pinned by the override**
(though `SessionState::location_is_seeded_only` / `location_is_pinned` exist,
`state.rs:69-78`, and are never surfaced).

### LC-8 — the arrival row set is only testable indirectly  *(observability)*

There is no log line naming the zone transitions, the location source
(decoded / seeded / pinned), the resolved city, or the snapshot counts for that
city. `per message` debug logging exists (`dispatch.rs:244`,
`deferring market orders`), but the partner's report could not be reproduced
from a log because the location decisions were never logged.

## Edge cases

Each must be handled explicitly, with a named log line and a test. If a phase
cannot solve it, it must detect and report it rather than hide it.

### L1 — Location identity

| # | Case | Required behaviour | Log (always) |
|---|---|---|---|
| L1.1 | Zone signal is a Brecilien hub/plaza/bank id (`5000`, `5001`, `5002`) | Fold into the same city as `5003` (`Brecilien`) everywhere: session attribution, `canonical_location`, `is_known_market_location`, the header `(market)` badge, the Live filter, Price checker, Best board | `info location_folded raw=5000 to=5003 city=Brecilien` |
| L1.2 | Row already written under the old zone id (`5000`, `0006`, `0007`, …) | Read-side folding (LC-1 fix) means it renders as the city immediately, without rewriting rows. A one-time `UPDATE` normalising the column is optional and only if measurement justifies it | `debug location_row_folded rows=N` |
| L1.3 | Two ids for one market (`0006` bank vs `0007` market) | Already folded by `CITY_IDS`; keep that behaviour and cover `5000/5001/5002/5003` the same way | — |
| L1.4 | A zone id we do not know (new zone, `4008` wild, an island) | Keep the raw id, do not invent a city; header shows `(no market)`; an unknown **numeric** id is still a valid session location for attribution (existing behaviour) | `debug location_unknown raw=...` |
| L1.5 | `apply_zone_location` receives `"<location>@<cluster>"` | Split on `@` exactly like `apply_cluster_zone`; the two paths must resolve the same inputs identically | `debug location_zone_parsed raw=... location=...` |
| L1.6 | The same input reaches both op 17 and op 372 | Both produce the same `location_id` (a test over the shared parser) | — |
| L1.7 | Zone signal is a non-city (wild / mists / challenge) | Clear an unpinned location so new-city orders buffer instead of being attributed to the previous city | `info location_cleared raw=... was=...` |
| L1.8 | Zone signal is a non-city while pinned | Pin survives (existing contract), but the pin's **source** is named in the header and diagnostics | — |
| L1.9 | A new city is decoded while the old city was pinned | The decoded city **wins** (existing `store_location` unpins), and the override string is cleared so a later Stop/Start does not re-pin the old city (LC-2) | `info location_pin_released decoded=... override=...` |

### L2 — Pinning, seeding and the override

| # | Case | Required behaviour | Log |
|---|---|---|---|
| L2.1 | Launch, then Start | Auto-fill from `meta.last_location` **never pins**. A seeded value is a *seed*, not an override: `location_is_seeded_only` stays true until a decoded message confirms it | `info location_seeded value=...` |
| L2.2 | Decoded city changes while running | The override string follows the decoded city (or is cleared when the user did not type one), so Stop/Start cannot resurrect an older city | `info location_follows_decoded from=... to=...` |
| L2.3 | Operator **types** an override (`4002`) | It pins, as documented, and **stays** pinned across decoded zones; the field is visually marked as pinned (`override: 4002 (pinned)`), and the user can clear it to return to decoded | `info location_pinned_by_user value=...` |
| L2.4 | Operator clears the override field | `pin_location` is released and the session falls back to the last decoded value / next zone signal (today setting `None` does nothing, `capture.rs:540-576`) | `info location_override_cleared` |
| L2.5 | Stop → Start with no override typed | Pins nothing; the new session seeds from the last decoded city and is free to follow zone changes | — |
| L2.6 | App restart mid-session | Same as L2.5: the restored location is a seed, never a pin | `info location_seeded source=meta` |
| L2.7 | `meta.last_location` is a non-market id (`5000`) | Fold to the city on read for display/seed (L1.1); keep or fold the stored value per L1.2 | — |
| L2.8 | Two writers (UI override edit + decoder) change the location in the same frame | The decoder's decoded city wins unless the operator typed a new override in that frame; no lost update, no flap in the header | `debug location_race winner=...` |

### L3 — Capture lifecycle across a city change

| # | Case | Required behaviour | Log |
|---|---|---|---|
| L3.1 | A cluster change arrives | Reset the per-connection decoder state: `PhotonParser` fragment cache, `Dispatcher` request contexts, the dedup set, and the pending queue's **attribution** (never re-label already-buffered rows to a new city) | `info session_reset reason=cluster_change dropped_fragments=N` |
| L3.2 | A new Photon challenge/peer id is seen (socket reset the Join-based detection cannot see) | Same reset as L3.1, keyed on the packet identity change (currently dropped at `ui/capture.rs:376` — the parser does not expose it) | `info session_reset reason=challenge_change` |
| L3.3 | Capture is running but writes nothing for N seconds while datagrams keep arriving | Surface it: `frames` rising with `records` flat and `store_failed` flat is a **stalled decoder**; show it in the capture bar and diagnostics, do not report "running fine" | `warn capture_stalled frames=N records=0 for_ms=...` |
| L3.4 | `Stop` then `Start` within the reap window | `Start` must **queue** the start (or refuse loudly) instead of silently returning; the UI shows `stopping…` until reaped and then starts | `info capture_start_queued` |
| L3.5 | Supervisor is in a backoff sleep | The sleep must be interruptible by the stop flag so `Stop` is not delayed up to 30 s | `debug capture_restart_sleep_interrupted` |
| L3.6 | The city change comes while the store is busy | The reset does not drop observations already produced; a `store_failed` batch is retried once rather than dropped silently (today it is lost, `capture.rs:425-434`) | `warn store_batch_retried rows=N` |
| L3.7 | The pending queue overflows (32 snapshots) after a long unknown-location stretch | The oldest is dropped **and counted**; the UI shows "deferred N" | `warn pending_overflow dropped=N` |
| L3.8 | A market snapshot is buffered while the location is unknown and the player then changes city | The buffered snapshot is attributed to the city it was **browsed in** if known, otherwise to the current session **only if** the zone has not changed since it was buffered; a cross-zone flush is refused and logged | `warn pending_flush_refused zone_changed old=... new=... rows=N` |
| L3.9 | Start capture on a DB locked by a sync pass | Retry open (exists, `open_capture_store`), and never leave the consumer with a `Some(Store)` that keeps failing — reopen on repeated errors | `warn capture_store_reopening errors=N` |

### L4 — Display and queries

| # | Case | Required behaviour | Log |
|---|---|---|---|
| L4.1 | The player is standing in Brecilien and opens Best price | Brecilien appears once, with a price; `5000`/`5002` never appear as a city | — |
| L4.2 | A row filed under `5000` must render as Brecilien | `canonical_location` folds `5000/5001/5002/5003`; `city_or_raw` prints `Brecilien` | — |
| L4.3 | The Live Location filter list | Lists **canonical** cities (one entry per city), never raw zone ids; the current session city is selectable in one click and highlighted | — |
| L4.4 | The header | Shows the **session** city, its source (`decoded` / `seeded` / `pinned`) and the `(market)` badge derived from the folded city | — |
| L4.5 | Price checker for an item with rows in Thetford and Brecilien | Both rows appear; neither disappears because a different partner pushed a narrower snapshot (Phase 1.5 additive slice) | — |
| L4.6 | Old rows under a now-folded id and new rows under `5003` for the same order | They share one canonical city and one additive slice; the newest `last_seen_at` wins per order, the row is not duplicated | — |
| L4.7 | The user filters Live to `Brecilien` then zones to Lymhurst | The filter is not silently dropped; the filter list is rebuilt from canonical cities so it never contains a stale raw id | `info location_filter_pruned` |
| L4.8 | `Refresh` / the 1 s cloud poll while data is unchanged | Never returns fewer rows than the previous read (the correction in `ae3a804` was to *not* treat a busy `change_versions` read as a version change — keep it; also assert that a failed read keeps the previous `orders`) | — |

### L5 — Data hygiene and the cloud

| # | Case | Required behaviour | Log |
|---|---|---|---|
| L5.1 | A row written under `5000` is pushed to the shared cloud | The push carries the same location as local; the partner's `canonical_location` folds it identically so it merges with a `5003` row on their side | — |
| L5.2 | Partner's `5000` row arrives and we already have `5003` | Both fold to Brecilien; the additive slice/upsert keeps the newest per order | — |
| L5.3 | A stale pin made rows land under the wrong city | Diagnostics/`status` can list rows whose `location_id` is a non-market zone id, so the damage is visible and countable | `warn rows_under_non_market_location id=... rows=N` |
| L5.4 | A zone id is folded on read; does the push trim/watermark change? | No: folding is display/attribution only; watermark semantics (CLOUD_SYNC_FIX_PLAN Phase 0/2) untouched | — |

## Phases

Each phase is independently shippable and lands with its tests. Ordering is such
that the **cheap, read-side** fix (Phase 0) immediately stops the `5000`
symptom and the pin bug ships right after, while the capture-reset work
(Phase 2) needs the extra parser signal.

### Phase 0 — Fold Brecilien (and every market's zone ids) on the read side (P0)

- **0.1** Add the Brecilien ids to both tables and to `known_market_id`:
  `CITY_IDS` (`market/locations.rs:16-38`), `known_market_id`
  (`albion/location.rs:80-107`), with `(5000, "Brecilien")`,
  `(5001, "Brecilien")`, `(5002, "Brecilien")`. Update the "table is the same"
  test (`location.rs:191-203`) to include the new ids so the two lists cannot
  drift again.
- **0.2** Make the Live/Price/Best read paths fold unknown **market-adjacent**
  ids through `canonical_location` (`market/locations.rs:81-83`) —
  `canonical_location` already falls back to the raw id for genuinely unknown
  ones, so this is a table change plus a test, not a new code path. Add
  `canonical_city(location_id) -> String` beside `city_or_raw` if the header
  wants the folded name while the row keeps the raw id.
- **0.3** Test the exact partner sequence without capture: insert rows under
  `"0007"`, `"5000"`, `"5002"`, `"5003"`; assert
  - `city_name("5000") == city_name("5003") == Some("Brecilien")`;
  - the Best board shows **one** Brecilien row and no `5000`;
  - `distinct_locations()` still returns raw ids (DB truth) but the UI's
    Location filter renders them as canonical cities (a mapping helper, e.g.
    `store::distinct_cities()` or UI-side fold — pick one and test it);
  - Price checker for one item with rows in `0007` and `5000` shows Thetford
    and Brecilien only.
  Tests: `brecilien_hub_bank_and_market_ids_fold_to_one_city`,
  `best_board_shows_one_brecilien_row_after_a_5000_capture`.
- **0.4** Document the Brecilien id block in `docs/PROTOCOL.md` §7 and the
  README location table (`README.md:522-534`).

### Phase 1 — Stop auto-pinning the seeded city; make the override honest (P0)

- **1.1** Remove the launch auto-fill from `app.rs:581-587`. A restored
  location is a **seed** (`seed_session` already does this,
  `capture.rs:506-524`); the override field starts empty unless the user typed
  one. `meta.last_location` no longer becomes a pin.
- **1.2** In `consume`, `initial_location_override` must only pin a value the
  user actually set this session (`capture.rs:483-502`). Give
  `CaptureController` an explicit `override_is_user_set: bool` so a programmatic
  seed can never be pinned.
- **1.3** When the decoder learns a different city than the override, either
  clear the override (default: the user did not type it) or keep it if the user
  typed it; write the new id back into the shared override so a later
  Stop/Start cannot resurrect an older city (LC-2, `app.rs:581-587`,
  `capture.rs:579-588`).
- **1.4** Surface the **source** of the current location (`decoded` / `seeded`
  / `pinned`) in the header and diagnostics, and make clearing the field
  release the pin (`state.rs:209-217` plus `capture.rs:529-577` handling
  `None`).
- **1.5** Fix `apply_zone_location` to split `"<location>@<cluster>"` like
  `apply_cluster_zone` (`state.rs:99-124`), sharing one parser
  (`location_from_cluster_param`, `state.rs:316-331`) and a test over both
  entry points (L1.5, L1.6).
- **1.6** Tests:
  - `a_seeded_location_is_never_pinned`
  - `a_decoded_city_replaces_a_stale_override_and_survives_a_restart`
  - `stop_start_does_not_reinstate_an_older_city`
  - `clearing_the_override_returns_to_the_decoded_city`
  - `zone_and_cluster_signals_resolve_the_same_location` (covers the `@` split)

### Phase 2 — Reset the decoder on a connection/cluster change (P0)

- **2.1** Add `PhotonParser::reset(&mut self)` that clears
  `pending_segments`/`segment_order` (and counts what it dropped), and expose
  the **packet identity** (`peer_id`, `challenge`) from `receive_packet`'s
  report so the consumer can detect a change without re-parsing
  (`parser.rs:49-57`, `89-138`). `Dispatcher` gains a `reset_for_connection`
  that clears request contexts + dedup + pending (distinct from the existing
  dead `reset_session`, which is removed or wired up — do not leave two).
- **2.2** Call the reset on a **cluster change** (a location-bearing op whose
  zone differs) and on a **challenge/peer-id change** (L3.1, L3.2) in
  `consume`. Resets must not drop already-produced observations or re-label
  buffered ones (L3.8).
- **2.3** Add the **stalled-decoder watchdog** (L3.3): in `consume`, if
  `datagrams`/`frames` advance but no observation has been written for e.g. 10 s,
  log `capture_stalled` once and set a `stalled` flag on `CaptureStatus` so the
  bar/diagnostics show it instead of a green "running".
- **2.4** Make `Start` queue instead of silently returning while the previous
  threads are reaping, and make the supervisor's backoff sleep interruptible
  (L3.4, L3.5;   `capture.rs:233-237`, `supervisor.rs:96-103`).
- **2.5** `Stop` then `Start` must always give a fresh parser/decoder session:
  extend the capture-level test to assert a costed reset happens and that no
  request context survives (reuse the `dispatch` unit tests for context
  pairing).
- **2.6** Tests:
  - `a_cluster_change_resets_decoder_contexts_and_dedup`
  - `a_new_challenge_resets_the_fragment_cache`
  - `a_stalled_decoder_is_reported_while_datagrams_keep_arriving`
  - `start_during_reap_queues_instead_of_silently_noop`

### Phase 3 — Make the "which city am I in" display unambiguous (P1)

- **3.1** Header: session city (canonical) + source (`decoded`/`seeded`/`pinned`)
  + the `(market)` badge from the folded id. `app.rs:1289-1305`.
- **3.2** Live Location filter: one entry per **canonical** city, the current
  session city first and highlighted; drop entries whose raw id folds to the
  same city (`app.rs:777-783`, `2244-2270`).
- **3.3** `distinct_locations` keeps returning raw ids (DB truth) — the UI folds
  them with `canonical_location`; add a small helper and a test so the same
  fold is not re-implemented three times (L4.3).
- **3.4** Log every location transition with its source and the resolved city
  (`location_changed from=... to=... source=decoded|seeded|pinned`) so the
  partner's sequence can be reconstructed from a log alone.
- **3.5** Add the "rows under a non-market zone id" count to diagnostics
  (L5.3).

### Phase 4 — Data hygiene and docs (P2, only if measurement justifies)

- **4.1** Measure on the partner's DB: rows under `5000`/`5002` vs `5003`. If
  there are many and the read-side fold is not enough for the **push/pull**
  (e.g. cloud rows must share one canonical id so additive slices merge), add a
  one-time idempotent migration normalising those ids; guarded and logged.
  Skip if the read-side fold makes cloud merging correct (L4.6, L5.1).
- **4.2** `docs/PROTOCOL.md` §7: Brecilien zone block, the `@`-split rule for
  op 17 vs op 41/372, and the location-source rule (decoded > seeded, pinned
  only by explicit user override).
- **4.3** `docs/DEVIATIONS.md`: why a folded id is display-only, why a seeded
  city is never pinned.
- **4.4** `README.md`: the location-override section must say the field pins
  only when the user types a city, and that leaving it empty follows the game
  zone.

## What "working" means (acceptance criteria)

Given one install on `asia`, capture running, standing in a city:

1. Standing in Thetford: header `Thetford (market)`; Best price has a Thetford
   row and no raw ids.
2. Travel to Brecilien: within one `persist_session` tick + one poll the header
   says `Brecilien (market)`; the first market snapshot is attributed to
   `5003`/Brecilien, **not** `5000`; Best price shows **one** Brecilien row.
3. Walk to the bank and back: no `5000` ever appears; Brecilien stays one row.
4. Travel to Lymhurst: capture keeps producing rows **without** Stop/Start or
   restart; rows are visible in Live as soon as the market is opened; the header
   flips to `Lymhurst (market)`.
5. Travel to Bridgewatch: same, and the first row is fresh immediately (not
   "after reopening the app").
6. `Stop capture` → `Start capture` is a clean restart: it does not re-pin a
   city from an earlier trip; it follows the zone learned next.
7. No raw zone id (`5000`, `5001`, `5002`, `0006`…) is rendered as a city in
   the Live filter, Price checker or Best board.
8. With the decoder wedged, the capture bar/diagnostics say so instead of
   reporting `frames=N` with `records=0` as healthy.
9. Local-only (`cloud.enabled = false`) is unchanged; no cloud behaviour
   regresses (the `CLOUD_SYNC_FIX_PLAN` invariants remain intact).
10. A record of the trip's location transitions exists in the log, so a
    recurrence can be diagnosed without the user's screen.

## Verification

Same gate CI runs (see `AGENTS.md`):

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p albion-rust-app -- --help
cargo clippy -p albion-rust-app --features ui --all-targets -- -D warnings
```

Plus, for the location tables: the two-list sync test
(`location.rs:191-203`) and the new Brecilien fold test must fail if either
table loses the `5000/5001/5002` ids.
