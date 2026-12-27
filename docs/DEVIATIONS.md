# Albion Rust — Deviations from the Go client

Places where our behavior intentionally differs from the MIT
`ao-data/albiondata-client` reference, with the reason. Keep this list short;
every entry should be a deliberate trade-off, not a bug.

## Debug dump (M2 golden diff)

`albion-rust dump-packet` prints one canonical line per decoded message. The
Go client's `-debug` output is normalized to the same shape by
`scripts/go-debug-diff.sh` so the two can be diffed.

1. **Operation/event names are dropped.** Go prints `OperationRequest:
   [51]AuctionGetOffers - …` using its generated `OperationType`/`EventType`
   name tables. We do not port those tables yet (that is M3 dispatch work), so
   our canonical line is `OperationRequest: [51] - …`. The name is derivable
   from the code and carries no decoded data; the diff script strips it from
   the Go side. Tooling (`dump-packet --json`) keeps the numeric code.
2. **Return code is not on the response line.** Go emits a separate
   `OperationResponse: rc=N(Name) op=[…]` line only when `rc != 0`. We omit it
   from canonical output; return codes remain in `--json`. The diff script
   drops the Go line.
3. **Code parameter injection.** Go injects `params[253]` (operations) or
   `params[252]` (events) holding the message code, and that entry appears in
   the formatted params. We replicate this so the params match exactly.
4. **Dictionary ordering.** Go formats a decoded dictionary by iterating the
   `map`, whose order is randomized by the runtime. We preserve wire order and
   therefore may differ from Go on multi-entry dictionaries. Single-entry
   dictionaries (the common case) match.
5. **Custom types.** Go renders a custom type as a `map[string]interface{}`
   `{"type":…, "data":…}`, iterated in random order. We render a fixed
   `{type:… data:…}`. Custom params are not used by the market-data topics.
6. **Float and non-ASCII string rendering.** We use Rust's default formatting;
   Go uses `fmt.Sprint` / `%q`. Extremes (e.g. `1e+06` vs `1000000`) and
   non-ASCII escaping (`\u{e9}` vs `\u00e9`) may differ. Item/location/skill
   identifiers are ASCII, so this does not affect market payloads.
7. **Empty parameter table at end of message.** The Go reader returns zero
   params on clean EOF; we now match this (a fully empty remainder is treated
   as an empty table, while truncation mid-table is still an error).

## Market orders (M3)

The Go client's `onResponse` rewrites `params[253]` to `opAuctionGetOffers`
whenever `param 0` is a `[]string`, so every market response is processed as an
offer snapshot. We instead keep the received op code (`81` offers, `82` requests,
`83` buy) and only fall back to offers when the code is not one of these. The
order JSON still carries `AuctionType`, so the ingest payload is unaffected; this
only preserves the offers/requests distinction locally.

Go also assumes order JSON always includes `ItemTypeId`/`LocationId` as strings.
The 2026-12-22 capture shows these fields present as JSON `null`; we parse string
fields null-tolerantly and, where absent, fall back to the request context and
session location.

## Upload path (M4)

The ingest handshake itself is a faithful port; the surrounding plumbing differs
deliberately.

1. **Persistent queue instead of one goroutine per packet.** The Go client's
   `router.go` does `go op.Process(...)` per decoded message and uploads
   immediately. We decode -> enqueue into a crash-safe SQLite queue -> drain with
   a bounded-concurrency worker. This gives dedup, backoff, and no unbounded
   task growth; the wire behavior (`/pow` GET then form POST) is identical.
2. **CPU limiting via worker concurrency.** Go caps PoW CPU with a global
   `runtime.GOMAXPROCS(NumCPU/4)`; we cap in-flight uploads with a semaphore
   instead of touching the process-wide runtime.
3. **Retry with backoff.** Go's `uploadWithPow` logs a failure and drops the
   message. We reschedule failed jobs with exponential backoff up to
   `max_attempts`, then park them as `failed`.
4. **TLS backend.** Go uses `net/http` (platform TLS). We use `reqwest` with the
   `default-tls` (native-tls) backend — SChannel on Windows — chosen so the build
   needs no cmake/nasm (the rustls `aws-lc-rs` backend does).
5. **Identifier always sent.** Go only sends `identifier` on the HTTP-PoW path
   (which is the only public path we implement), so this is equivalent in
   practice.
6. **Hand-rolled mock ingest server.** Tests use a small in-process HTTP/1.1
   server over `tokio::net` (verifying the submitted solution) instead of adding
   `axum`/`wiremock` as dependencies; behavior under test is the same.
7. **Uploads are off by default.** The Go client uploads every observation as it
   is decoded. We default `upload.enabled = false` (and the library's
   `UploaderConfig::default` is likewise disabled), so nothing is sent to AODP
   unless it is explicitly enabled. The AODP maintainer has stated they do not
   need new POST clients; this build is personal-use first, with a planned UI
   toggle to opt in later. The `upload` CLI still enqueues locally and only
   contacts the network when enabled (an explicit `--endpoint` also opts in, for
   mock-server testing).

## Desktop view: AODP off by default

The Go client only talks to the AODP network endpoints it is built around. Our
desktop view is local-first and defaults both market tabs to local capture and
cloud-pulled rows; the AODP read API is an explicit per-panel toggle.

1. **Off by default in both panels.** The `Best price` and `Price checker` tabs
   each have a **Use AODP (live prices)** checkbox, default off. With it off
   they render local + shared-cloud rows only; with it on, the store's AODP
   cache is merged in (newer side per canonical city wins) and the *Fetch*
   button — disabled with an "auto" hint while the toggle is off — forces a
   cache-bypassing read.
2. **Auto-refresh always on.** Best price rebuilds when any board setting or
   the store's `data_version` changes, without a *Fetch* click; the 1.5 s
   interval is a rate limit only. Same-frame refreshes of Live, Price checker
   and Best price (the cloud-pull propagation work) are scheduled as a later
   phase.
3. **CLI unchanged.** `albion-rust best` keeps its `--source auto|aodp|local`
   default of `auto`, so the command line still matches the earlier behavior.

## Shared cloud sync

The Go client has no shared-cloud path; this build adds an opt-in one to share
aggregated market rows between two clients (see README "Shared cloud").

1. **Off by default.** `[cloud] enabled = false` and a blank password both
   block sync; nothing leaves the machine until the user ticks **Shared cloud**
   and enters the shared password (or sets `[cloud]` in `config.toml`).
2. **Password is the gate, never sent.** The client derives
   `device_key = sha256(password)` and the `cloud_*` RPCs compare it against
   `shared_devices.key_hash`; the raw password stays local and is redacted
   from `Debug` output and never logged.
3. **Pulled rows are namespaced, and a pull is an upsert, not an insert-ignore.**
   Rows fetched from the shared project are stored with
   `source = "cloud:<device>:<original>"` and the push query excludes
   `source LIKE 'cloud%'`, so the partner's rows round-trip once and are never
   echoed back. `insert_cloud_rows` is an upsert on
   `(server_id, snapshot_hash, order_id)`: a re-pulled row refreshes the existing
   row's `last_seen_at = MAX(...)` and keeps its first `observed_at` (`MIN(...)`),
   so a PC that already captured the slice still benefits from a partner's
   fresher observation. The existing row's `source` is never rewritten by a
   pull, histories/gold follow the same "refresh, do not duplicate" rule, and
   the result counts `inserted` and `updated` separately.
4. **Plain-thread worker.** Sync runs on its own thread (never the
   capture/decode thread and never the egui thread), woken by store writes and
   a 60 s backstop tick, with independent push/pull watermarks in the store's
   `meta` table per `(server, direction)` (`cloud_push_watermark:<server>`,
   `cloud_pull_watermark:<server>`, and the Phase 3 seq cursor
   `cloud_pull_seq_watermark:<server>`). Switching game servers never inherits
   the other server's cursor.
5. **Per-install device identity.** Two PCs sharing a password would otherwise
   derive the same `sha256(password)` and treat each other's rows as their own
   echo. Each install now generates a random `cloud_device_id` (`meta`, UUID v4)
   once and sends it as `p_device`; `p_key` remains the auth gate. A row is our
   own echo only when its `device` matches this install's id or the legacy
   password hash (so pre-upgrade rows and an old server keep working). The egress
   result is N-player fan-out: every player's capture is visible to all others.
6. **Slices resolve per order id, not per snapshot.** The Go client's market
   slice assumed one snapshot per `(item, city, side)`; with N players writing
   the shared cloud that would let any player's single-item query **erase** the
   other players' whole-market snapshot. `latest_orders*` instead ranks per
   `(item, location, side, quality, enchantment, order_id)` by
   `last_seen_at DESC` (local winning a tie), so a partner's rows are additive
   and only the newest observation of each order is shown. The explicit
   trade-off is bounded staleness: an order a later snapshot dropped is not
   removed immediately, it ages out at `DEFAULT_MAX_LOCAL_AGE` (24 h) on
   `last_seen_at`.
7. **Observability.** Every pass emits one log line: `info` when rows moved or a
   watermark advanced (trigger, device, server, push selected/stored/batches,
   push watermark before/after, pull returned/inserted/updated/own/dup/foreign,
   pull watermark before/after, duration) and `debug` when empty with the reason
   (`no local rows newer than push watermark X`, `pull returned 0`, or a pull
   that was all own-device/duplicate). Failures log at `error` with a classified
   kind (`network`/`auth`/`server`/`store-busy`/`other`) and the failing step
   (`open local store`, `push batch k/n`, `pull`, `insert pulled rows`). A push
   that the server stored nothing of is a failed push (`push_ack_zero`), a
   partial ack retries only the un-acked suffix, and the status line reports the
   acknowledged (`ack`) count rather than the selected count.
8. **Pending and freshness in the status line.** `Store::cloud_pending_counts`
   reports local rows newer than the push watermark, so "0 pushed" is
   distinguishable from "0 pending". The status line is rendered from the last
   persisted pass record (`meta.cloud_last_passes`, last 5) and shows pending
   rows (amber while non-zero), `last ack` and `last row` ages, and the tone is
   derived from rows moved rather than the pass returning `Open` (a 0/0 pass is
   at best neutral, never green). It escalates to red when a visit is stale
   (`STALE_SYNC`) or a push stays stalled for `STALL_WARN_PASSES` passes. A
   failed push never advances the watermark, so the pending rows retry.
9. **Pull cursor is server-assigned.** A monotonic `ingest_seq` cursor
   (`p_since_seq` / `next_seq`, pages of 500) replaces the `observed_at`
   watermark on upgraded servers, so a PC with a skewed clock cannot hide rows
   behind a future timestamp; a server without the seq cursor still works
   through the `observed_at` fallback.

## Distribution and installer

The Go client is built from source; this project ships a portable Windows zip
from a tagged release so a non-developer partner can run it.

1. **Portable zip, not an MSI/Inno installer.** The release uploads one
   `albion-rust-<version>-windows-x64.zip` containing `albion-rust.exe`,
   `albion-rust.ico`, and a plain `README.txt`. There is no install wizard,
   registry write, or uninstaller; extracting and deleting the folder is the
   whole lifecycle, and both the config (`%APPDATA%\albion-rust`) and the DB
   (`%LOCALAPPDATA%\albion-rust`) stay where they already live.
2. **No Npcap SDK on the user's machine.** CI downloads the Npcap SDK to link
   `wpcap.lib` and produces the `desktop` (self-capturing) binary. The user only
   installs the free Npcap *runtime* once for live capture. Without it the
   window still opens; pressing **Start capture** fails to open the pcap device
   and the capture supervisor retries with capped backoff (1 s doubling to
   30 s) until Stop, so the app never crashes on a missing runtime.
3. **Release workflow, manual dispatch allowed.** `.github/workflows/release.yml`
   runs on `v*` tags and on `workflow_dispatch` (artifact only, no Release).
   Tagged runs publish the zip plus its `.sha256` to GitHub Releases. `ci.yml`
   is unchanged and still requires no Npcap/SDK setup.

## Fixture corpus

`tests/fixtures/m2/*.pcap` are synthetic (built by
`cargo run --example gen_fixtures`) and their `*.debug.txt` goldens are
currently self-produced by our decoder. They lock decoder behavior as a
regression suite. Replace each golden with real Go `-debug` output via
`scripts/go-debug-diff.sh` once a recorded capture is available.

## Live capture on Windows

The Go client captures with `gopacket`/`libpcap`; we use the Rust `pcap` crate
2.5.0. On VBS/HVCI-enabled Windows 11 with Npcap 1.90, opening or reading a
capture faults with `0xc0000005` (WER faulting module `vertdll.dll`, the VSM
enclave runtime), regardless of adapter or promiscuous/immediate settings —
see README "Live capture on Windows". Enumeration (`devices`) works. This is a
`pcap`-crate <-> Npcap FFI issue, not a decoder or handler difference.

Workaround: capture with the built-in `pktmon` (see README "Live capture on
Windows") and decode the
resulting pcapng with `dump-packet`, which needs neither admin nor the `live`
feature. The live `capture`/`replay` sources stay as-is; revisit when the
`pcap` crate ships its runtime-loading Windows implementation.

## Freshness model (local store)

The Go client keeps only the first observation of an identical snapshot; we
keep dedup but track freshness separately.

- **`observed_orders.last_seen_at`** (schema 6). `observed_at` remains the
  capture time that first introduced the row; `last_seen_at` is the newest time
  the same row was seen again. `insert_observations` upserts on
  `(server_id, snapshot_hash, order_id)` and sets
  `last_seen_at = MAX(last_seen_at, excluded.last_seen_at)`, so replay is
  still idempotent in row count while a repeated listing advances freshness.
  Existing databases backfill `last_seen_at` from `observed_at` on upgrade.
  Any order write (new rows or an advanced `last_seen_at`) bumps
  `orders_revision`, which is what the desktop view polls for changes.
- **One latest-orders slice rule (additive, per order).** `latest_orders`,
  `latest_orders_scoped`, `latest_orders_for_item` and
  `latest_orders_filtered[_with_cloud]` all share one window function:
  `ROW_NUMBER` partitioned by
  `(item, location, side, quality, enchantment, order_id)` — **without**
  `source` or `server` — ordered by `last_seen_at DESC`, local before `cloud%`
  on a tie, then `observed_at DESC`. A cloud row and a local row for the same
  order compete for the newest observation; the other orders of the slice are
  untouched, so a partner's narrow snapshot adds rows instead of replacing the
  listing. Live, Price Checker and the Best local leg all read through this
  rule, and an order dropped by a later snapshot is shown with its age label
  instead of being hidden. `insert_observations` and `insert_cloud_rows` both
  upsert on `(server_id, snapshot_hash, order_id)`, so re-observation or a
  re-pull advances `last_seen_at` without adding a row (a pull that changes
  nothing is reported as a duplicate, not an update).
- **Freshness is the ultimate rule (2026-12-27, 0.3.2).** The newest
  observation of a `(item, canonical city, side)` scope always wins, in every
  tab and for every source (local capture, cloud pull, AODP), regardless of
  which player produced it. `local_quotes_detailed`, `price_check::aggregate`,
  `Quote::union`, `Quote::merge` and `analyze()` prefer the newest timestamp
  first and only fall back to the better price on an equal timestamp; a
  missing timestamp counts as oldest. **No age cutoff deletes a row**: an old
  row is rendered with its age label (`2d`) and flagged in diagnostics. The
  `max_local_age` field on `BoardQuery` is an opt-in window for callers that
  ask for one — the desktop view and the `best` CLI pass `Duration::ZERO`
  (keep everything). The stall watchdog only reports "no observation decoded
  for the window"; a repeated identical snapshot that only advances
  `last_seen_at` is healthy.
- **Shared age helper.** `albion_rust_market::freshness` /
  `age_bucket` / `short_age` produce the label (`5s`/`2m`/`3h`/`4d`) and the
  three-tier freshness bucket rendered by every tab (Live AGE, Price Checker
  AGE column, Best per-city freshness, `--orders` AGE).
- **Cross-tab freshness contract.** `freshness_report()` compares the newest
  `last_seen_at` per `(canonical city, item, side)` across the three tabs and
  returns typed `FreshnessDivergence`s (newest tab/timestamp, lagging tab,
  its timestamp, `lag_ms`). On divergence the newest timestamp wins (Live,
  Price Checker rows, Best board converge on it), a `warn!` logs
  `item`/`location`/`side`/`live_at`/`tab_at`/`lag_ms`, and the Price Checker
  and Best Price tabs show a persistent amber banner naming each lagging
  scope and its age delta until the next refresh clears it. The same summary
  is written as the `freshness:` line in **Copy diagnostics** (rendered by
  `albion_rust_core::logging::diagnostics`). A tab that has no row for a
  scope is not flagged — only a tab holding an older timestamp is.

## Location tracking across city changes (2026-12-27)

- **A folded zone id is display/attribution only.** Brecilien's hub (`5000`),
  plaza (`5001`), bank (`5002`) and market (`5003`) zones — like `0006`/`0007`
  for Thetford — are one city. Rows are stored under the raw id they were
  captured with (upload fidelity), and every read path folds them through one
  table (`albion_rust_market::locations::CITY_IDS` /
  `albion_rust_albion::canonical_location`); `canonical_id` names the market
  zone id to write when a single id is required. `albion-rust-albion`'s
  known-market list and the market crate's table are pinned together by a test
  so they cannot drift.
- **A seeded location is never pinned.** A city restored from
  `meta.last_location` on start is a seed: a decoded zone signal replaces it,
  and `Location override` pins only when the operator types a value. Clearing
  the field releases the pin so the decoded zone wins again. A decoded city
  releases a pin as well, and the persisted `last_location_source` records
  whether the shown city was decoded, seeded or pinned.
- **Both zone signals use one parser.** `opGetGameServerByCluster` (bare zone
  id) and `opChangeCluster`/`opClusterLocation` (`"<location>@<cluster>"`) accept
  the same forms, including the `@` split. The one deliberate exception is the
  recurring `opClusterLocation` cluster-metadata poll (`ADCSEASON_12@2026`): as
  a zone signal an unresolvable head clears the city, as this query it leaves a
  known city alone — it is a cluster list, not the zone the character stands in.
- **Connection state resets on a cluster or challenge change.** A zone signal
  that moves the session (or a Photon connection change the Join-based
  detection cannot see) clears the parser's partial fragment cache, the
  dispatcher's request contexts and its dedup set. Pending snapshots that
  predate the move are dropped, never re-labelled to the new city.
- **The Photon connection key is the challenge only.** The header `peerId` is
  per-direction (`0` on server→client datagrams, the negotiated id on the
  client's own), so it flips inside one connection while the challenge stays
  constant; the reconnect detector compares the challenge, and a packet with
  challenge `0` has no connection identity. Before this, each `peerId` flip
  reset the fragment cache and dedup set, and the 2026-12-27 session logged
  4,309 `session_reset reason=challenge_change` lines in ~3 minutes with 65
  fragments dropped and 7 market responses lost in `albion.pcapng`.
- **Start is queued while the previous threads reap**, instead of silently
  returning; the supervisor's restart backoff sleep polls the stop flag every
  100 ms so Stop is not delayed up to 30 s. A decoder that keeps receiving
  datagrams while storing no rows for 10 s is surfaced as a `capture_stalled`
  warning and a red capture-bar line (not a green "running").
