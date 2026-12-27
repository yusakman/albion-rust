# Albion Rust — Protocol Notes

Living source-of-truth for discovered protocol details. Update this file when
a fixture or capture teaches something new.

## 1. Transport

- Albion game traffic: UDP port 5056 (`udp port 5056`).
- Photon Protocol18 with Albion operation/event payloads.
- Photon layer: 12-byte header, 12-byte command headers, fragments,
  reliable/unreliable messages, varint-style types.

## 2. Servers

| Server | serverid | Ingest host | Read API host |
|---|---|---|---|
| Americas (West) | 1 | `pow.west.albion-online-data.com` | `west.albion-online-data.com` |
| Asia (East) | 2 | `pow.east.albion-online-data.com` | `east.albion-online-data.com` |
| Europe | 3 | `pow.europe.albion-online-data.com` | `europe.albion-online-data.com` |

Track A read API is schema-assumed identical across servers; verify by
diffing each server's `/api/v2/swagger_doc` before implementing Track A.

## 3. Ingest (Track B)

1. `GET {upload_host}/pow` -> `{ "wanted": "<bit string>", "key": "<hex>" }`.
2. Choose a 16 ASCII hex char nonce. Solve
   `SHA-256("aod^" + nonce + "^" + key)` and compare the lowercase hex digest
   prefix to `wanted`.
3. `POST {upload_host}/pow/{topic}` with `application/x-www-form-urlencoded`:
   `key`, `solution`, `serverid` (1/2/3), `natsmsg` (JSON string),
   `identifier` (UUID v4 per message). HTTP 200 = accepted.

Topics: `marketorders.ingest`, `markethistories.ingest`, `goldprices.ingest`,
`banditevent.ingest`, `festivities.ingest`.

Market orders response: `MarketOrders` is `[]string` at param 0, each element
is JSON that must be parsed. Empty `LocationId` in cities falls back to the
session location; locations with `@` come from the order itself. Only process
when the session location is valid.

## 4. Reference commits

Event/operation tables are pinned to `ao-data/albiondata-client` (MIT), at or
after `d4f97421035943414e1b8f08eaf9c0f9d348aef7` (2026-10-12 update).

## 5. Capture (M1)

- Datagrams are Ethernet/raw-IP/SLL frames containing IPv4 or IPv6 UDP; only
  UDP packets are surfaced. Port-bound filtering is the BPF filter's job
  (`udp port 5056`).
- Offline replay reads classic pcap and pcapng; capture timestamps are kept
  as UTC `SystemTime`; malformed/non-UDP packets are skipped and counted.
- Live capture uses the pcap/wpcap crate behind the optional `live` feature
  (on Windows this links `wpcap.lib`; on Linux/macOS it uses libpcap).

## 6. Photon / Protocol18 (M2)

`albion-rust-photon` ports the MIT `client/photon/{parser,deserializer}.go`
semantics. Constants: Photon header 12 bytes, command header 12 bytes,
fragment header 20 bytes.

Photon framing:
- Header: `peerId` (u16 BE at 0), flags (byte 2), commandCount (byte 3),
  timestamp (4) + challenge (u32 BE at 8).
- Flags: `0x01` = encrypted, `0xCC` = CRC enabled (4-byte big-endian CRC after
  the header, covering the whole packet with the CRC field zeroed). CRC uses
  the IEEE polynomial reflected (`0xEDB88320`), no final XOR.
- Command types: 4 disconnect, 6 send reliable, 7 send unreliable,
  8 send fragment. Unreliable carries a 4-byte prefix before the reliable body.
- A single UDP datagram may carry multiple Photon packets back-to-back; they are
  split by matching the shared `peerId`/`challenge` identity.

Fragmentation: `startSeq` (u32 BE), fragmentCount, fragmentNumber, totalLength,
fragmentOffset — each u32 BE, 20 bytes total. Reassembly is keyed by `startSeq`,
bounded to 64 pending segments (oldest evicted) and 8 MiB per reassembled
message; oversized or zero total length is rejected. Reliable-stream ordering is
preserved per stream/connection.

Protocol18 type tags: `0x00`/`0x08` null, `0x02` bool, `0x03` byte, `0x04`
short (i16 LE), `0x05` float32 LE, `0x06` float64 LE, `0x07` string
(compressed-varint length + UTF-8), `0x09`/`0x0A` compressed int/long (zig-zag
varint), `0x0B`/`0x0C` int1/int1-neg, `0x0D`/`0x0E` int2/int2-neg (u16 LE),
`0x0F`-`0x12` long1/long2 and negated, `0x13` custom (byte id + length + data),
`0x14`/`0x15` dictionary/hashtable, `0x17` object array (per-element type byte),
`0x18`-`0x1A` nested operation request/response/event, `0x1B`-`0x22` false/true
and zero singletons, `0x40` bare array (count + element type byte),
`0x40|elem` typed arrays, `>=0x80` slim custom (id in low 7 bits). Parameter
tables: compressed-varint count, then `(key u8, typeCode u8, value)*`.

`Message` kinds: request (op code), response (op code, return code i16 LE,
debug message, params), event (code), encrypted. A market response may carry a
string array in the debug-message slot, surfaced as `params[0]`.

Debug output: `albion-rust dump-packet <pcap>` replays a capture and prints one
canonical line per decoded message, collapsing long zero runs and long byte
arrays as the Go `debug_format.go` does:

- request:  `OperationRequest: [<code>] <params>`
- response: `OperationResponse: [<code>] <params>`
- event:    `EventDataType: [<code>] <params>`

`<params>` is Go-faithful and includes the injected code param (key `253` for
operations, `252` for events). The message prints after `dump-packet` are the
canonical lines; `--json` carries the structured records.

Golden diff: `dump-packet <pcap> --check <golden.debug.txt>` compares canonical
lines (blank lines and `#` comments are ignored) and exits non-zero on drift.
`--canonical` prints only the message lines for piping. The fixture corpus
lives in `tests/fixtures/m2/<name>.pcap` + `<name>.debug.txt` (see
`cargo run --example gen_fixtures`). `scripts/go-debug-diff.sh <pcap>
[golden]` runs the Go client `-debug`, normalizes its logrus output to the same
shape, and diffs or rewrites the golden. Differences from the Go dump are
documented in `docs/DEVIATIONS.md`.

## 7. Real-capture findings (2026-12-22)

First real capture (Windows `pktmon`, `udp port 5056` during a marketplace
session): 11,268 / 11,298 frames decoded, `failed_frames=30`, 0 encrypted.

- Photon `OperationRequest`/`OperationResponse`/`EventData` all carry the
  constant Photon code `1`. The **Albion** id is the injected param: **`253`**
  for operations, **`252`** for events. Dispatch keys on those, not on the
  bracketed `[1]`.
- Operation codes seen: **`82` = market orders** (below); **`41` = `opChangeCluster`**
  (zone change; the response's `param 0` is the new location id, e.g. `"4002"`,
  `"0000"`, or `"@ISLAND@<uuid>"`) — this is the primary mid-session location
  signal in addition to `opJoin`; `22` = `opMove` (position only, no location id);
  `372` = cluster/location query (`param 0` = `"<location>@<cluster>"`, e.g.
  `ADCSEASON_12@2026`); `300` = client hardware info; `44` = client log; `515` =
  journal ids; `81`/`89`/`90`/`95`/`96` = item/id queries and stats; `250` = gold
  market average info (below).
- **Market orders**: op `82` response `param 0` is `[]string`; each element is a
  JSON order object:
  `{"Id","UnitPriceSilver","DistanceFee","TotalPriceSilver","Amount","Tier","IsFinished","AuctionType":"request"|"offer","HasBuyerFetched","HasSellerFetched","SellerCharacterId","SellerName","BuyerCharacterId","BuyerName","ItemTypeId","ItemGroupTypeId","EnchantmentLevel","QualityLevel","Expires","ReferenceId","LocationId",...}`.
  `ItemTypeId`/`LocationId`/`QualityLevel`/`EnchantmentLevel` may be **absent or
  JSON `null`** (values depend on the game build), so all such fields must be
  parsed null-tolerantly; item identity then comes from the order when present or
  from the matching request context.
- **Session location invalidation**: a zone/cluster signal that does not resolve
  to a city market location (wild, mists, or an unknown cluster — e.g. a
  `opChangeCluster`/`opGetGameServerByCluster` value whose `@`-head is not a
  numeric or special location id) invalidates the learned/seeded session
  location. The stale city is cleared and market orders are buffered until a
  city is learned again or the operator pins one, instead of being attributed to
  the last city. An operator-pinned location (location override) is exempt and
  survives zone changes.
- **`opClusterLocation` (372) is a cluster-metadata query, not a zone report**:
  the client polls it continuously while standing in a city (e.g.
  `"ADCSEASON_12@2026"`, a season/cluster id that never resolves to a zone). Its
  unresolvable value must **not** clear a city learned from a real zone signal,
  or every city market snapshot (which ships `LocationId:null`) is dropped as
  "no location" until a fresh `opChangeCluster` arrives. A value whose `@`-head
  *does* resolve (e.g. `"5003@2026"`) still updates the session location through
  the shared parser.
- **Bank and city zone ids resolve to their city.** The session location signal
  reports whichever zone the character stands in, including city bank zones
  (`0006` Bank of Thetford, `1001`, `2003`, `3007`, `4001`, `3006` Bank of
  Caerleon) and city zones (`0000`, `1000`, `2000`, `3004`, `4000`), not just the
  market zone (`0007`, `1002`, `2004`, `3008`, `4002`). Brecilien's zone block is
  `5000` (city hub), `5001` (plaza), `5002` (bank) and `5003` (Brecilien Market):
  all four fold to `Brecilien`, and `5003` is the canonical market id written
  when a city has to be written under one id. Market rows keep the raw id they
  were captured under (upload fidelity), but every display and aggregation goes
  through one canonical city table (`albion-rust-market/src/locations.rs`), so
  `0006` and `0007` fold into a single Thetford row instead of showing two rows
  for one market. Rows stored under `0006` (or `5000`/`5002`) before this fix
  are not rewritten: the fold happens at read time, so they merge with `0007` /
  `5003` rows automatically.
- **Zone parsing is shared**: `opGetGameServerByCluster` (bare zone id at
  `param 0`) and `opChangeCluster`/`opClusterLocation` (`"<location>@<cluster>"`)
  both go through the same parser, so the `@` head is split identically on every
  path (an unresolvable head invalidates the session location as above).
- **Location source**: the session location is *decoded* from the game zone
  signals, *seeded* from the store's `last_location` on start (a seed is never
  pinned and a decoded signal may replace it), or *pinned* only by an explicit
  operator override. A decoded city releases a pin.
- **Decoder reset is keyed on the canonical city, not the raw zone id**: the
  request contexts and the dedup set are cleared only when the session moves to
  a different **city** (e.g. `0007` Thetford -> `5003` Brecilien). A bounce
  between a city's zone ids (`0007` market -> `0006` bank -> `0007`, or
  `5000`-`5003`) is the same market session and keeps the request contexts
  (quality/enchantment fallback), the dedup set and the buffered pending queue,
  so a market open that straddles the transition is not lost. A Photon
  challenge change (socket re-established after a zone change) clears the
  fragment cache and dedup set but **keeps** the request contexts: they are
  keyed by the auction `message_id` and stay valid across a reconnect.
- **The Photon connection key is the challenge, not the header `peerId`.** The
  header `peerId` is per-direction: the client's datagrams carry the negotiated
  peer id (e.g. `9555`, `20324`) while the server's carry `0`. The two
  directions interleave inside one connection, so the `peerId` flips on every
  direction change while the `challenge` (header offset 8) stays constant for
  the life of the socket. Comparing the whole `(peerId, challenge)` identity
  reads each flip as a reconnect and resets the fragment cache and dedup set
  hundreds of times a minute (a 2026-12-27 session logged 4,309 resets). A
  packet with challenge `0` has no connection identity.
- Market-order responses appear on op `81` (offers), `82` (requests), and `83`
  (buy offer); all carry the order array at `param 0`. Which array arrives is not
  guaranteed by op code, so treat any response with a `[]string` at `param 0` as
  a market-order response.
- Auction requests (`param 255` message id) are cached and matched to the
  response; quality/enchantment fall back to the request context.
- Auction requests/responses carry a `255` message id (`AuctionGet*` /
  `AuctionGetItemAverageStats` pairing).
- **Price history** (`markethistories.ingest`) is op **`95`**
  (`AuctionGetItemAverageStats`). Request `param`s: `1` = item id (ids 129..256
  arrive as negative bytes; add 256), `2` = quality, `3` = timescale; a `255`
  message id pairs it with the response. Response `param`s are three parallel
  arrays: `0` = item amounts (`[]i32` or a small-value `[]byte`), `1` = silver
  amounts, `2` = timestamps (ticks). Each response bucket becomes one
  `MarketHistories` entry (`ItemAmount`/`SilverAmount`/`Timestamp`); short arrays
  are truncated to the common length. Op `96` returns a single average instead.
- `pktmon` logs each packet at multiple stack layers, so decoded lines repeat
  ~6x; dedup or use `pktmon --comp <id>`.
- **Gold prices** (`goldprices.ingest`) come from the `opGoldMarketGetAverageInfo`
  **operation** (op `250`, request/response), not an event. The response carries
  two parallel arrays `{0: prices, 1: timestamps}` (ticks), matching the MIT
  client's `operationGoldMarketGetAverageInfoResponse` (`{Prices, Timestamps}`
  payload). Confirmed present in the 2026-12-22 capture (op `250`, 6
  request/response snapshots). The request only primes the query; no location or
  message-id pairing is required.

### Freshness and the source collision rule (schema 6)

Market order responses are snapshots: the same listing reappears in every
subsequent capture of that market. The store therefore separates **capture
time** from **freshness**:

- **`observed_at`** is when a row was first captured and is never rewritten.
- **`last_seen_at`** is the newest time that same row was seen again. It is
  backfilled from `observed_at` on upgrade, and `insert_observations` upserts
  on `(server_id, snapshot_hash, order_id)` with
  `last_seen_at = MAX(last_seen_at, excluded.last_seen_at)`. Replaying the same
  snapshot is idempotent in row count but advances freshness; any write that
  touches an order row bumps `orders_revision`, which is what the view polls.
- **Additive latest-orders slice.** `latest_orders*` all share one window
  function: `ROW_NUMBER` partitioned by `(item, location, side, quality,
  enchantment, order_id)` — **not** by `source` and not by `server_id` —
  ordered by `last_seen_at DESC`, local before `cloud%` on a tie, then
  `observed_at DESC`; only the rank 1 row per order survives. A local capture
  and a cloud row (see `docs/DEVIATIONS.md` "Shared cloud sync") for the same
  order compete for the newest `last_seen_at`, so the newer observation wins
  per order while a narrow snapshot from a partner **adds** its rows instead of
  replacing the slice. Live, Price Checker and the Best local leg all read
  through this rule.
- **Freshness is the ultimate rule.** For every `(item, canonical city, side)`
  scope, the observation with the newest timestamp wins — in every tab (Live,
  Price Checker, Best board, favorites) and for every source (local capture,
  cloud pull, AODP), regardless of which player produced it:

  - `local_quotes_detailed`, `price_check::aggregate`, `Quote::union`,
    `Quote::merge` and `analyze()` pick the newest observation first; an older
    row never outranks a newer one however cheap it is. Only an equal timestamp
    falls back to the better price (cheaper ask / higher bid), and a missing
    timestamp counts as oldest.
  - **No age cutoff drops a row.** An old row is shown with its age label
    (`2d`) and reported in diagnostics; it is never deleted from a board or a
    tab. `BoardQuery::max_local_age` is an opt-in window for callers that ask
    for one; the desktop view and the `best` CLI pass `Duration::ZERO`.
  - A repeated identical snapshot advances `last_seen_at` without creating a
    new row and is healthy — the capture watchdog treats only "no observation
    decoded" as stalled.
- **Cross-tab contract.** `albion_rust_market::freshness_report()` compares
  the newest `last_seen_at` per `(canonical city, item, side)` across Live,
  Price Checker and the Best board; on divergence the newest timestamp wins,
  a `warn!` logs `item`/`location`/`side`/`live_at`/`tab_at`/`lag_ms`, and the
  Price Checker / Best Price tabs show a persistent amber banner naming the
  lagging scope and its age delta until the next refresh.

Capture's `LocationId:null` attribution (session location) is unchanged; this
rule only decides which stored row a slice resolves to after attribution.

## 8. Upload queue and PoW (M4)

`albion-rust-upload` ports the MIT `client/uploader_http_pow.go` handshake.

- **Challenge bit basis.** `solvePow` does **not** read bits of the raw SHA-256
  digest. It renders the digest as 64 lowercase hex characters and walks the
  **ASCII bytes** of that string, MSB first, comparing the first `len(wanted)`
  bits to `wanted`. Our `pow::ascii_bits`/`pow::matches_wanted` replicate this
  exactly (e.g. `'0'` = `0x30` = `00110000`). Getting this wrong makes every
  solution fail server-side.
- **Nonce.** 16 random bytes rendered as 32 lowercase hex characters (Go's
  `randomHex(16)`), hashed as `SHA-256("aod^" + nonce + "^" + key)`. Tests use a
  deterministic counter nonce.
- **Queue.** Persistent SQLite (`upload_queue`, `upload_log`) in the same
  database file as observations but on its own connection, so a slow upload
  never blocks capture or local reads. Dedup is a UNIQUE index over
  `SHA-256(topic + 0x1f + serverid + 0x1f + natsmsg)`, so the same snapshot is
  never submitted twice — including across restarts.
- **Crash safety.** `inflight` rows are returned to `pending` on startup
  (`Queue::recover`); a job claimed-but-not-completed when the process dies is
  retried rather than lost.
- **Worker.** Bounded-concurrency (semaphore) drain: claim due jobs, fetch a
  fresh challenge per POST, solve, submit. Failures reschedule with exponential
  backoff (`base << attempts`, capped) up to `max_attempts`, then park as
  `failed`. `RunSummary` reports accepted/retried/failed/skipped.

CLI: `albion-rust upload <pcap> [--endpoint URL] [--server east] [--db PATH]
[--dry-run] [--json PATH]`. `--dry-run` decodes and enqueues without touching the
network; `--endpoint` targets a mock server (integration tests use it).

## 9. Shared-cloud RPC contract (`cloud_ingest` / `cloud_pull`)

`albion-rust-cloud` talks to two Supabase PostgREST RPCs with `sha256(password)`
as `p_key` (the gate). The RPC bodies live outside this repo; the contract the
client expects:

- **`cloud_ingest`** takes `{ p_key, p_device, p_rows }` and returns
  `{"ok":true,"orders":N,"histories":N,"gold":N}` — the number of rows it
  actually stored per table. `ok:false` is a failed push. An older server that
  returns only `{"ok":true}` is tolerated: the client advances optimistically
  and marks the outcome **unverified** (`push_ack_unknown`), never verified.
- **`cloud_pull`** takes `{ p_key, p_device, p_server, p_since, p_since_seq,
  p_limit }` and returns `{ orders, histories, gold, next_seq }`. A Phase 3
  server pages by the monotonic `ingest_seq` (`p_since_seq` → rows with
  `ingest_seq > p_since_seq`, at most `p_limit` rows) and returns `next_seq`.
  `p_since` (the legacy `observed_at` cursor) is still sent for servers that
  predate seq paging; such a server ignores `p_since_seq`/`p_limit` and omits
  `next_seq`, and the client falls back to one `observed_at > p_since` response.
  Missing tables decode as empty. Each row carries the `device` stamped at
  ingest.
- **Device identity (Phase 1).** `p_key` (`sha256(password)`) stays the
  gate/auth key. A separate per-install random `cloud_device_id` (UUID v4,
  `meta` row `cloud_device_id`, generated once on first pass, marked by
  `cloud_device_id_seeded = 1`) is sent as `p_device` on every ingest and pull;
  the server stamps it into each row's `device` column. A pull filters a row as
  our own echo when its `device` equals this install's id **or** the password
  hash (the pre-Phase-1 stamp, so legacy rows and an old server keep working;
  the sync worker logs each filtered echo as `pull_own_device_rows`).
- **Server-side `device` stamp.** An upgraded `cloud_ingest` must use `p_device`
  for `device` (not `p_key`); `cloud_pull` returns the stored `device`. A
  pre-Phase-1 server that ignores `p_device` and stamps `p_key` still works:
  every row is then the hash-shaped own-device, which the echo filter handles.
- **Additive slices (Phase 1.5 / RC-9).** `latest_orders*` resolves one row per
  `(item, location, side, quality, enchantment, order_id)` — the newest
  `last_seen_at`, local winning a tie — instead of one snapshot per slice. A
  partner's narrow single-item query therefore **adds** to the city listing
  rather than replacing it, and two players capturing the same market at
  nearly the same time both contribute. An order a later snapshot dropped is
  not removed; it stays with its age label until a newer observation for that
  scope supersedes it (freshness is the rule — see §7 "Freshness is the
  ultimate rule"). `local_quotes_detailed` only applies a cutoff when a caller
  explicitly passes one; the desktop passes `Duration::ZERO`. The additive
  query is a range scan on `ix_observed_orders_slice_rank` (schema 7), not a
  whole-table scan.
- **Watermarks** live in local `meta` per `(server, direction)`:
  `cloud_push_watermark:<server>` and `cloud_pull_watermark:<server>`. The
  legacy unsuffixed keys are read once as the seed for the active server and
  rewritten; switching servers never inherits the old cursor.
- **Push watermark** advances only over rows the server acknowledged
  (`stored > 0`). A zero ack is a failed push; a partial ack advances only past
  the stored prefix. Same-timestamp rows split by a batch boundary are carried
  in `cloud_push_watermark:<server>:tie` and re-sent, so a snapshot never loses
  its tail behind the exclusive `>` cursor.
- **Pull watermark** advances only over rows the pull accepted; rows dropped as
  our own echo advance only when the whole pull was ours, and duplicate-only
  pulls never advance (the next pass re-reports them). Rows for another game
  server are skipped and counted (`pull_rows_foreign_server`), not inserted.
- **Monotonic pull cursor (Phase 3 / 3.2).** When the server returns `next_seq`,
  the client advances `meta.cloud_pull_seq_watermark:<server>` to it after each
  page's rows are inserted/upserted, and uses that as the next `p_since_seq`.
  Because `ingest_seq` is server-assigned, a row whose `observed_at` is behind
  the client's clock (RC-6 / E4.11) still arrives, and a replay of an
  already-delivered page does not re-deliver its rows. The legacy
  `cloud_pull_watermark:<server>` (`observed_at`) is untouched in seq mode so a
  server that predates `p_since_seq` can still use it.
- **Pagination (Phase 3.4 / E4.6).** The pull requests `p_limit =
  CLOUD_PULL_PAGE` (500) rows per page and loops until a page is short
  (`rows < p_limit`) or the server repeats the same `next_seq` twice
  (`pull_page_stalled`, `warn`, loop stops; the cursor stays put for the next
  pass). Each page is inserted in its own transaction, so memory is bounded by
  one page and capture is not blocked while a large pull streams in
  (`pull_page rows=… next_seq=…` logged per page).
- **Pull is an upsert (Phase 2 / RC-5).** A pulled order that matches the unique
  `(server_id, snapshot_hash, order_id)` index refreshes the existing row:
  `last_seen_at = MAX(...)` and `observed_at = MIN(...)` (first-seen capture
  time is kept, freshness moves). The existing row's `source` is never
  rewritten, so a local capture stays `offers` and a pulled copy stays
  `cloud:<device>:<orig>` (excluded from future pushes). Histories refresh
  `observed_at = MAX(...)`; gold refreshes `observed_at = MAX(...)` and takes
  the price of the newer observation. A pull that only refreshes existing rows
  reports them as `updated`, counted separately from `inserted`.
- **Pass record and `cloud status` (Phase 4).** The worker persists the last
  five pass summaries as one bounded JSON value in `meta.cloud_last_passes`
  (`<= 2 KB`); the status line, **Copy diagnostics** and
  `albion-rust cloud status --last-passes` read that record and never re-run a
  query per frame. The per-pass log line carries trigger/server/device,
  push selected/stored/batches, pull returned/inserted/updated/own/dup/foreign,
  both watermarks before/after and the duration; an empty pass logs at `debug`
  with its exact reason.
- **Local-only invariant (Phase 5.5).** With `[cloud] enabled = false` (or a
  blank password) no cloud transport is built, no sync pass runs, no
  `cloud_device_id` or watermark `meta` key is written, and no network call is
  made.

Phases 0–5 of `docs/CLOUD_SYNC_FIX_PLAN_2026-12-26.md` are landed; a server
that still only understands the legacy `p_since` / no-count `cloud_ingest`
contract keeps working through the fallback paths above.

## 10. Open questions

- Exact per-server swagger differences for Track A.
- Fixture corpus: a real Windows capture (`pktmon` -> pcapng) now decodes
  cleanly; still need a sanitized fixture committed and a Go-produced `-debug`
  golden for it.
- Bandit (`RedZoneWorldMapEvent` -> `banditevent.ingest` `{EventTime, Phase}`)
  and festivities (`FestivitiesUpdate` -> `festivities.ingest`
  `{Events:[{Kind,Category,UniqueName,StartTime,EndTime}]}`) are **not yet
  implemented**: neither the event code nor the parameter layout is present in
  the 2026-12-22 capture. Pin both from a capture (e.g. a red-zone bandit event
  and the festivities calendar) before adding handlers.
