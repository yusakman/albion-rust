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
  `opChangeCluster`/`opClusterLocation` value whose `@`-head is not a numeric or
  special location id) invalidates the learned/seeded session location. The stale
  city is cleared and market orders are buffered until a city is learned again
  or the operator pins one, instead of being attributed to the last city. An
  operator-pinned location (location override) is exempt and survives zone changes.
- **Bank and city zone ids resolve to their city.** The session location signal
  reports whichever zone the character stands in, including city bank zones
  (`0006` Bank of Thetford, `1001`, `2003`, `3007`, `4001`, `3006` Bank of
  Caerleon) and city zones (`0000`, `1000`, `2000`, `3004`, `4000`), not just the
  market zone (`0007`, `1002`, `2004`, `3008`, `4002`). Market rows keep the raw
  id they were captured under (upload fidelity), but every display and
  aggregation goes through one canonical city table
  (`albion-rust-market/src/locations.rs`), so `0006` and `0007` fold into a single
  Thetford row instead of showing two rows for one market. Rows stored under
  `0006` before this fix are not rewritten: the fold happens at read time, so
  they merge with `0007` rows automatically.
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
- **One latest-orders slice.** `latest_orders*` all share one window function:
  `DENSE_RANK` partitioned by `(item, location, side, quality, enchantment)`
  — **not** by `source` and not by `server_id` — ordered by
  `last_seen_at DESC`, local before `cloud%` on a tie, then `observed_at DESC`.
  A local capture and a cloud row (see `docs/DEVIATIONS.md` "Shared cloud
  sync") for the same slice are the same slice, so the newest observation wins
  and the older cloud row is never shown beside a newer local capture. Live,
  Price Checker and the Best local leg all read through this rule.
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

## 9. Open questions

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
