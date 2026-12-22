# Albion Rust — Live Capture Fix Summary (2026-12-23, 6th fix)

## Symptom

Desktop app showed `packets 2195 · frames 266 · failed 0 · encrypted 0 ·
market updates 0` with the location set to Thetford (4008): traffic was being
captured but **no market orders ever appeared**, and clicking the city buttons
changed nothing.

## Real root cause (this time it was a decode/capture bug)

**Inbound (server -> client) UDP packets were being discarded by the link-layer
sniffer.** The live capture only ever saw the *outbound* datagrams:

```
sport=63314 dport=5056   (client -> server)   <-- everything we saw
sport=5056  dport=55265  (server -> client)   <-- never seen, dropped
```

Offline replay of `albion.pcapng` had both directions (41922 datagrams, 927
responses), which is why every offline test and replay passed while live stayed
empty. The market **requests** (`opAuctionGetOffers` 81, `opAuctionGetRequests`
82, `opAuctionGetItemAverageStats` 95) decoded fine, but the **responses** that
carry the order arrays were never parsed — so the dispatcher never emitted an
observation.

The packets themselves *were* delivered to the capture handle; `extract.rs`
rejected them. A real failing packet begins:

```
6cf6da7d77dd 082fe99e0b19 8100 0000 0800 4588 0062 6c8b 0000 73 11 ...
                      ^^^^ ^^^^ ^^^^ ^^^^  ^^^^ (VLAN ID)   ^^^ EtherType IPv4
                      TPID 0x8100 (802.1Q VLAN tag)
```

The Wi-Fi/ISP frames carry an **802.1Q VLAN tag**. The old `link_kind()`
heuristic only knew about bare Ethernet EtherTypes (`0x0800`/`0x86DD`), so it
read the VLAN TPID `0x8100` as the EtherType, missed, then fell through to a
"first nibble" guess: the destination MAC's first byte `0x6c` >> 4 = `6` ->
**RawIp / IPv6** -> `etherparse` failed with `LenError { Ipv6Packet,
required_len: 30725 }` and the datagram was counted as "skipped".

## Fixes

### 1. VLAN-aware link-layer extraction (`crates/albion-rust-capture/src/extract.rs`)

- `link_kind` now recognises the 802.1Q (`0x8100`) and 802.1ad (`0x88A8`)
  EtherTypes as Ethernet, and `slice_packet` tries the detected layout first
  then falls back through Ethernet / raw IP / Linux SLL until it finds a **UDP**
  packet, so a wrong guess can no longer drop a datagram.
- `etherparse`'s `SlicedPacket::from_ethernet` already parses VLAN tags, so no
  new dependency was added.
- Added unit tests `extracts_plain_ethernet_udp` and
  `extracts_vlan_tagged_ethernet_udp` (the latter built from the real captured
  header shape).

### 2. Automatic location attribution (`crates/albion-rust-albion/src/dispatch.rs`)

The second half of the problem: city market orders ship `LocationId: null` and
the session location is only learned from `opJoin` / `opChangeCluster` /
`opGetGameServerByCluster` / `opClusterLocation`, none of which arrive if
capture starts mid-session. Those orders were **dropped** ("no order resolved to
a location"), so the user had to click through the city buttons for each city.

The dispatcher now **defers** location-less market snapshots (up to
`MAX_PENDING_SNAPSHOTS = 32`) and **emits them the moment a location becomes
known** — a zone change, a `Join`, or the operator's city override — via
`flush_pending()` / `pin_location()`. The live consumer persists the flushed
observations and bumps the UI generation counter, so the table fills in
automatically. No city button is required when the location is already known
(seeded from `last_location`) or once a zone change is seen.

### 3. Restart hardening (`crates/albion-rust-ui/src/capture.rs`)

- `CaptureController::start()` now calls `tick()` first so a just-stopped
  session is reaped before spawning new threads.
- `CaptureOptions` gained an explicit `promiscuous` field (default `true`)
  instead of hard-coding it in `open()`.

### 4. No change to — and no blame on — the location override

The `location_override` / city buttons were working the whole time; the previous
fix summary's diagnosis ("orders are dropped because the location is unknown")
was correct only for the *second* half of the problem. The primary reason zero
rows appeared was that **no market response was ever decoded** because its
inbound datagrams were rejected at the link layer.

## Verification

```
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo clippy -p albion-rust-app --features desktop --all-targets -- -D warnings
cargo test --workspace          # all suites pass, incl. 2 new VLAN tests
cargo build --release -p albion-rust-app --features desktop
```

Live end-to-end check (release build, running `albion-rust ui` as the Desktop
shortcut does): Start capture, open the T4_SOUL market in Thetford ->

```
session: server=east location=4008 valid_location=true
store:   orders=346 histories=75 gold=0
orders --item T4_SOUL: 4008 T4_SOUL ql=1 en=0 10000 9990 request ...
```

Both directions of the UDP 5056 flow now decode:
`sport=5056 dport=55265` (server -> client) and `sport=55265 dport=5056`.

## Follow-up: the Best tab ignored the captured Thetford prices

After the capture worked, the **Best** tab still showed only AODP data for
Thetford. Root cause: **wrong city ids**.

The official AODP/game location ids are:

| City | Market zone (= AODP id) | City zone |
| --- | --- | --- |
| Thetford | `0007` | `0000` |
| Fort Sterling | `4002` | `4000` |
| Lymhurst | `1002` | `1000` |
| Bridgewatch | `2004` | `2000` |
| Martlock | `3008` | `3004` |
| Caerleon | `3005` | — |

The shipped quick-set buttons used `4008` for Thetford and had Lymhurst,
Bridgewatch and Martlock swapped (3005/3008/2004). `4008` is not a location at
all, so every row captured under that override was stored with
`location_id = "4008"`, and `local_quotes` keyed it as city `"4008"` — which
never merged with AODP's `"Thetford"` row, so the Best tab appeared to show
AODP-only data.

Fixes:

- `crates/albion-rust-ui/src/app.rs` — corrected the quick-set city ids.
- `crates/albion-rust-market/src/locations.rs` — added the *city* zone ids
  (`0000`/`1000`/`2000`/`3004`/`4000`) so both the city and the market zone ids
  resolve to the same city name, plus a test.
- `crates/albion-rust-store/src/lib.rs` — new `relabel_location(from, to)` to
  repair rows captured under a wrong pin, plus a test.
- Repaired the local DB: `last_location` `4008` -> `0007`, and the 441 existing
  rows relabelled `4008` -> `0007`.

Before/after on the live DB:

```
# before: local_quotes keyed the rows as "4008" -> no merge with AODP
best --item T4_SOUL --source local   ->  (no rows)

# after
best --item T4_SOUL --source local
Buy order low = Thetford 76 (place 77)
Buy now       = Thetford 124
City | Sell | Buy | Updated
Thetford | 124 | 76 | 13m
```

which matches the in-game Thetford market (sell 124, buy order 76).

## Files changed

- `crates/albion-rust-capture/src/extract.rs` — VLAN-aware link detection +
  fallback slicing + 2 new tests
- `crates/albion-rust-capture/src/live.rs` — `CaptureOptions::promiscuous`
- `crates/albion-rust-albion/src/dispatch.rs` — deferred market orders +
  `flush_pending` / `pin_location` + tests
- `crates/albion-rust-ui/src/capture.rs` — flush deferred orders on location
  override, `tick()` before `start()`, `tracing` dependency for diagnostics
- `crates/albion-rust-ui/Cargo.toml` — `tracing` optional dep wired into `live`
- `crates/albion-rust-ui/src/app.rs` — corrected quick-set city ids
- `crates/albion-rust-market/src/locations.rs` — city + market zone ids map to
  the same city name
- `crates/albion-rust-store/src/lib.rs` — `relabel_location` repair helper
- `docs/TEST_PLAN_M6.md` — corrected the city ids in the Issue #5 write-up
