# Albion Rust — Agent Conventions

## Scope

Local-first Albion Online market data client in Rust. Passive UDP 5056 capture
only: no memory reads/writes, no injection, no game traffic modification, no
automation. Track B (capture -> decode -> upload -> local view) comes before
Track A (read API).

## Workspace

- `crates/albion-rust-core` — config, paths, errors, clock, logging, shared IDs
- `crates/albion-rust-capture` — pcap live source + offline replay
- `crates/albion-rust-photon` — Photon framing + Protocol18
- `crates/albion-rust-albion` — dispatch, handlers, session state
- `crates/albion-rust-store` — SQLite schema + queries
- `crates/albion-rust-upload` — PoW solver, ingest HTTP, queue
- `crates/albion-rust-aodp` — AODP read API client (prices, arbitrage)
- `crates/albion-rust-market` — cross-city price analysis + formatting
- `crates/albion-rust-ui` — egui/eframe desktop view (feature `ui`)
- `crates/albion-rust-app` — binary `albion-rust`

Read `docs/PROTOCOL.md` before protocol work (the planning notes in `PLAN.md`
are kept local and unpublished). AODP read API must support all servers
(`west`/`east`/`europe`) via `ServerId`.

## Code rules

- No `unsafe` (`unsafe_code = "forbid"`).
- Do not add comments unless they explain non-obvious protocol invariants.
- Never copy code/assets from non-commercial-licensed Albion clients. Porting
  from `ao-data/albiondata-client` (MIT) requires an entry in
  `THIRD_PARTY_NOTICES.md`.
- Keep capture/decoding off the async runtime and never block on upload/DB.
- Tests must use injected clocks and deterministic nonces where applicable.

## Verify

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p albion-rust-app -- --help
# desktop view (opt-in feature; compiles egui/eframe)
cargo build -p albion-rust-app --features ui
# self-capturing desktop app (ui + embedded live capture); Windows needs the Npcap SDK to link
cargo build -p albion-rust-app --features desktop
```

## Desktop launcher (`/Desktop`)

The `/Desktop` shortcut launches the **release** desktop binary directly:

```
target\release\albion-rust.exe ui        (working dir: repo root)
```

It runs the pre-built `.exe` (it does **not** invoke cargo), so it is only as
fresh as the last release build. **Every fix/update must end by refreshing it**,
or the shortcut silently runs stale code:

```sh
cargo build --release -p albion-rust-app --features desktop
```

Run this once after any change that touches a crate reachable from the desktop
build, and do not consider the task done until the release binary has been
rebuilt. (Debug builds via `cargo run --features desktop` do not update
`/Desktop`.)

### Live capture needs a session location

City market orders ship `LocationId:null` and are attributed to the **session
location**, learned from `opJoin` (`2`), `opGetGameServerByCluster` (`17`) and
`opChangeCluster` (`41`, the zone-change op whose response `param 0` is the new
city id). A capture **started mid-session** (already logged in, standing in a
city) may see none of these, so every city order is dropped
(`dropping market orders: no order resolved to a location`) and the UI shows
`packets N · market updates 0`. This is expected behavior, not a decode bug.
Remedy: type the city id into the app's **Location override** (e.g. `4002` = Fort
Sterling) — it applies immediately and is persisted — or zone into the city once.
See README "Packets arrive but no rows" and `docs/PROTOCOL.md` §7.

## Live capture (Windows)

Live capture is behind the `live` cargo feature and links `wpcap.lib` from the
Npcap SDK. Wireshark's bundled Npcap lacks the SDK, so the two are separate:

- Npcap runtime (driver + `wpcap.dll`): https://npcap.com installer.
- Npcap SDK (headers + import library): https://npcap.com/#download, extract it.

Point the linker at the SDK's x64 lib dir (dot-source so it persists):

```powershell
. .\scripts\setup-npcap-env.ps1            # auto-detects common locations
. .\scripts\setup-npcap-env.ps1 -SdkRoot C:\npcap-sdk-1.15
cargo run -p albion-rust-app --features live -- devices
cargo run -p albion-rust-app --features live -- capture --seconds 30
```

Without the SDK link step you get `LNK1181: cannot open input file 'wpcap.lib'`.
Offline replay (`dump-packet <file.pcap>` / `replay <file.pcap>`) links no pcap
lib and builds without Npcap, so it always works.

### Live capture crash on Rust >= 1.100 (fixed)

A binary linking the `pcap` crate 2.5.0 under Rust >= 1.100 used to fault with
`0xc0000005` the first time a thread parked; the crash record named
`C:\WINDOWS\SYSTEM32\vertdll.dll` ("VSM enclave runtime DLL"). This was **not**
an Npcap fault: `pcap` 2.5.0 pulls in `windows-sys 0.36.1`, whose
`windows_x86_64_msvc` import library lists `__imp_WaitOnAddress` under
`vertdll.dll`, and Rust 1.100 changed std to bind `WaitOnAddress` through
whichever import library lists it first (rust-lang/rust#165915). It hit any
thread-parking binary that linked pcap (`capture`, and even the `ui` app).

Fixed in `crates/albion-rust-capture/build.rs`: for Windows `live` builds it
emits `cargo:rustc-link-lib=synchronization`, so the linker resolves the symbol
from the Windows SDK's `synchronization.lib` instead of `vertdll.dll`. Verified
on Rust 1.100.1 + Npcap 1.90: `capture` opens a real adapter and exits cleanly,
and the `desktop` build launches without faulting.

`pktmon` -> `dump-packet` remains a valid fallback for machines without the
Npcap runtime or SDK (no admin-free alternative exists for passive UDP sniffing
on Windows).

```powershell
# Administrator shell; capture only Albion's UDP port.
pktmon filter remove
pktmon filter add Albion -t UDP -p 5056
pktmon start --capture --pkt-size 0 --file-name .\albion.etl
# ... play Albion (open markets, price history, gold market) ...
pktmon stop
pktmon etl2pcap .\albion.etl --out .\albion.pcapng
cargo run -p albion-rust-app -- dump-packet .\albion.pcapng
```

`dump-packet` consumes the pcapng with no admin rights and no `live` feature.
The live path can be retried once the `pcap` crate ships its runtime-loading
Windows implementation (its changelog notes `wpcap.dll` will no longer be
statically imported).

## Git

Do not commit unless the user explicitly asks.
