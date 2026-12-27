# Albion Rust

[![CI](https://github.com/yusakman/albion-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/yusakman/albion-rust/actions/workflows/ci.yml)

A local-first Albion Online market-data client, written in Rust.

Albion Rust passively observes your **own** game client's network traffic,
decodes the Photon/Protocol18 protocol, and stores the resulting market
observations in a local SQLite database you can query from the CLI. Nothing is
sent anywhere by default; an optional AODP ingest path exists but is **off by
default**.

> **Name is provisional.** `albion-rust` is a working name pending a check of
> crates.io / GitHub availability and game-name trademark considerations.

## Status

Track B (capture → decode → store) is implemented and validated end-to-end on a
real capture.

- Passive capture (live via Npcap, or offline replay of `pcap`/`pcapng`).
- Photon + Protocol18 decoder, portable to real captures.
- Local SQLite store and CLI readers for market orders, price history, and gold.
- The AODP ingest path (proof-of-work + `/pow/{topic}` POST) is implemented and
  was validated against AODP once. It is **disabled by default** — see
  [Uploads](#uploads-are-off-by-default).
- Not yet started: the AODP read API (history/charts/analytics) beyond the
  current-prices endpoint used by the `best` command.
- A local-first **desktop view** (egui/eframe) is available behind the `ui`
  feature and reads its market data from the local store — see
  [Desktop view](#desktop-view).

See `docs/PROTOCOL.md` for what has been reverse-engineered and
`docs/DEVIATIONS.md` for where behavior intentionally differs from the MIT
reference client.

## Roadmap

Track B (capture → decode → store → optional upload → local view) comes first;
Track A (read API and analytics) is purely additive. `[x]` done, `[~]` in
progress, `[ ]` not started.

- `[x]` **M0 — Bootstrap** — workspace, core crate, CLI, docs, CI gate.
- `[x]` **M1 — Capture** — offline replay + `replay` / `dump-packet` CLI; live
  capture works under the `live` feature (needs the Npcap runtime).
- `[x]` **M2 — Photon / Protocol18 decoder** — framing, fragments, type tags,
  with golden fixture tests.
- `[x]` **M3 — Market orders** — dispatch, session state, SQLite store, CLI
  readers.
- `[x]` **M4 — Uploader + queue** — PoW solver, ingest client, persistent queue
  with dedup and crash recovery; off by default pending an opt-in UI toggle.
- `[~]` **M5 — Remaining topics + resilience** — histories, gold, bandit events;
  hardening against packet loss and reconnects.
- `[x]` **M6 — Local-first desktop view** — egui/eframe UI that reads its market
  data from the local store, plus the self-capturing desktop mode.
- `[~]` **M7 — AODP read API** — current prices and the cross-city `best`
  command/UI tab; history, charts, and analytics still pending.
- `[~]` **M8+ — Analytics** — price alerts, watchlists, crafting/refining
  margins, CSV export, tray/autostart; a portable Windows build and a Release
  workflow now ship (see [Download and install](#download-and-install)),
  per-OS installers remain pending.
- Ongoing — keep the `EventCodes` / `OperationCodes` tables pinned to the
  reference client and add fixtures for each new handler.

## Safety and scope

Albion Rust is a **passive observer only**:

- No memory reads or writes, no code injection, no overlays, no input automation.
- No modification of game traffic; it only listens on UDP port `5056`.
- No accounts, no telemetry, no cloud backend of your own.

The only outbound traffic is opt-in or read-only: AODP **uploads** are disabled
by default (see [Uploads](#uploads-are-off-by-default)), the read-only AODP
price API plus public item icon/name endpoints are only used by `best` and the
desktop view, and the optional **Shared cloud** sync sends only the same
aggregated market rows and never starts until you enable it and set the shared
password (see [Shared cloud](#shared-cloud)).

## How it works

```
pcap (UDP 5056) ──► capture ──► Photon/Protocol18 decode ──► dispatcher + session state
                                                                     │
                                                      typed observations
                                                          │        │
                                                          ▼        ▼
                                              local SQLite store   upload queue (off by default)
                                                          │        │
                                                          ▼        ▼
                                                   CLI queries   AODP ingest (opt-in only)
```

- Capture blocks on `pcap` and pushes datagrams through a bounded channel;
  decoding runs single-threaded per stream so ordering is preserved.
- Observations go to the store on their own thread and to the upload queue via a
  bounded async queue, so neither DB locks nor upload latency block capture.
- Tokio is used only for HTTP (and a future UI bridge); capture and decoding stay
  on plain threads.

## Why Rust

This project lives or dies on the capture path, and that is exactly the shape of
work Rust was built for:

- **No GC pauses in the capture loop.** Opening a market or changing zones can
  arrive as a burst of hundreds of UDP datagrams per second on one socket. A
  garbage collector stopping the world mid-burst drops datagrams, and a dropped
  datagram is a lost market snapshot. Rust's deterministic memory management
  keeps per-packet work bounded and jitter-free, with a small footprint that can
  passively sniff for hours without warming up or spiking CPU.
- **Memory safety while parsing untrusted input.** The decoder walks
  length-prefixed Photon frames, Protocol18 type tags, and fragment-reassembly
  tables — precisely the code where buffer overflows and out-of-bounds reads
  live in C/C++. Rust's bounds-checked slices and ownership model make the
  parser safe *by construction* with no runtime cost, and the whole workspace
  sets `unsafe_code = "forbid"`.
- **Fearless concurrency for the pipeline.** Capture, decode, SQLite writes, and
  the optional uploader run on separate threads and channels. The borrow checker
  rejects data races on session state at compile time, so "capture never blocks
  on the DB or upload" is a guarantee the compiler helps enforce, not a
  convention we hope people follow.
- **One static binary, no runtime.** The desktop client ships as a single `.exe`
  with no JVM/.NET/Node/Python runtime to install — unlike the Go reference
  client (a ~7 MB binary plus toolchain) or the .NET/Python desktop
  alternatives. A non-developer just downloads and runs it.
- **A correctness gate you can script.** A strong type system models the
  protocol tag/value tree, malformed packets are ordinary `Result`s instead of
  exceptions, and `cargo fmt` / `clippy -D warnings` / `cargo test` give one
  reproducible quality gate. `rusqlite` bundles SQLite, so there is no system
  dependency to version-match.

## Workspace layout

| Crate | Responsibility |
|---|---|
| `albion-rust-core` | Config, paths, errors, clock, shared IDs (`ServerId`), logging |
| `albion-rust-capture` | Device enumeration, live pcap source, offline replay |
| `albion-rust-photon` | Photon framing/fragments + Protocol18 deserializer |
| `albion-rust-albion` | Code tables, dispatch, handlers, session state |
| `albion-rust-store` | SQLite schema, migrations, queries |
| `albion-rust-upload` | PoW solver, ingest HTTP client, persistent queue |
| `albion-rust-cloud` | Shared-cloud sync (Supabase RPCs): password gate, push/pull worker |
| `albion-rust-app` | The `albion-rust` binary: CLI, config, runtime wiring |

## Requirements

- Rust 1.85+ (edition 2024).
- Live capture (optional) needs the Npcap runtime on Windows and links
  `wpcap.lib` from the Npcap SDK (see [Live capture](#live-capture-on-windows)).
- Offline replay (`replay`, `dump-packet`) needs nothing extra and builds without
  Npcap.

## Build, test, run

```sh
cargo build --workspace
cargo test --workspace
cargo run -p albion-rust-app -- --help
```

The CI script runs the same gate the project uses:

```sh
./scripts/ci.sh   # fmt --check, clippy -D warnings, test, --help
```

## Download and install

Non-developers do not need Rust, the Npcap SDK, or a capture file. Each tagged
release (`git tag vX.Y.Z && git push origin vX.Y.Z`) runs the **Release**
workflow, builds the Windows self-capturing desktop binary with the Npcap SDK
downloaded in CI, and attaches a portable zip to
[GitHub Releases](https://github.com/yusakman/albion-rust/releases):

1. Download `albion-rust-<version>-windows-x64.zip` and extract it anywhere
   permanent (e.g. `Documents\Albion Rust`).
2. Install the free [Npcap runtime](https://npcap.com) once, if you want live
   capture (the SDK is only needed to build, not to run).
3. Double-click `albion-rust.exe` to open the desktop window (a `desktop`
   build with no arguments starts the `ui` subcommand). Click **Start capture**
   once your character is in game.
4. For the shared cloud: tick **Shared cloud**, type the shared password, then
   **Sync now** (or let the 60 s background worker run). The password stays in
   `%APPDATA%\albion-rust\config.toml` and is never logged or uploaded.

The zip contains `albion-rust.exe`, `albion-rust.ico`, and a `README.txt` with
the same steps. To build the same layout locally before tagging:

```powershell
. .\scripts\setup-npcap-env.ps1
cargo build --release -p albion-rust-app --features desktop
.\scripts\package-portable.ps1 -Exe target\release\albion-rust.exe -OutDir dist -Version 0.1.0
```

`scripts/package-portable.ps1` copies the exe and icon and writes the
`README.txt`; `Compress-Archive dist\* -DestinationPath albion-rust-0.1.0-windows-x64.zip`
produces the same zip GitHub Actions publishes. The workflow can also be run
manually from the Actions tab (`workflow_dispatch`) to produce an artifact
without a tag.

## CLI

```
albion-rust devices                     # list capture devices
albion-rust capture [--seconds N]       # live capture (needs the `live` feature)
albion-rust replay <file.pcap>          # replay a capture, report counts
albion-rust dump-packet <file.pcap>     # decode + print Photon/Protocol18 messages
albion-rust orders --item T4_BAG        # read locally observed market orders
albion-rust histories --item 2006       # read locally observed price history
albion-rust gold                        # read locally observed gold prices
albion-rust status                      # session / store / upload-queue summary
albion-rust best --item T4_SOUL         # cheapest city to buy/sell across royal cities
albion-rust servers                     # resolved endpoints for each server
albion-rust config                      # print the effective configuration
albion-rust path                        # print the default config path
albion-rust upload <file.pcap>          # enqueue (and, if enabled, send) observations
albion-rust cloud status                # show [cloud] config, gate state, watermarks
albion-rust cloud test                  # one authenticated round-trip against the project
albion-rust cloud sync                  # one push+pull pass, prints row counts
albion-rust ui [--db PATH] [--poll-seconds N]   # desktop view (built with --features ui)
```

Most read commands accept `--db <path>` (defaults to the app data directory) and
`--json`. `dump-packet` can also write observations into a DB with `--db`, and
`--check`/`--canonical` support golden-diff testing.

Item ids are accepted either as the base id (`T6_CAPEITEM_MORGANA`) or with the
`@N` enchantment suffix capture stores (`T6_CAPEITEM_MORGANA@3`); `best` takes
the base id plus `--enchant`, `orders` takes either plus `--enchant` for the
base form.

Live capture is behind the `live` cargo feature:

```sh
cargo run -p albion-rust-app --features live -- devices
cargo run -p albion-rust-app --features live -- capture --seconds 30
```

## Configuration

Config is TOML. The default path (run `albion-rust path`) is
`%APPDATA%\albion-rust\config.toml` on Windows or
`~/.config/albion-rust/config.toml` elsewhere. Every field is optional and falls
back to a default.

```toml
server = "east"            # west | east | europe

[capture]
device = ""                # empty = auto-select (default-route adapter)
filter = "udp port 5056"

[upload]
enabled = false            # OFF by default — see below
topics = [
    "marketorders.ingest",
    "markethistories.ingest",
    "goldprices.ingest",
    "banditevent.ingest",
    "festivities.ingest",
]

[storage]
retention_days = 7

[ui]
icons = false               # item icons from render.albiononline.com
names = false               # item names from gameinfo.albiononline.com

[cloud]
enabled = false             # OFF by default — see "Shared cloud"
password = ""               # shared password (the gate); never logged
```

### Shared cloud

Two clients can share observed market rows (orders, price history, gold) through
a shared Postgres project (Supabase). It is **off by default**: nothing leaves
the machine until you tick **Shared cloud** (or set `[cloud] enabled = true`)
and enter the shared password. The project URL and its publishable key are
baked into the binary; the publishable key grants nothing on its own because
every shared table is behind RLS and the only callable paths are the two
`cloud_*` RPCs, which accept a key only if its `sha256(password)` is
registered in `shared_devices`. The raw password never leaves the machine and
is never logged (the config's `Debug` redacts it).

In the desktop view the top bar has a **Shared cloud** checkbox, a masked
**Password** field (with **Show** to reveal it), a **Sync now** button and a
status line that reports the last pass's **acknowledged** push count and
returned/inserted/updated/filtered pull counts, e.g.
`Shared cloud: last pass 4s ago — pushed 12 (ack 12) · pulled 3 (returned 5,
inserted 2, updated 1, filtered 2) · pending 0 · last ack 4s ago · last row
4s ago`. The two figures are deliberately separate: the server's `ack` count
says how many rows it actually stored (selected but `ack 0` is
`push selected N, ack 0 — server stored nothing`, a red line), and
`returned R, all filtered (own O, dup D)` says a pull brought back only our own
echo or rows we already had. A pass that moved no rows is neutral, never green;
non-zero pending is amber and a stale or repeatedly stalled push is red. The
error line names the failure kind (`[network]`, `[auth]`, `[server]`,
`[store-busy]`) and the failing step (`push batch 2/4`), keeps the last good
push/pull counts, and a **Copy diagnostics** button appears next to it while an
error is shown. Each pass logs at `info` when rows moved or a watermark advanced
and at `debug` when empty, with the exact reason (no local rows newer than the
push watermark, pull returned 0, or only own-device/duplicate rows). Toggling or
changing the password restarts the background sync worker and saves `[cloud]`
back to `config.toml`; the worker runs on a plain thread, wakes when the store
gains rows and on a 60 s backstop tick, and pushes new local rows while pulling
the partner's (pulled rows are tagged `cloud:<device>:` so they are never
echoed back). The last five passes are persisted in `meta` (bounded to 2 KB) so
the status line, diagnostics and the CLI agree after a restart. A pull that
writes rows wakes the window immediately, and while the worker is attached the
view polls at least once a second so a push/pull outcome appears without
waiting for the 5 s poll. Pulled rows resolve per order alongside local
captures in the same latest-orders slice: the newest `last_seen_at` wins (local
on a tie), and a partner's narrow query adds rows instead of replacing the
listing; an order dropped by a later snapshot ages out at the 24 h freshness
bound. Each PC sends a per-install `device` id (`cloud_device_id`), so any
number of PCs sharing one password can tell each other's rows from their own
echo. The same work is available from the CLI: `albion-rust cloud status|test|sync`,
with `albion-rust cloud status --last-passes` printing the last five pass
records (device, server, endpoint, selected/ack, returned/inserted/updated and
the push/pull watermarks before→after).

#### Verifying shared cloud between machines (2–4 PCs)

Run the same build on every PC, all pointed at the same game server and the same
shared password, then walk through this checklist:

1. On **PC A**, tick **Shared cloud**, type the shared password, and let live
   capture run in a city (e.g. Thetford). The status line should move from
   `waiting for first sync…` to `last pass … pushed N (ack N)` — the `ack`
   figure is the number the server confirmed it stored, not the number sent.
   The diagnostics header (`Copy diagnostics`, or
   `albion-rust cloud status --last-passes`) shows the per-install
   `device=… server=… endpoint=…` so two PCs can be compared.
2. On **PC B**, enable the same password. Within one sync pass (a store write or
   the 60 s tick) the status line should read
   `pulled N (returned R, inserted I, updated U, filtered F)` with `I` ≥ 1 (an
   `updated` row means a re-observed order or a newer snapshot for a row B
   already had), and **Best price** / **Price Checker** for the item A looked
   at should show A's price as fresh. Note the `device` id in `Copy
   diagnostics` is different on every PC; that is what lets partners see each
   other.
3. On **PC B**, look at a *different* item in a *different* city (e.g.
   Brecilien). Its capture becomes fresh locally and pushes; PC C and PC D
   should see that item's price for B's city regardless of where they stand.
4. If a pass reports `push selected S, ack 0 — server stored nothing`, the
   server did not accept the batch: re-check the shared password and the
   `cloud_ingest` counts in the diagnostics. If it reports
   `pull returned R, all filtered (own O, dup D)`, the rows returned were our
   own echo or already stored — not a failure, but not new data either.
5. Kill and restart any PC: the per-server watermarks in `meta` resume the
   push/pull without re-sending old rows or re-pulling everything.
6. Toggle **Shared cloud** off (or leave the password blank): nothing leaves the
   machine, no sync worker is spawned, and the status line reads
   `Shared cloud: off (nothing leaves this machine)`.

The desktop view makes **no** network calls for icons or names unless you set
these flags or flip the **Icons** / **Names** checkboxes in the toolbar. Both
are off by default so the client stays lightweight (no worker threads, no TLS
client, no texture memory) on older machines; when enabled, fetches share one
HTTP client and a two-worker pool and are cached on disk. The `desktop-lite`
build compiles icon/name support out entirely (see below).

The view polls the store every `--poll-seconds` (default **5**). Each poll only
reads the cheap summary (session, row counts, queue, gold) plus the store's
`data_version` and `orders_revision` fingerprints; the snapshot table, item
searches, the selected item's price check, and the favorites list are
re-queried only when the store changed, the filters did, or a capture landed.
A change refreshes the Live table, Price checker and Best-price search in the
same frame regardless of the active tab, and queues the Best-price board rebuild.
Cloud pulls and capture writes both wake the window immediately, and while the
sync worker is running the view repaints at least once a second. Repaints happen
immediately on those events, so a slower poll costs nothing in responsiveness.

The local database defaults to
`%LOCALAPPDATA%\albion-rust\albion-rust.sqlite` on Windows or
`~/.local/share/albion-rust/albion-rust.sqlite` elsewhere.

## Uploads are off by default

Uploads to AODP are **disabled** unless you explicitly enable them
(`upload.enabled = true`, or an explicit `--endpoint` on the `upload` command for
mock-server testing). This is deliberate: the AODP maintainer has stated they do
not need new POST clients, so this project is personal-use first. `albion-rust
upload <pcap>` with defaults enqueues observations into the local queue and
leaves it undrained — nothing leaves your machine. A UI toggle to opt in is
planned for later.

## Desktop view

A local-first **egui/eframe** window that reads the local SQLite store and polls
it on an interval; it never blocks capture. It makes no telemetry or account
calls, but it does make read-only HTTPS requests to public endpoints: item icons
from `render.albiononline.com`, item names from `gameinfo.albiononline.com` (both
cached on disk), and the AODP read API only when the **Use AODP (live prices)**
toggle is on in the Best-price or Price checker tab (off by default; both tabs
read local capture and cloud-pulled rows otherwise). Build once with the `ui`
feature (pulls in eframe), then run:

```sh
cargo run -p albion-rust-app --features ui -- ui
# point at a specific database or change the poll interval:
cargo run -p albion-rust-app --features ui -- ui --db .\test.db --poll-seconds 5
```

It shows the latest-order snapshot per item/location (with a staleness age and
color badge), item-id and location filters, session state (server, character,
location, valid market), local store counts, upload-queue counters, and the
latest gold price. The toolbar also holds the **Shared cloud** toggle, masked
password field, **Sync now** button and status line (see
[Shared cloud](#shared-cloud)). The `ui` feature is opt-in so the default
`cargo test --workspace` stays light; the shell lives in the `albion-rust-ui`
crate.

### Self-capturing mode (no terminal, one process)

Build with the `desktop` feature (`ui` + `live`) and the window gains a
**Start capture / Stop capture** button that runs the whole pipeline —
live capture → Photon/Protocol18 decode → local SQLite store — inside the app
itself, the same way the AODP clients work. This is the intended way for
non-developers to use it:

```sh
cargo build -p albion-rust-app --features desktop
cargo run   -p albion-rust-app --features desktop -- ui
# then click "Start capture" with Albion running
```

Capture and decoding run on background threads and never touch the network or
the UI thread; the view keeps polling the same store. Requires the Npcap runtime
on Windows (SDK only needed to build). When built without `live`, the button is
absent and the view stays read-only.

### Lightweight build (`desktop-lite`)

`desktop-lite` is the same self-capturing app with icon/name fetching compiled
out: `image` and `reqwest` are not linked and the **Icons** / **Names**
checkboxes disappear (a raw item id is shown, no icon is drawn, no media
worker thread exists). Use it for an old laptop that is already running Albion:

```sh
cargo build -p albion-rust-app --features desktop-lite
cargo run   -p albion-rust-app --features desktop-lite -- ui
```

`desktop` keeps the full path (icons + names available, still off by default).

### Desktop shortcut and app icon

The window icon and the `.exe` resource both come from
`crates/albion-rust-app/assets/albion-rust.ico` (embedded at build time by
`crates/albion-rust-app/build.rs`; the same bytes set the egui window icon).
To build both desktop binaries and create the Desktop shortcuts:

```powershell
.\scripts\install-desktop-shortcuts.ps1 -Build
```

This writes `Albion Rust` (`target\release`) and `Albion Rust (Lite)`
(`target\release-lite`, built with `--target-dir` so both can coexist) on the
Desktop, each launching the `ui` subcommand with that icon.

### Logs, crash files and "Copy diagnostics"

Every build writes a rolling log to
`%LOCALAPPDATA%\albion-rust\logs\albion-rust.log` (capped at ~2 MB, rotated to
`albion-rust.log.1`) alongside the console/stderr output; `RUST_LOG` overrides
the default `albion_rust=info,warn` filter as before. A panic logs its message
and backtrace and drops a `logs\crash-<timestamp>.txt` file the partner can
send back.

The desktop header has a **Copy diagnostics** button: it copies the version,
database and log paths, capture counters (including `store failed`), cloud
status (the status line plus a `device=… server=… endpoint=…` header and the
last five passes with push selected/ack/batches, pull
returned/inserted/updated/own/dup/foreign and both watermarks before→after — the
push/pull checker), a cross-tab freshness summary (`freshness: all tabs agree`
or the scopes where a tab is behind Live), the last error, and the last 200 log
lines to the clipboard so the partner can paste them into chat. No password or
player-identifying data is included (the per-install device id is a random
install id, not an account or character).

If the Price Checker or Best Price tab holds data older than the Live tab for
the same item/location/side, the newest timestamp is adopted and a persistent
amber banner on that tab names the lagging scope and its age delta until the
next refresh re-checks it.

### "Packets arrive but no rows" (session location unknown)

City market orders ship `LocationId:null`, so each order is attributed to the
**session location**. The location is learned from `opJoin` (`2`),
`opGetGameServerByCluster` (`17`), and `opChangeCluster` (`41`, the zone-change
operation whose response `param 0` is the new city id). A capture **started
mid-session** — already logged in and standing in a city — may see none of these,
so every city order is dropped and the panel shows `packets N · observations 0`
with the amber hint *"the session location is unknown"*.

Fix it either way:

- **Set the city yourself:** type the location id into **Location override**
  (e.g. `4002` = Fort Sterling). It applies **immediately, even while
  capturing** (no Stop/Start). The field pins the city **only when you type
  one**; leave it empty and capture follows the zone decoded from the game. A
  pinned override is kept across zone changes until you clear it (or a decoded
  city replaces it). Common ids: `4002` Fort Sterling, `3005` Caerleon,
  `3008` Martlock, `2004` Bridgewatch, `1002` Lymhurst, `0007` Thetford (the
  city and bank zone ids below also work; Brecilien is `5003`).
- **Zone once:** enter a city while capture is running; `opChangeCluster`/`opJoin`
  will set the location and rows will start appearing. Leaving a city for a zone
  that is not a city market location (wild, mists, or an unknown cluster)
  invalidates the learned city, so orders from the new zone are buffered instead
  of being written to the city you just left.
- The header shows the location and its **source** (`decoded`, `seeded` or
  `pinned`), so you can tell a zone-learned city from a restored or pinned one.

Travelling between cities while capture is running needs **no Stop/Start**: a
real city change re-keys the decoder state and the next market open is
attributed to the city you arrived in. A walk inside one city (market <-> bank
<-> hub, or any of the zone ids in the table below) is the same market session
and keeps the decoder state, so nothing captured across that bounce is lost.

#### Location ids

A city can be reported under its **market** zone, its **city** zone, or a
**bank** zone, and all of them are the same market. The store keeps the raw id
it saw (for upload fidelity), and the UI folds them into one city row:

| City | Market zone | City zone | Bank zone |
|---|---|---|---|
| Thetford | `0007` | `0000` | `0006` |
| Lymhurst | `1002` | `1000` | `1001` |
| Bridgewatch | `2004` | `2000` | `2003` |
| Martlock | `3008` | `3004` | `3007` |
| Fort Sterling | `4002` | `4000` | `4001` |
| Caerleon | `3005` | — | `3006` |
| Brecilien | `5003` | `5000` (hub), `5001` (plaza) | `5002` |

Live rows and the Price checker show the city name (hover for the raw id), so a
`0006` capture appears as Thetford and merges with `0007` rows instead of
showing a second Thetford row under `0006`. Brecilien's hub/plaza/bank ids
(`5000`/`5001`/`5002`) fold to Brecilien the same way. Other ids (`3003` Black
Market, `3002` Highland Cross, `2002` Steppe Cross) resolve too; an unknown id
such as `4008` keeps its raw value.

The header's `(market)` badge only lights up for ids in this table or the
special forms (`BLACKBANK-*`, `*-HellDen`, `*-Auction2`, `@ISLAND@<uuid>`):
capture itself still accepts any plausible numeric id, since the operator may
pin a city the table does not list.

This is a known, documented behavior (not a decode fault): the app logs
`dropping market orders: no order resolved to a location` on each dropped
snapshot. See `docs/PROTOCOL.md` §7.

### "Packets 0" (auto-select chose the wrong adapter)

With `device = ""` the app auto-selects a capture adapter. It prefers the
interface that owns the IPv4 default route, so a VPN, Hyper-V/WSL virtual
switch or other extra adapter no longer shadows the physical one. If your game
traffic uses a different route, pin it explicitly: run `albion-rust devices`
and set `[capture] device` to the adapter name in `config.toml`. The status
panel shows the resolved adapter next to `device:` when auto-select is active.

## Best price across cities

Finds where to place a buy order, where to buy instantly, and where to sell an
item across the royal cities, merging the **AODP read API** (`/api/v2/stats/prices`,
all cities in one call) with your **local captures** (the newer value per side
wins). The CLI defaults to `--source auto`; the desktop `Best price` tab defaults
to local capture + cloud-pulled rows only and reads the AODP read API only when
**Use AODP (live prices)** is ticked. Useful on servers where AODP coverage is
thin:

```sh
albion-rust best --item T4_SOUL --premium
albion-rust best --item T4_BAG --enchant 1 --server east --json
albion-rust best --item T4_SOUL --source local      # local captures only
albion-rust best --item T4_SOUL --cities Thetford,Martlock
```

It prints a plain-text block you can paste into chat:

```
T4_SOUL Q1 · east

Buy order low = Brecilien 66 (place 67)
Buy now       = Brecilien 67
Sell here     = Bridgewatch 114
Best flip     = buy Brecilien 67 → sell Bridgewatch 114 (net +40, 59.7%)
Raw spread    = 47

City | Sell | Buy | Updated
Brecilien | 67 | 66 | 2h
...
```

`--premium` uses 4% sales tax (omit it for free-to-play's 8%); both include the
2.5% setup fee. **Verify the tax rates against the current game build.** With no
`--cities` filter every city and location id in the store is compared; the UI
`Best price` tab offers the same with a **Copy for chat** button.

The Best-price comparison is always scoped to one exact item identity —
`(item, quality, enchantment)`. Quality 1..5 means Normal / Good / Outstanding
/ Excellent / Masterpiece, so a T6 Morgana Cape E3 Excellent board only
compares Excellent listings across cities and never mixes tiers. The UI
`Best price` tab uses the same item search as the price checker (name/id
substring plus tier/enchant/quality pickers), so you pick the item by name
instead of typing its id. AODP responses are cached in the store
(`--max-age` seconds, `--no-cache` to bypass) and echoed with a warning if the
read API is unreachable (falls back to local data).

The Best-price board folds the market/city/bank zone ids of one city into a
single row (the same canonical city table as the price checker: `3004`, `3007`
and `3008` all map to Martlock), so the board never shows a city twice. The
board's local leg uses the same fold as the price checker, so the two tabs agree.
The newest observation of a scope always wins: across local capture, cloud
pulls and AODP the tab shows the price with the newest timestamp, and an older
row is labelled with its age (`2d`) instead of being dropped. `--max-local-age`
(default `0`, keep everything) is an opt-in CLI cutoff; the desktop view never
sets one, so the Best price tab shows everything the price checker shows.

In the `Best price` tab the board rebuilds automatically: selecting an item (or
changing tier, enchantment, quality, source, server or city filter) or new local
or cloud-pulled rows set a refresh that runs on the next frame without pressing
**Fetch**. A 1.5 s interval only rate-limits those rebuilds. The board is
tracked against the store's `data_version`: if rows land while a fetch is in
flight, the board is rebuilt rather than left showing older rows, and the
results header warns when the store changed since the board was built.

**Use AODP (live prices)** is the AODP toggle and is **off by default**: the
board then reads local capture and cloud-pulled rows only, the same data the
price checker shows. With the toggle on, the AODP read API is merged in (newer
value per side wins; when a newer local capture beats the AODP quote, one
cache-bypassing AODP refresh is forced) and **Fetch** becomes enabled as a
force-refresh that bypasses the price cache. With the toggle off, **Fetch** is
disabled with an "auto" hint. The price checker has the same toggle; when it is
on, cached AODP rows are merged into its table (newer side per city wins, a
city only AODP knows still appears with an amount of 0), and its **Fetch** button
forces a fresh AODP read.

## Live capture on Windows

Live capture links `wpcap.lib` from the Npcap **SDK** (the runtime installer and
the SDK are separate downloads). Point the linker at the SDK:

```powershell
. .\scripts\setup-npcap-env.ps1                        # auto-detect common locations
. .\scripts\setup-npcap-env.ps1 -SdkRoot C:\npcap-sdk-1.15
```

A binary linking the `pcap` crate 2.5.0 under Rust >= 1.100 used to fault with
`0xc0000005` the first time a thread parked (crash record named `vertdll.dll`).
That was a `windows-sys 0.36.1` import-library issue (rust-lang/rust#165915), not
an Npcap fault, and is **fixed**: `crates/albion-rust-capture/build.rs` links the
Windows SDK's `synchronization.lib` so `WaitOnAddress` binds to the correct DLL.
As a fallback on machines without the Npcap runtime or SDK, record with the
built-in `pktmon` and decode offline:

```powershell
# Administrator shell
pktmon filter remove
pktmon filter add Albion -t UDP -p 5056
pktmon start --capture --pkt-size 0 --file-name .\albion.etl
# ... play Albion ...
pktmon stop
pktmon etl2pcap .\albion.etl --out .\albion.pcapng
cargo run -p albion-rust-app -- dump-packet .\albion.pcapng
```

`dump-packet` needs no admin rights and no `live` feature. See
`docs/DEVIATIONS.md` for details.

## Storage

Observations are stored in SQLite (WAL). Tables include market orders, market
histories, gold prices, session `meta`, and the upload queue/log. Default
retention is 7 days (configurable). Queries are indexed for per-item/per-location
lookups.

## Contributing

Contributions are welcome — bug reports, protocol notes, docs, and code. Before
opening a pull request, read [`CONTRIBUTING.md`](CONTRIBUTING.md) and run the
same gate CI uses:

```sh
./scripts/ci.sh   # fmt --check, clippy -D warnings, test, --help
```

The scope is deliberately narrow: **passive observation only** (no memory
access, no injection, no traffic modification, no automation), no `unsafe` code,
and no code or assets from non-commercial-licensed Albion clients. Ports from the
MIT-licensed `ao-data/albiondata-client` are welcome and must be added to
`THIRD_PARTY_NOTICES.md`.

## Licensing

MIT — see `LICENSE`. Portions of the protocol logic are ported from the
MIT-licensed `ao-data/albiondata-client`; attribution and the required notice are
in `THIRD_PARTY_NOTICES.md`. All other protocol logic is original, written
against captures of the public wire format.

## Further docs

- `docs/PROTOCOL.md` — living spec of the capture and Photon/Protocol18 layers.
- `docs/DEVIATIONS.md` — deliberate differences from the reference client.
- `CONTRIBUTING.md` — build, test, and contribution guidelines.
- `AGENTS.md` — contributor/agent conventions and verification commands.
