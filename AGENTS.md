# Albion Rust — Agent & Contributor Conventions

Operational guide for coding agents and contributors working in this repository.
See [`CONTRIBUTING.md`](CONTRIBUTING.md) for the human-facing build and PR
checklist.

## Scope

Local-first Albion Online market-data client in Rust. **Passive observer only**
(UDP port `5056`): no memory reads/writes, no injection, no overlays, no input
automation, and no modification of game traffic. Track B (capture → decode →
store → optional upload → local view) comes before Track A (read API/analytics).

## Workspace

| Crate | Responsibility |
|---|---|
| `albion-rust-core` | config, paths, errors, clock, logging, `ServerId` |
| `albion-rust-capture` | pcap live source + offline replay |
| `albion-rust-photon` | Photon framing + Protocol18 |
| `albion-rust-albion` | dispatch, handlers, session state |
| `albion-rust-store` | SQLite schema + queries |
| `albion-rust-upload` | PoW solver, ingest HTTP, queue |
| `albion-rust-cloud` | shared-cloud sync (Supabase RPCs): password gate, push/pull worker |
| `albion-rust-aodp` | AODP read API client (prices, arbitrage) |
| `albion-rust-market` | cross-city price analysis + formatting |
| `albion-rust-ui` | egui/eframe desktop view (feature `ui`) |
| `albion-rust-app` | binary `albion-rust` (+ icon resource and shortcuts) |

Optional features: `live` (Npcap capture, Windows), `ui` (desktop view),
`desktop` (`ui` + `live`), `desktop-lite` (`desktop` without icon/name
fetching). Default builds/release builds work without either. The app icon lives
in `crates/albion-rust-app/assets/albion-rust.ico`; `build.rs` embeds it as the
Windows exe resource and `albion-rust-ui` reuses the same bytes for the egui
window icon.

Desktop (`desktop`/`desktop-lite`) builds with **no subcommand** open the `ui`
window (double-click behavior); every other build keeps the `config` default.

## Release and distribution

- `.github/workflows/ci.yml` — fmt, clippy, test, `--help`; must stay free of
  Npcap/SDK setup.
- `.github/workflows/release.yml` — on `v*` tags (and manual
  `workflow_dispatch`), downloads the Npcap SDK in CI, builds the `desktop`
  binary, packs the portable folder with `scripts/package-portable.ps1`, zips
  it, and publishes it plus a `.sha256` to GitHub Releases. The end user only
  needs the free Npcap runtime, not the SDK.
- `scripts/package-portable.ps1` — stages `albion-rust.exe`, the icon, and a
  partner-facing `README.txt`; run it locally to check the zip layout before
  tagging.
- The GitHub URL is `https://github.com/yusakman/albion-rust`; the release zip
  is `albion-rust-<version>-windows-x64.zip`. Never commit built zips or the
  Npcap SDK.

Read `docs/PROTOCOL.md` before protocol work and `docs/DEVIATIONS.md` before
changing behavior that differs from the reference client. The AODP read API must
support all servers (`west`/`east`/`europe`) via `ServerId`.

## Code rules

- No `unsafe` (`unsafe_code = "forbid"`).
- Do not add comments unless they explain non-obvious protocol invariants.
- Never copy code or assets from non-commercial-licensed Albion clients. Ports
  from `ao-data/albiondata-client` (MIT) are allowed and must be listed in
  `THIRD_PARTY_NOTICES.md`.
- Keep capture/decoding on plain threads, off the async runtime; never block
  capture on upload, the DB, or the UI.
- Tests must use injected clocks and deterministic nonces where applicable.
- Prefer the existing workspace dependencies; get agreement before adding a new
  crate, and keep `Cargo.lock` in sync.
- Never log secrets, tokens, or raw player-identifying capture data.
- Never force-add gitignored local artifacts (`*.db`, `*.pcap`/`*.pcapng`/
  `*.etl`, `dump.*`, `upload.json`, local plan/session notes).

## Docs

- Behavior or wire-format changes → update `docs/PROTOCOL.md` /
  `docs/DEVIATIONS.md` in the same change.
- User-visible behavior or CLI/feature changes → update `README.md`.
- New fixtures under `tests/fixtures/m2/` → regenerate goldens with
  `cargo run -p albion-rust-app --example gen_fixtures`.

## Verify

Run the same gate CI runs before considering a task done:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p albion-rust-app -- --help
```

Also check the opt-in features you touched (do not add Npcap/SDK setup to CI):

```sh
cargo clippy -p albion-rust-app --features ui --all-targets -- -D warnings
cargo clippy -p albion-rust-app --features desktop-lite --all-targets -- -D warnings
cargo clippy -p albion-rust-app --features desktop --all-targets -- -D warnings
```

## Known gotchas

### Live capture on Windows

Live capture links `wpcap.lib` from the Npcap **SDK** (separate from the runtime
installer). Dot-source `scripts/setup-npcap-env.ps1` before building with
`--features live`/`desktop`; without it the linker fails with `LNK1181`.
Offline replay (`replay`, `dump-packet`) needs no Npcap and always builds. See
the README sections "Live capture on Windows" and "Packets arrive but no rows".

With `capture.device = ""` the auto-select prefers the adapter that owns the
IPv4 default route (`route print -4`) and falls back to physical over virtual
adapters (Hyper-V/WSL/VPN/Docker); `pick_capture_device` in
`crates/albion-rust-capture/src/devices.rs` holds the scoring. A `packets 0`
symptom usually means the wrong adapter or no game traffic right now, not a
decode fault — pin `capture.device` or check `albion-rust devices`.

### Session location is required for city market orders

City market orders ship `LocationId:null` and are attributed to the session
location, learned from `opJoin` (`2`), `opGetGameServerByCluster` (`17`) and
`opChangeCluster` (`41`). A capture started mid-session may see none of these, so
orders are dropped (`dropping market orders: no order resolved to a location`).
Not a decode bug: set the **Location override** (`4002` = Fort Sterling, etc.) or
zone into a city once. See `docs/PROTOCOL.md` §7.

## Git

- Do not commit unless the user explicitly asks.
- Do not push, force-push, or rewrite published history unless explicitly asked.
- Keep changes focused; one concern per commit/PR.
