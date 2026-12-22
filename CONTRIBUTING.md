# Contributing to Albion Rust

Thanks for your interest. Albion Rust is a local-first, **passive** Albion Online
market-data client written in Rust. Contributions of all sizes are welcome —
bug reports, protocol notes, docs, and code.

## Project scope and hard rules

Albion Rust is an observer, not an automation tool. Contributions must respect
this:

- **No game modification.** No memory reads/writes, no injection, no overlays, no
  input automation, and no alteration of game traffic. We only passively listen
  on UDP port `5056`.
- **No `unsafe`.** The workspace forbids `unsafe_code` (see `Cargo.toml`). Use
  safe abstractions; if you believe you need `unsafe`, open an issue first.
- **No code or assets from non-commercial-licensed Albion clients.** This
  project is MIT; do not copy from projects whose license forbids commercial
  use. Reimplement from protocol observations instead.
- **Porting from `ao-data/albiondata-client` (MIT) is fine**, but every ported
  file must be listed in `THIRD_PARTY_NOTICES.md`.
- **Passive capture and decoding never block** on upload or the database. Keep
  them on plain threads, off the async runtime; never hold a lock across I/O.

## Getting started

Requirements: Rust 1.85+ (edition 2024). Offline replay builds with no extra
dependencies.

```sh
cargo build --workspace
cargo test --workspace
cargo run -p albion-rust-app -- --help
```

Optional features:

```sh
# desktop view (pulls in egui/eframe)
cargo run -p albion-rust-app --features ui -- ui

# live capture (Windows: needs the Npcap runtime at run time and the Npcap SDK
# to link; see README "Live capture on Windows")
. .\scripts\setup-npcap-env.ps1
cargo run -p albion-rust-app --features live -- capture --seconds 30
```

If you touch the capture or decode path, add or update a fixture under
`tests/fixtures/m2/` (`cargo run -p albion-rust-app --example gen_fixtures`) and
keep the golden dumps in sync.

## Before you open a pull request

Run the exact gate CI uses:

```sh
./scripts/ci.sh
```

which is equivalent to:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo run -p albion-rust-app -- --help
```

Also build the opt-in feature sets you touched:

```sh
cargo clippy -p albion-rust-app --features ui --all-targets -- -D warnings
cargo clippy -p albion-rust-app --features desktop --all-targets -- -D warnings
```

Guidelines:

- Keep diffs focused; one concern per PR.
- Match surrounding style; do not add comments unless they explain a non-obvious
  protocol invariant.
- Write tests with injected clocks and deterministic nonces where applicable.
- Update `README.md` / `docs/PROTOCOL.md` / `docs/DEVIATIONS.md` when behavior or
  the wire format changes, and add a `THIRD_PARTY_NOTICES.md` entry for any
  newly ported MIT source.

## Reporting issues

Include the server (`west`/`east`/`europe`), the command you ran, and the
relevant log lines. If capture produced no rows, mention whether the session
location was known (see README "Packets arrive but no rows").

## Licensing

By contributing you agree that your contributions are licensed under the MIT
License, the same terms as this project (`LICENSE`). Note that the source
includes portions ported from the MIT-licensed `ao-data/albiondata-client`
(attributed in `THIRD_PARTY_NOTICES.md`); do not relicense those portions or
strip their notices.
