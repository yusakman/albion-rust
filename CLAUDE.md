# Albion Rust — Claude Code notes

This repository's agent and contributor conventions live in
[`AGENTS.md`](AGENTS.md). Read that file before making changes; it covers the
workspace crates, optional features, code rules, docs expectations, the full
verify gate, and known gotchas.

Quick pointers:

- Verify gate: `./scripts/ci.sh` plus the opt-in feature clippy commands in
  `AGENTS.md` § "Verify".
- Release: tagged `v*` pushes run `.github/workflows/release.yml` and publish a
  portable Windows zip to GitHub Releases (`docs/DEVIATIONS.md` § "Distribution
  and installer").
- Desktop builds open the `ui` window when run with no subcommand.
- Do not commit unless the user explicitly asks; do not commit `*.db`,
  `*.pcap*`, `PLAN.md`, or local session notes.
- Behavior or wire-format changes must update `docs/PROTOCOL.md` /
  `docs/DEVIATIONS.md` and `README.md` in the same change.
