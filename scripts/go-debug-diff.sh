#!/usr/bin/env bash
#
# Compare our `dump-packet` canonical output against the Go client's `-debug`
# dump for the same capture, or regenerate a golden file from the Go client.
#
# Usage:
#   scripts/go-debug-diff.sh <capture.pcap> [golden.debug.txt]
#
# With a golden path, the normalized Go dump is written there (a `#` comment
# header is added) and the script then reports whether our output matches.
#
# Environment:
#   ALBIONDATA_CLIENT_BIN  path to a built albiondata-client binary
#   ALBIONDATA_CLIENT_SRC  path to a source checkout to build with `go build`
#   ALBION_RUST_BIN        our binary (default: target/debug/albion-rust)
#
# The Go client logs via logrus with ANSI colors and a quoted `msg=` field, so
# the normalization below strips ANSI, extracts the message, unescapes the
# quoted string, and removes the human-readable operation/event name token
# (`[51]AuctionGetOffers` -> `[51]`) so the two dumps are comparable. We do not
# tabulate operation/event names yet; see docs/DEVIATIONS.md.

set -euo pipefail

pcap="${1:-}"
golden="${2:-}"

if [[ -z "$pcap" ]]; then
  echo "usage: $0 <capture.pcap> [golden.debug.txt]" >&2
  exit 2
fi

ours="${ALBION_RUST_BIN:-target/debug/albion-rust}"

go_client() {
  if [[ -n "${ALBIONDATA_CLIENT_BIN:-}" ]]; then
    echo "$ALBIONDATA_CLIENT_BIN"
  elif [[ -n "${ALBIONDATA_CLIENT_SRC:-}" ]]; then
    ( cd "$ALBIONDATA_CLIENT_SRC" && go build -o /tmp/albiondata-client . >/dev/null 2>&1 )
    echo /tmp/albiondata-client
  elif command -v albiondata-client >/dev/null 2>&1; then
    command -v albiondata-client
  else
    echo "error: albiondata-client binary not found; set ALBIONDATA_CLIENT_BIN or ALBIONDATA_CLIENT_SRC" >&2
    exit 3
  fi
}

normalize_go() {
  sed -e 's/\x1b\[[0-9;]*m//g' \
    | grep -E '(OperationRequest|OperationResponse|EventDataType): \[' || true
}

normalize_common() {
  sed -E \
    -e 's/\\"/"/g' \
    -e 's/^.*(OperationRequest:|OperationResponse:|EventDataType:) /\1 /' \
    -e 's/^((OperationRequest|OperationResponse|EventDataType): \[[0-9]+\])[^ ]*/\1/' \
    -e 's/"[[:space:]]*$//' \
    -e 's/[[:space:]]+$//'
}

bin="$(go_client)"
raw="$(mktemp)"
trap 'rm -f "$raw"' EXIT

"$bin" -o "$pcap" -d -debug >"$raw" 2>&1 || true

# Drop the separate return-code line the Go client emits when rc != 0; our
# canonical line omits rc (return codes remain available in --json output).
go_norm="$(normalize_go <"$raw" | grep -v -E 'OperationResponse: rc=' | normalize_common)"
rust_norm="$("$ours" dump-packet "$pcap" --canonical | normalize_common)"

if [[ -n "$golden" ]]; then
  {
    echo "# generated from albiondata-client -debug via scripts/go-debug-diff.sh"
    printf '%s\n' "$go_norm"
  } >"$golden"
  echo "wrote $golden"
fi

if [[ "$go_norm" == "$rust_norm" ]]; then
  echo "match: $(printf '%s\n' "$rust_norm" | grep -c . ) lines"
  exit 0
fi

echo "MISMATCH between Go -debug and albion-rust dump-packet:" >&2
diff <(printf '%s\n' "$go_norm") <(printf '%s\n' "$rust_norm") >&2 || true
exit 1
