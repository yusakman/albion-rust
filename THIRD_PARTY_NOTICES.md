# Third-Party Notices

Albion Rust is MIT-licensed. Portions of its protocol logic are intended to be
ported from the MIT-licensed reference client below, and this notice must be
kept with any such ported code.

## ao-data/albiondata-client

- Source: https://github.com/ao-data/albiondata-client
- License: MIT
- Usage: primary protocol reference for Photon/Protocol18 parsing, event and
  operation tables, market history pairing, and the PoW ingest handshake.
- Ported files:
  - `crates/albion-rust-photon/src/parser.rs` — port of `client/photon/parser.go`
    (packet framing, command headers, CRC, fragment reassembly).
  - `crates/albion-rust-photon/src/deserializer.rs` — port of
    `client/photon/deserializer.go` (Protocol18 type tags and parameter tables).
  - `crates/albion-rust-photon/src/model.rs` — value model and debug formatting
    ported from `client/photon/deserializer.go` and `client/debug_format.go`.
  - `crates/albion-rust-albion/src/code.rs` — operation codes from
    `client/operations.go`.
  - `crates/albion-rust-albion/src/location.rs` — `client/listener.go`
    `normalizeLocationID` and `client/albion_state.go` `IsValidLocation`.
  - `crates/albion-rust-albion/src/model.rs` — market-order model from
    `lib/market.go` and the auction handlers; market-history model from
    `lib/marketHistory.go`; gold-price model from `lib/gold.go`.
  - `crates/albion-rust-albion/src/state.rs` — session state and join/cluster
    handling from `client/albion_state.go`, `client/operation_join.go`, and
    `client/operation_get_game_server_by_cluster.go`.
  - `crates/albion-rust-albion/src/dispatch.rs` — envelope dispatch from
    `client/decode.go`, `client/listener.go`, and the auction handlers
    `client/operation_auction_get_offers.go` /
    `client/operation_auction_get_requests.go`; market-history pairing
    (`opAuctionGetItemAverageStats`) and the `UpdateGold` event.
  - `crates/albion-rust-upload/src/pow.rs` — proof-of-work challenge solving from
    `client/uploader_http_pow.go` (`solvePow`, `toBinaryBytes`, `randomHex`).
  - `crates/albion-rust-upload/src/client.rs` — ingest handshake from
    `client/uploader_http_pow.go` (`getPow`, `uploadWithPow`).
  - `crates/albion-rust-upload/src/payload.rs` — ingest payload models from
    `lib/market.go` (`MarketUpload`, `MarketOrder`), `lib/marketHistory.go`
    (`MarketHistoriesUpload`, `MarketHistory`), and `lib/gold.go`
    (`GoldPriceUpload`).

```
The MIT License (MIT)

Copyright (c) 2017 broderickhyman

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

## Reference only, not copied

- `JPCodeCraft/AlbionDataAvalonia` and `JPCodeCraft/AFMDataClientCore` use a
  custom non-commercial license. No code or assets from these projects are
  copied; they are only referenced for behavioral awareness.
