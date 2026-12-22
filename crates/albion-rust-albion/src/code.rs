//! Albion operation/event codes used by the market-data handlers.
//!
//! Numeric values mirror the MIT `ao-data/albiondata-client` `client/operations.go`
//! table (`opAuctionGetOffers` = 81, `opAuctionGetRequests` = 82), except
//! `OP_CLUSTER_LOCATION`, which was observed live in the 2026-12-22 capture and
//! is recorded in `docs/PROTOCOL.md` §7.

/// `opJoin`: request/response; the response carries character id/name and location.
pub const OP_JOIN: u16 = 2;
/// `opGetGameServerByCluster`: request/response carrying the current zone/location.
pub const OP_GET_GAME_SERVER_BY_CLUSTER: u16 = 17;
/// `opChangeCluster`: emitted when the client zones; the response carries the new
/// location id in `param 0` (e.g. `"4002"` = Fort Sterling). Pinned to the MIT
/// `ao-data/albiondata-client` `client/operations.go` `OperationType` ordinal
/// (`opChangeCluster` = 41) and confirmed in the 2026-12-22 capture
/// (`docs/PROTOCOL.md` §7).
pub const OP_CHANGE_CLUSTER: u16 = 41;
/// `opAuctionGetOffers`: market sell offers; response carries the order array.
pub const OP_AUCTION_GET_OFFERS: u16 = 81;
/// `opAuctionGetRequests`: market buy requests; response carries the order array.
pub const OP_AUCTION_GET_REQUESTS: u16 = 82;
/// `opAuctionBuyOffer`: buying an offer also returns the refreshed order array.
pub const OP_AUCTION_BUY_OFFER: u16 = 83;
/// `opAuctionGetItemAverageStats`: the in-game price-history fetch.
///
/// Request carries `{1: item id, 2: quality, 3: timescale}` (item id may arrive
/// negative for ids 129..256) plus a `255` message id; the matching response
/// carries three parallel arrays `{0: item amounts, 1: silver amounts,
/// 2: timestamps}`. Observed as op `95` in the 2026-12-22 capture
/// (`docs/PROTOCOL.md` §7); confirm against a fresh capture per game patch.
pub const OP_AUCTION_GET_ITEM_AVERAGE_STATS: u16 = 95;
/// Cluster/location query seen in the 2026-12-22 capture (`docs/PROTOCOL.md` §7),
/// `param 0` = `"<location>@<cluster>"`.
pub const OP_CLUSTER_LOCATION: u16 = 372;

/// `opAuctionGetItemAverageStats` request params.
pub const PARAM_HISTORY_ITEM_ID: u8 = 1;
/// Quality level in an `opAuctionGetItemAverageStats` request.
pub const PARAM_HISTORY_QUALITY: u8 = 2;
/// Timescale (0/1/2) in an `opAuctionGetItemAverageStats` request.
pub const PARAM_HISTORY_TIMESCALE: u8 = 3;

/// Item-amount array in an `opAuctionGetItemAverageStats` response.
pub const PARAM_HISTORY_ITEM_AMOUNT: u8 = 0;
/// Silver-amount array in an `opAuctionGetItemAverageStats` response.
pub const PARAM_HISTORY_SILVER_AMOUNT: u8 = 1;
/// Timestamp array in an `opAuctionGetItemAverageStats` response.
pub const PARAM_HISTORY_TIMESTAMP: u8 = 2;

/// `opGoldMarketGetAverageInfo`: the gold-market price history for
/// `goldprices.ingest`. Gold is an **operation**, not an event; the request
/// primes the query and the matching response carries two parallel arrays
/// `{0: prices, 1: timestamps}` (`{Prices, Timestamps}` payload).
///
/// Pinned from the MIT `ao-data/albiondata-client` `client/operations.go` enum
/// (`opGoldMarketGetAverageInfo`) and confirmed present in the 2026-12-22 capture
/// (op `250`, 6 request/response snapshots). See `docs/PROTOCOL.md` §7.
pub const OP_GOLD_MARKET_GET_AVERAGE_INFO: u16 = 250;
/// Gold-price array in an `opGoldMarketGetAverageInfo` response.
pub const PARAM_GOLD_PRICES: u8 = 0;
/// Timestamp array (ticks) in an `opGoldMarketGetAverageInfo` response.
pub const PARAM_GOLD_TIMESTAMPS: u8 = 1;

/// Injected Albion operation code parameter (see `docs/DEVIATIONS.md`).
pub const PARAM_OPERATION_CODE: u8 = 253;
/// Injected Albion event code parameter.
pub const PARAM_EVENT_CODE: u8 = 252;
/// Request/response correlation id used by the auction handlers.
pub const PARAM_MESSAGE_ID: u8 = 255;

/// True for responses that carry the `MarketOrders []string` array at `param 0`.
#[must_use]
pub fn is_market_orders_response(code: u16) -> bool {
    matches!(
        code,
        OP_AUCTION_GET_OFFERS | OP_AUCTION_GET_REQUESTS | OP_AUCTION_BUY_OFFER
    )
}

/// True for the `opAuctionGetItemAverageStats` response (parallel history arrays).
#[must_use]
pub fn is_market_histories_response(code: u16) -> bool {
    code == OP_AUCTION_GET_ITEM_AVERAGE_STATS
}

/// A best-effort human-readable name for the operations the handlers know about.
#[must_use]
pub fn operation_name(code: u16) -> Option<&'static str> {
    match code {
        OP_JOIN => Some("Join"),
        OP_GET_GAME_SERVER_BY_CLUSTER => Some("GetGameServerByCluster"),
        OP_CHANGE_CLUSTER => Some("ChangeCluster"),
        OP_AUCTION_GET_OFFERS => Some("AuctionGetOffers"),
        OP_AUCTION_GET_REQUESTS => Some("AuctionGetRequests"),
        OP_AUCTION_BUY_OFFER => Some("AuctionBuyOffer"),
        OP_AUCTION_GET_ITEM_AVERAGE_STATS => Some("AuctionGetItemAverageStats"),
        OP_CLUSTER_LOCATION => Some("ClusterLocation"),
        OP_GOLD_MARKET_GET_AVERAGE_INFO => Some("GoldMarketGetAverageInfo"),
        _ => None,
    }
}

/// A best-effort human-readable name for the events the handlers know about.
///
/// No event handler exists yet; bandit (`RedZoneWorldMapEvent`) and festivities
/// (`FestivitiesUpdate`) will be pinned here when ported (`docs/PROTOCOL.md` §9).
#[must_use]
pub fn event_name(_code: u16) -> Option<&'static str> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn market_order_responses_cover_offer_request_and_buy() {
        assert!(is_market_orders_response(OP_AUCTION_GET_OFFERS));
        assert!(is_market_orders_response(OP_AUCTION_GET_REQUESTS));
        assert!(is_market_orders_response(OP_AUCTION_BUY_OFFER));
        assert!(!is_market_orders_response(OP_JOIN));
    }
}
