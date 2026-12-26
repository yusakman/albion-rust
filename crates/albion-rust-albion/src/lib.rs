//! Albion protocol layer: code tables, dispatch, handlers, and session state.
//!
//! M3 turns the Protocol18 message stream into market-order observations; M5
//! adds market price history (`opAuctionGetItemAverageStats`, op `95`) and gold
//! prices (`opGoldMarketGetAverageInfo`, op `250`). The dispatch/handler logic is
//! a Rust port of the MIT `ao-data/albiondata-client` handlers (`client/decode.go`,
//! `client/operation_auction_get_offers.go`,
//! `client/operation_auction_get_requests.go`, `client/operation_join.go`,
//! `client/operation_get_game_server_by_cluster.go`, `client/listener.go`,
//! `client/albion_state.go`, and the market-history/gold handlers). See
//! `THIRD_PARTY_NOTICES.md`.

pub mod code;
pub mod dedup;
pub mod dispatch;
pub mod location;
pub mod model;
pub mod state;

pub use code::{
    OP_AUCTION_BUY_OFFER, OP_AUCTION_GET_ITEM_AVERAGE_STATS, OP_AUCTION_GET_OFFERS,
    OP_AUCTION_GET_REQUESTS, OP_CLUSTER_LOCATION, OP_GET_GAME_SERVER_BY_CLUSTER,
    OP_GOLD_MARKET_GET_AVERAGE_INFO, OP_JOIN, PARAM_EVENT_CODE, PARAM_GOLD_PRICES,
    PARAM_GOLD_TIMESTAMPS, PARAM_HISTORY_ITEM_AMOUNT, PARAM_HISTORY_ITEM_ID, PARAM_HISTORY_QUALITY,
    PARAM_HISTORY_SILVER_AMOUNT, PARAM_HISTORY_TIMESCALE, PARAM_HISTORY_TIMESTAMP,
    PARAM_MESSAGE_ID, PARAM_OPERATION_CODE, event_name, is_market_histories_response,
    is_market_orders_response, operation_name,
};
pub use dedup::{Deduplicator, fnv1a64_hex};
pub use dispatch::Dispatcher;
pub use location::{
    canonical_city, canonical_location, canonical_market_id, is_known_market_location,
    is_valid_location, normalize_location_id,
};
pub use model::{
    AuctionSource, GoldPricesObservation, HistoryRequest, MarketHistoriesObservation,
    MarketHistoryEntry, MarketOrder, MarketOrdersObservation, Observation, RequestContext,
};
pub use state::{LocationSource, SessionState};

pub fn self_check() {
    let _ = albion_rust_core::ServerId::Asia.numeric();
    let _ = crate::code::OP_AUCTION_GET_OFFERS;
}
