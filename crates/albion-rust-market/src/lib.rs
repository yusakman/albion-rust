//! Cross-city "best price" analysis.
//!
//! Merges local capture observations with the AODP read API (newer per-field
//! value wins) into a [`Board`], then derives buy/sell/flip recommendations and
//! a copy-pasteable summary. All prices are in **silver** (integers); local
//! wire prices (`silver * 10 000`) are converted in [`source`].

pub mod analyze;
pub mod board;
pub mod build;
pub mod format;
pub mod freshness;
pub mod locations;
pub mod price_check;
pub mod source;

pub use analyze::{CityPrice, Flip, Recommendation, analyze};
pub use board::{Board, BoardSource, CityQuote, Quote, TaxConfig};
pub use build::{
    BoardQuery, BuiltBoard, MarketError, PriceSource, build_board, build_board_with_store,
};
pub use format::{format_share, format_share_with, quality_name};
pub use freshness::{
    AgeBucket, Freshness, FreshnessDivergence, FreshnessScope, FreshnessSource, Side,
    adopt_price_check_freshness, age_bucket, board_freshness_samples, freshness, freshness_report,
    latest_by_scope, live_freshness_samples, price_check_freshness_samples,
    report_board_against_live, report_price_check_against_live, short_age,
};
pub use locations::{
    canonical_id, canonical_location, city_name, city_or_raw, is_known_market_id, numeric_id,
};
pub use price_check::{PriceRow, merge_aodp, price_check};
pub use source::{local_quotes, quotes_from_cached, quotes_from_prices, wire_to_silver};

/// The five royal cities plus Brecilien, the default comparison set.
pub const DEFAULT_CITIES: [&str; 6] = [
    "Thetford",
    "Martlock",
    "Bridgewatch",
    "Fort Sterling",
    "Lymhurst",
    "Brecilien",
];

/// Default age after which a local observation stops counting as a live price.
///
/// A day matches the freshness buckets in [`freshness`]: anything older is
/// already shown as stale, so the Best board does not silently mix day-old
/// captures in as if they were live quotes. The store resolves the newest
/// snapshot per `(location, side, …)` slice and a re-observed snapshot advances
/// `last_seen_at`, so a currently listed order stays inside this window.
/// Pass `Duration::ZERO` to disable the cap and keep every location.
pub const DEFAULT_MAX_LOCAL_AGE: std::time::Duration = std::time::Duration::from_secs(86_400);

/// AODP `@N` suffix for an enchanted item id (0 enchant has no suffix).
#[must_use]
pub fn enchanted_id(item_type_id: &str, enchantment_level: i64) -> String {
    if enchantment_level > 0 {
        format!("{item_type_id}@{enchantment_level}")
    } else {
        item_type_id.to_string()
    }
}

/// Split an item id into its base id and optional `@N` enchantment suffix.
///
/// Capture stores enchanted orders as `T6_CAPEITEM_MORGANA@3`, while AODP and
/// users address the base id plus a separate enchantment level. Both forms
/// resolve to the same item through this split.
#[must_use]
pub fn split_enchanted_id(item_type_id: &str) -> (&str, Option<i64>) {
    albion_rust_store::split_enchanted(item_type_id)
}

pub fn self_check() {
    let _ = DEFAULT_CITIES.len();
    let _ = enchanted_id("T4_BAG", 2);
    let _ = split_enchanted_id("T4_BAG@2");
    freshness::self_check();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enchanted_id_round_trips_through_the_split() {
        assert_eq!(enchanted_id("T6_X", 3), "T6_X@3");
        assert_eq!(split_enchanted_id("T6_X@3"), ("T6_X", Some(3)));
        assert_eq!(split_enchanted_id("T6_X"), ("T6_X", None));
        // A non-numeric suffix is part of the id, not an enchantment.
        assert_eq!(split_enchanted_id("T6_X@abc"), ("T6_X@abc", None));
        assert_eq!(split_enchanted_id("@3"), ("@3", None));
    }
}
