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
pub mod locations;
pub mod price_check;
pub mod source;

pub use analyze::{CityPrice, Flip, Recommendation, analyze};
pub use board::{Board, BoardSource, CityQuote, Quote, TaxConfig};
pub use build::{
    BoardQuery, BuiltBoard, MarketError, PriceSource, build_board, build_board_with_store,
};
pub use format::format_share;
pub use locations::{city_name, city_or_raw};
pub use price_check::{PriceRow, price_check};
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

/// AODP `@N` suffix for an enchanted item id (0 enchant has no suffix).
#[must_use]
pub fn enchanted_id(item_type_id: &str, enchantment_level: i64) -> String {
    if enchantment_level > 0 {
        format!("{item_type_id}@{enchantment_level}")
    } else {
        item_type_id.to_string()
    }
}

pub fn self_check() {
    let _ = DEFAULT_CITIES.len();
    let _ = enchanted_id("T4_BAG", 2);
}
