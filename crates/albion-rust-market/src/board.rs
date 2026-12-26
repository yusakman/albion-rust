//! Board types: per-city quotes, merge, and the market-tax model.

use std::cmp::Ordering;

use albion_rust_core::ServerId;

/// Where a board's prices came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoardSource {
    Aodp,
    Local,
    Merged,
}

impl BoardSource {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Aodp => "aodp",
            Self::Local => "local",
            Self::Merged => "merged",
        }
    }
}

/// One side of a city's market: the interesting prices and their timestamps
/// (unix millis), in silver.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Quote {
    /// Highest buy order (what you must beat to place a winning buy order).
    pub best_bid: Option<i64>,
    pub best_bid_at: Option<i64>,
    /// Cheapest sell listing (instant-buy price).
    pub cheapest_ask: Option<i64>,
    pub cheapest_ask_at: Option<i64>,
}

impl Quote {
    /// Merge two quotes, keeping the newer value per side (missing timestamps
    /// are treated as oldest).
    #[must_use]
    pub fn merge(self, other: Self) -> Self {
        let (best_bid, best_bid_at) = newer(
            self.best_bid,
            self.best_bid_at,
            other.best_bid,
            other.best_bid_at,
        );
        let (cheapest_ask, cheapest_ask_at) = newer(
            self.cheapest_ask,
            self.cheapest_ask_at,
            other.cheapest_ask,
            other.cheapest_ask_at,
        );
        Self {
            best_bid,
            best_bid_at,
            cheapest_ask,
            cheapest_ask_at,
        }
    }

    /// Fold two quotes for the same market (the two location ids a city can be
    /// captured under, which observe the same order book).
    ///
    /// **Freshness wins:** each side comes from the quote with the newer
    /// timestamp; only an equal timestamp falls back to the better price (the
    /// cheaper ask / higher bid). A missing timestamp counts as oldest.
    #[must_use]
    pub fn union(self, other: Self) -> Self {
        let (cheapest_ask, cheapest_ask_at) = newest_or_better(
            self.cheapest_ask,
            self.cheapest_ask_at,
            other.cheapest_ask,
            other.cheapest_ask_at,
            Ordering::Less,
        );
        let (best_bid, best_bid_at) = newest_or_better(
            self.best_bid,
            self.best_bid_at,
            other.best_bid,
            other.best_bid_at,
            Ordering::Greater,
        );
        Self {
            best_bid,
            best_bid_at,
            cheapest_ask,
            cheapest_ask_at,
        }
    }
}

/// Pick the newer side; on an equal timestamp pick the better price
/// (`prefer == Ordering::Less` keeps the cheaper ask, `Greater` the higher bid).
/// A missing timestamp counts as oldest, so a timestamped side always wins.
fn newest_or_better(
    value_a: Option<i64>,
    at_a: Option<i64>,
    value_b: Option<i64>,
    at_b: Option<i64>,
    prefer: Ordering,
) -> (Option<i64>, Option<i64>) {
    match (value_a, value_b) {
        (Some(price_a), Some(price_b)) => {
            let a_at = at_a.unwrap_or(i64::MIN);
            let b_at = at_b.unwrap_or(i64::MIN);
            let a_wins = match b_at.cmp(&a_at) {
                Ordering::Greater => false,
                Ordering::Less => true,
                Ordering::Equal => price_a.cmp(&price_b) == prefer,
            };
            if a_wins {
                (Some(price_a), at_a)
            } else {
                (Some(price_b), at_b)
            }
        }
        (Some(_), None) => (value_a, at_a),
        (None, Some(_)) => (value_b, at_b),
        (None, None) => (None, None),
    }
}

fn newer(
    value_a: Option<i64>,
    at_a: Option<i64>,
    value_b: Option<i64>,
    at_b: Option<i64>,
) -> (Option<i64>, Option<i64>) {
    match (value_a, value_b) {
        (Some(_), None) => (value_a, at_a),
        (None, Some(_)) => (value_b, at_b),
        (Some(_), Some(_)) => {
            if at_b.unwrap_or(i64::MIN) > at_a.unwrap_or(i64::MIN) {
                (value_b, at_b)
            } else {
                (value_a, at_a)
            }
        }
        (None, None) => (None, None),
    }
}

/// Prices for one city, tagged with the city name.
///
/// `location_id` is the raw local location id this city's best sides came from
/// (`3004`, `0007`, ...), or empty when only AODP supplied them. A city can be
/// captured under two ids (the market zone and the city zone, e.g. `3004` and
/// `3008` both map to Martlock); those are the same market, so they fold into
/// one city row that keeps the best side of each.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CityQuote {
    pub city: String,
    pub location_id: String,
    pub quote: Quote,
}

impl CityQuote {
    #[must_use]
    pub fn new(city: impl Into<String>) -> Self {
        Self {
            city: city.into(),
            location_id: String::new(),
            quote: Quote::default(),
        }
    }
}

/// A cross-city price board for one item identity.
#[derive(Debug, Clone)]
pub struct Board {
    pub item_type_id: String,
    pub quality_level: i64,
    pub enchantment_level: i64,
    pub server: ServerId,
    pub source: BoardSource,
    pub generated_at: i64,
    /// Sorted by city name.
    pub quotes: Vec<CityQuote>,
}

impl Board {
    /// Merge local and AODP quotes into one board (newer value per side wins).
    ///
    /// Rows are keyed by city name. The two location ids one city can be
    /// captured under are the same market, so their local quotes fold via
    /// [`Quote::union`] (cheaper ask, higher bid); the AODP city quote then
    /// merges on top keeping whichever side is newer.
    #[must_use]
    pub fn merge(
        item_type_id: impl Into<String>,
        quality_level: i64,
        enchantment_level: i64,
        server: ServerId,
        generated_at: i64,
        aodp: Vec<CityQuote>,
        local: Vec<CityQuote>,
    ) -> Self {
        let mut by_city: std::collections::BTreeMap<String, CityQuote> =
            std::collections::BTreeMap::new();
        for quote in local {
            match by_city.get_mut(&quote.city) {
                Some(existing) => {
                    existing.quote = existing.quote.clone().union(quote.quote);
                    if existing.location_id.is_empty() {
                        existing.location_id = quote.location_id;
                    }
                }
                None => {
                    by_city.insert(quote.city.clone(), quote);
                }
            }
        }
        for quote in aodp {
            match by_city.get_mut(&quote.city) {
                Some(existing) => {
                    existing.quote = existing.quote.clone().merge(quote.quote);
                }
                None => {
                    by_city.insert(quote.city.clone(), quote);
                }
            }
        }
        let quotes = by_city.into_values().collect();
        Self {
            item_type_id: item_type_id.into(),
            quality_level,
            enchantment_level,
            server,
            source: BoardSource::Merged,
            generated_at,
            quotes,
        }
    }

    /// A board from a single source.
    #[must_use]
    pub fn from_quotes(
        item_type_id: impl Into<String>,
        quality_level: i64,
        enchantment_level: i64,
        server: ServerId,
        source: BoardSource,
        generated_at: i64,
        quotes: Vec<CityQuote>,
    ) -> Self {
        Self {
            item_type_id: item_type_id.into(),
            quality_level,
            enchantment_level,
            server,
            source,
            generated_at,
            quotes,
        }
    }
}

/// Market fee model. Defaults are Albion's current rates; `premium` selects the
/// sales-tax rate (premium 4%, free-to-play 8%). **Verify these before relying
/// on the net-profit numbers.**
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TaxConfig {
    pub premium: bool,
    pub setup_fee_pct: f64,
    pub sales_tax_pct: f64,
}

pub const DEFAULT_SETUP_FEE_PCT: f64 = 2.5;
pub const PREMIUM_SALES_TAX_PCT: f64 = 4.0;
pub const FREE_TO_PLAY_SALES_TAX_PCT: f64 = 8.0;

impl TaxConfig {
    #[must_use]
    pub fn premium() -> Self {
        Self {
            premium: true,
            setup_fee_pct: DEFAULT_SETUP_FEE_PCT,
            sales_tax_pct: PREMIUM_SALES_TAX_PCT,
        }
    }

    #[must_use]
    pub fn free_to_play() -> Self {
        Self {
            premium: false,
            setup_fee_pct: DEFAULT_SETUP_FEE_PCT,
            sales_tax_pct: FREE_TO_PLAY_SALES_TAX_PCT,
        }
    }

    /// Total percentage deducted from a sale (setup fee + sales tax).
    #[must_use]
    pub fn total_pct(self) -> f64 {
        self.setup_fee_pct + self.sales_tax_pct
    }

    /// Fees charged on a listing sold for `price` silver.
    #[must_use]
    pub fn fee_on(self, price: i64) -> i64 {
        (price as f64 * self.total_pct() / 100.0).round() as i64
    }
}

impl Default for TaxConfig {
    fn default() -> Self {
        Self::premium()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_prefers_newer_side_values() {
        let a = Quote {
            best_bid: Some(100),
            best_bid_at: Some(1_000),
            cheapest_ask: Some(200),
            cheapest_ask_at: Some(1_000),
        };
        let b = Quote {
            best_bid: Some(90),
            best_bid_at: Some(2_000),
            cheapest_ask: Some(250),
            cheapest_ask_at: Some(500),
        };
        let merged = a.merge(b);
        // bid: b is newer -> 90; ask: a is newer -> 200.
        assert_eq!(merged.best_bid, Some(90));
        assert_eq!(merged.best_bid_at, Some(2_000));
        assert_eq!(merged.cheapest_ask, Some(200));
    }

    #[test]
    fn merge_keeps_side_when_other_is_missing() {
        let a = Quote {
            best_bid: None,
            best_bid_at: None,
            cheapest_ask: Some(200),
            cheapest_ask_at: Some(1_000),
        };
        let b = Quote {
            best_bid: Some(90),
            best_bid_at: None,
            cheapest_ask: None,
            cheapest_ask_at: None,
        };
        let merged = a.merge(b);
        assert_eq!(merged.best_bid, Some(90));
        assert_eq!(merged.cheapest_ask, Some(200));
    }

    #[test]
    fn tax_rates_and_fees() {
        let premium = TaxConfig::premium();
        assert_eq!(premium.total_pct(), 6.5);
        assert_eq!(premium.fee_on(1_000), 65);
        let f2p = TaxConfig::free_to_play();
        assert_eq!(f2p.total_pct(), 10.5);
        assert_eq!(f2p.fee_on(1_000), 105);
    }

    #[test]
    fn board_merge_sorts_and_combines_cities() {
        let aodp = vec![CityQuote {
            city: "Thetford".to_string(),
            location_id: String::new(),
            quote: Quote {
                best_bid: Some(80),
                best_bid_at: Some(1_000),
                cheapest_ask: Some(90),
                cheapest_ask_at: Some(1_000),
            },
        }];
        let local = vec![
            CityQuote {
                city: "Thetford".to_string(),
                location_id: "0007".to_string(),
                quote: Quote {
                    best_bid: Some(70),
                    best_bid_at: Some(3_000),
                    cheapest_ask: None,
                    cheapest_ask_at: None,
                },
            },
            CityQuote {
                city: "Martlock".to_string(),
                location_id: "3004".to_string(),
                quote: Quote {
                    best_bid: None,
                    best_bid_at: None,
                    cheapest_ask: Some(120),
                    cheapest_ask_at: Some(2_000),
                },
            },
        ];
        let board = Board::merge("T4_SOUL", 1, 0, ServerId::Asia, 5_000, aodp, local);
        assert_eq!(board.source, BoardSource::Merged);
        assert_eq!(board.quotes.len(), 2);
        assert_eq!(board.quotes[0].city, "Martlock");
        assert_eq!(board.quotes[1].city, "Thetford");
        assert_eq!(board.quotes[1].quote.best_bid, Some(70));
        assert_eq!(board.quotes[1].quote.cheapest_ask, Some(90));
    }
}
