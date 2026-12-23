//! Build [`CityQuote`]s from AODP price rows and from local observations.

use albion_rust_aodp::PriceRow;
use albion_rust_store::{AodpPriceRecord, Store, StoreError};

use crate::board::{CityQuote, Quote};
use crate::locations::city_or_raw;

/// Local wire prices are `silver * 10 000`.
const WIRE_SCALE: i64 = 10_000;

/// Convert a local wire unit price (`silver * 10 000`) to silver.
#[must_use]
pub fn wire_to_silver(wire: i64) -> i64 {
    ((wire as f64) / (WIRE_SCALE as f64)).round() as i64
}

/// Convert AODP/`/prices` rows for `quality` into per-city quotes.
///
/// When `cities` is non-empty, only those city names are kept.
#[must_use]
pub fn quotes_from_prices(rows: &[PriceRow], quality: i64, cities: &[String]) -> Vec<CityQuote> {
    let mut quotes: Vec<CityQuote> = rows
        .iter()
        .filter(|row| row.quality == quality)
        .filter(|row| cities.is_empty() || cities.iter().any(|c| c == &row.city))
        .map(|row| CityQuote {
            city: row.city.clone(),
            quote: Quote {
                best_bid: row.best_bid(),
                best_bid_at: row.best_bid_at(),
                cheapest_ask: row.cheapest_ask(),
                cheapest_ask_at: row.cheapest_ask_at(),
            },
        })
        .collect();
    quotes.sort_by(|a, b| a.city.cmp(&b.city));
    quotes
}

/// Build per-city quotes from cached AODP records (as stored in the store).
///
/// When `cities` is non-empty, only those city names are kept.
#[must_use]
pub fn quotes_from_cached(records: &[AodpPriceRecord], cities: &[String]) -> Vec<CityQuote> {
    let mut quotes: Vec<CityQuote> = records
        .iter()
        .filter(|record| cities.is_empty() || cities.iter().any(|c| c == &record.location_id))
        .map(|record| CityQuote {
            city: record.location_id.clone(),
            quote: Quote {
                best_bid: (record.buy_price_max > 0).then_some(record.buy_price_max),
                best_bid_at: record
                    .buy_price_max_date
                    .as_deref()
                    .and_then(albion_rust_aodp::parse_price_date),
                cheapest_ask: (record.sell_price_min > 0).then_some(record.sell_price_min),
                cheapest_ask_at: record
                    .sell_price_min_date
                    .as_deref()
                    .and_then(albion_rust_aodp::parse_price_date),
            },
        })
        .collect();
    quotes.sort_by(|a, b| a.city.cmp(&b.city));
    quotes
}

/// Aggregate local observations into per-city quotes.
/// `ask` is the cheapest `offer` (listing) and `bid` the highest `request`
/// (buy order) per location. Location ids are mapped to city names; unknown ids
/// keep their raw value. When `cities` is non-empty, only those names are kept.
///
/// `min_observed_at` drops observations older than that cutoff (unix millis):
/// capture keeps the first `observed_at` of a repeated snapshot, so a delisted
/// order would otherwise stay the cheapest forever. Pass `None` to keep
/// everything.
pub fn local_quotes(
    store: &Store,
    item_type_id: &str,
    quality_level: i64,
    enchantment_level: i64,
    cities: &[String],
    min_observed_at: Option<i64>,
) -> Result<Vec<CityQuote>, StoreError> {
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Sides {
        ask: Option<(i64, i64)>,
        bid: Option<(i64, i64)>,
    }

    let orders = store.latest_orders_scoped(item_type_id, quality_level, enchantment_level)?;
    let mut by_city: BTreeMap<String, Sides> = BTreeMap::new();
    for order in orders {
        if min_observed_at.is_some_and(|cutoff| order.observed_at < cutoff) {
            continue;
        }
        let city = city_or_raw(&order.location_id);
        if !cities.is_empty() && !cities.iter().any(|c| c == &city) {
            continue;
        }
        let silver = wire_to_silver(order.unit_price_silver);
        let sides = by_city.entry(city).or_default();
        match order.auction_type.as_str() {
            "offer" if sides.ask.is_none_or(|(price, _)| silver < price) => {
                sides.ask = Some((silver, order.observed_at));
            }
            "request" if sides.bid.is_none_or(|(price, _)| silver > price) => {
                sides.bid = Some((silver, order.observed_at));
            }
            _ => {}
        }
    }

    Ok(by_city
        .into_iter()
        .map(|(city, sides)| CityQuote {
            city,
            quote: Quote {
                best_bid: sides.bid.map(|(price, _)| price),
                best_bid_at: sides.bid.map(|(_, at)| at),
                cheapest_ask: sides.ask.map(|(price, _)| price),
                cheapest_ask_at: sides.ask.map(|(_, at)| at),
            },
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use albion_rust_albion::{AuctionSource, Observation};

    fn price_row(city: &str, quality: i64, ask: i64, bid: i64) -> PriceRow {
        PriceRow {
            item_id: "T4_SOUL".to_string(),
            city: city.to_string(),
            quality,
            sell_price_min: ask,
            sell_price_min_date: "2026-12-22T13:40:00".to_string(),
            sell_price_max: 0,
            sell_price_max_date: "0001-01-01T00:00:00".to_string(),
            buy_price_min: 0,
            buy_price_min_date: "0001-01-01T00:00:00".to_string(),
            buy_price_max: bid,
            buy_price_max_date: "2026-12-22T13:40:00".to_string(),
        }
    }

    #[test]
    fn wire_is_converted_to_silver() {
        assert_eq!(wire_to_silver(910_000), 91);
        assert_eq!(wire_to_silver(0), 0);
        assert_eq!(wire_to_silver(12_340), 1);
    }

    #[test]
    fn quotes_from_prices_filter_by_quality_and_city() {
        let rows = vec![
            price_row("Thetford", 1, 92, 83),
            price_row("Thetford", 2, 0, 0),
            price_row("Brecilien", 1, 67, 66),
        ];
        let all = quotes_from_prices(&rows, 1, &[]);
        assert_eq!(all.len(), 2);
        let only = quotes_from_prices(&rows, 1, &["Thetford".to_string()]);
        assert_eq!(only.len(), 1);
        assert_eq!(only[0].city, "Thetford");
        assert_eq!(only[0].quote.cheapest_ask, Some(92));
        assert_eq!(only[0].quote.best_bid, Some(83));
    }

    #[test]
    fn quotes_from_cached_maps_prices_and_dates() {
        let records = vec![
            AodpPriceRecord {
                server_id: 2,
                item_type_id: "T4_SOUL".to_string(),
                quality_level: 1,
                location_id: "Thetford".to_string(),
                sell_price_min: 92,
                sell_price_min_date: Some("2026-12-22T13:40:00".to_string()),
                buy_price_max: 83,
                buy_price_max_date: Some("2026-12-22T13:40:00".to_string()),
                fetched_at: 1,
            },
            AodpPriceRecord {
                server_id: 2,
                item_type_id: "T4_SOUL".to_string(),
                quality_level: 1,
                location_id: "Brecilien".to_string(),
                sell_price_min: 0,
                sell_price_min_date: None,
                buy_price_max: 0,
                buy_price_max_date: None,
                fetched_at: 1,
            },
        ];
        let quotes = quotes_from_cached(&records, &[]);
        assert_eq!(quotes.len(), 2);
        assert_eq!(quotes[0].city, "Brecilien");
        assert_eq!(quotes[0].quote.cheapest_ask, None);
        assert_eq!(quotes[1].city, "Thetford");
        assert_eq!(quotes[1].quote.cheapest_ask, Some(92));
        assert_eq!(quotes[1].quote.best_bid, Some(83));
        assert!(quotes[1].quote.cheapest_ask_at.is_some());
    }

    #[test]
    fn local_quotes_aggregate_min_ask_and_max_bid() {
        let mut store = Store::open_in_memory().expect("open");
        let observation = Observation::MarketOrders(albion_rust_albion::MarketOrdersObservation {
            source: AuctionSource::Offers,
            server_id: None,
            location_id: "0007".to_string(),
            context: None,
            snapshot_hash: "h".to_string(),
            orders: vec![
                albion_rust_albion::MarketOrder {
                    id: 1,
                    item_type_id: "T4_SOUL".to_string(),
                    location_id: Some("0007".to_string()),
                    unit_price_silver: 940_000,
                    amount: 10,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                },
                albion_rust_albion::MarketOrder {
                    id: 2,
                    item_type_id: "T4_SOUL".to_string(),
                    location_id: Some("0007".to_string()),
                    unit_price_silver: 910_000,
                    amount: 5,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                },
                albion_rust_albion::MarketOrder {
                    id: 3,
                    item_type_id: "T4_SOUL".to_string(),
                    location_id: Some("0007".to_string()),
                    unit_price_silver: 800_000,
                    amount: 3,
                    auction_type: "request".to_string(),
                    ..Default::default()
                },
            ],
        });
        store.insert_observations(&[observation], 1_000).unwrap();
        let quotes = local_quotes(&store, "T4_SOUL", 0, 0, &[], None).unwrap();
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].city, "Thetford");
        assert_eq!(quotes[0].quote.cheapest_ask, Some(91));
        assert_eq!(quotes[0].quote.best_bid, Some(80));
    }
}
