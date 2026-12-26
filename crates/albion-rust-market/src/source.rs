//! Build [`CityQuote`]s from AODP price rows and from local observations.

use albion_rust_aodp::PriceRow;
use albion_rust_store::{AodpPriceRecord, Store, StoreError};

use crate::board::{Board, CityQuote, Quote};
use crate::locations::canonical_location;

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
            location_id: String::new(),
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
            location_id: String::new(),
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
/// (buy order) per city. Location ids are mapped to city names; unknown ids
/// keep their raw value. When `cities` is non-empty, only entries whose city
/// name or raw location id is listed are kept.
///
/// A city can be captured under two ids (the market zone and the city zone,
/// e.g. `3004`/`3008` both map to Martlock). Those are the same market, so the
/// rows fold into one city quote taking the cheaper ask and the higher bid and
/// keeping the first raw location id for reference.
///
/// Local quotes, plus how many rows were dropped for being older than the
/// `min_observed_at` cutoff so a caller can report the age it saw rather than
/// silently showing an empty board.
#[derive(Debug, Clone, Default)]
pub struct LocalQuotes {
    pub quotes: Vec<CityQuote>,
    /// Rows (not cities) older than the cutoff that were skipped.
    pub skipped_stale: usize,
    /// Newest `last_seen_at` among the skipped rows, so the caller can say how
    /// old the data it is hiding actually was.
    pub newest_skipped_at: Option<i64>,
}

/// **Freshness wins:** for each `(city, side)` the observation with the newest
/// `last_seen_at` determines the side's price; on an equal timestamp the
/// cheaper ask / higher bid is kept. An older row never outranks a newer one,
/// however cheap it is.
///
/// `min_observed_at` is an opt-in cutoff (unix millis): when set, rows older
/// than it are skipped and counted in [`LocalQuotes::skipped_stale`]. Pass
/// `None` to keep everything (the desktop default).
pub fn local_quotes_detailed(
    store: &Store,
    item_type_id: &str,
    quality_level: i64,
    enchantment_level: i64,
    cities: &[String],
    min_observed_at: Option<i64>,
) -> Result<LocalQuotes, StoreError> {
    use std::collections::BTreeMap;

    #[derive(Default)]
    struct Sides {
        ask: Option<(i64, i64)>,
        bid: Option<(i64, i64)>,
        location_id: String,
    }

    /// Keep the newer observation; on a tie keep the cheaper ask.
    fn keep_newest_min(slot: &mut Option<(i64, i64)>, silver: i64, at: i64) {
        match slot {
            Some((price, seen)) if at > *seen || (at == *seen && silver < *price) => {
                *slot = Some((silver, at));
            }
            Some(_) => {}
            None => *slot = Some((silver, at)),
        }
    }

    /// Keep the newer observation; on a tie keep the higher bid.
    fn keep_newest_max(slot: &mut Option<(i64, i64)>, silver: i64, at: i64) {
        match slot {
            Some((price, seen)) if at > *seen || (at == *seen && silver > *price) => {
                *slot = Some((silver, at));
            }
            Some(_) => {}
            None => *slot = Some((silver, at)),
        }
    }

    let orders = store.latest_orders_scoped(item_type_id, quality_level, enchantment_level)?;
    let mut by_city: BTreeMap<String, Sides> = BTreeMap::new();
    let mut skipped_stale = 0usize;
    let mut newest_skipped_at = None;
    for order in orders {
        if min_observed_at.is_some_and(|cutoff| order.last_seen_at < cutoff) {
            skipped_stale += 1;
            newest_skipped_at = newest_skipped_at.max(Some(order.last_seen_at));
            continue;
        }
        let city = canonical_location(&order.location_id);
        if !cities.is_empty()
            && !cities
                .iter()
                .any(|filter| filter == &city || filter == &order.location_id)
        {
            continue;
        }
        let silver = wire_to_silver(order.unit_price_silver);
        let sides = by_city.entry(city).or_default();
        if sides.location_id.is_empty() || order.location_id < sides.location_id {
            sides.location_id.clone_from(&order.location_id);
        }
        match order.auction_type.as_str() {
            "offer" => keep_newest_min(&mut sides.ask, silver, order.last_seen_at),
            "request" => keep_newest_max(&mut sides.bid, silver, order.last_seen_at),
            _ => {}
        }
    }

    let quotes = by_city
        .into_iter()
        .map(|(city, sides)| CityQuote {
            city,
            location_id: sides.location_id,
            quote: Quote {
                best_bid: sides.bid.map(|(price, _)| price),
                best_bid_at: sides.bid.map(|(_, at)| at),
                cheapest_ask: sides.ask.map(|(price, _)| price),
                cheapest_ask_at: sides.ask.map(|(_, at)| at),
            },
        })
        .collect();
    Ok(LocalQuotes {
        quotes,
        skipped_stale,
        newest_skipped_at,
    })
}

/// Aggregate local observations into per-city quotes.
///
/// Thin wrapper over [`local_quotes_detailed`] for callers that only want the
/// quotes; use the detailed form when the age of dropped rows matters.
pub fn local_quotes(
    store: &Store,
    item_type_id: &str,
    quality_level: i64,
    enchantment_level: i64,
    cities: &[String],
    min_observed_at: Option<i64>,
) -> Result<Vec<CityQuote>, StoreError> {
    Ok(local_quotes_detailed(
        store,
        item_type_id,
        quality_level,
        enchantment_level,
        cities,
        min_observed_at,
    )?
    .quotes)
}

/// True when a local capture exists for `city` that is newer than the quote
/// currently shown for that side. A side with no shown timestamp counts as
/// oldest, so a timestamped local capture always wins over an undated one.
#[must_use]
fn local_is_newer(local: &CityQuote, quote: &Quote) -> bool {
    let newer = |local_at: Option<i64>, shown_at: Option<i64>| match (local_at, shown_at) {
        (Some(local_at), Some(shown_at)) => local_at > shown_at,
        (Some(_), None) => true,
        _ => false,
    };
    newer(local.quote.cheapest_ask_at, quote.cheapest_ask_at)
        || newer(local.quote.best_bid_at, quote.best_bid_at)
}

/// Cities whose merged board quote is not the newest local capture we hold.
///
/// The board merges AODP and local by timestamp, so an AODP row stamped later
/// (e.g. a neighbouring city's capture) can keep an older AODP side on screen
/// even though our capture just saw a different price. Callers re-fetch AODP
/// (or rebuild) and compare: if the result still differs, the board is stale-
/// free and the loop stops.
#[must_use]
pub fn stale_cities(board: &Board, local: &[CityQuote]) -> Vec<String> {
    let mut stale = Vec::new();
    for city_quote in local {
        let Some(shown) = board
            .quotes
            .iter()
            .find(|entry| entry.city == city_quote.city)
        else {
            continue;
        };
        if local_is_newer(city_quote, &shown.quote) && !stale.contains(&city_quote.city) {
            stale.push(city_quote.city.clone());
        }
    }
    stale.sort();
    stale
}

#[cfg(test)]
mod tests {
    use super::*;
    use albion_rust_albion::{AuctionSource, Observation};
    use albion_rust_core::ServerId;

    use crate::board::BoardSource;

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

    /// The market zone (`3004`) and the city zone (`3008`) both map to Martlock
    /// and observe the same market: their rows fold into one quote taking the
    /// cheaper ask and the higher bid instead of listing Martlock twice.
    #[test]
    fn folds_two_locations_of_the_same_city_into_one_quote() {
        let mut store = Store::open_in_memory().expect("open");
        let observation = Observation::MarketOrders(albion_rust_albion::MarketOrdersObservation {
            source: AuctionSource::Offers,
            server_id: None,
            location_id: "3004".to_string(),
            context: None,
            snapshot_hash: "h".to_string(),
            orders: vec![
                albion_rust_albion::MarketOrder {
                    id: 1,
                    item_type_id: "T5_HEAD_LEATHER_FEY@3".to_string(),
                    location_id: Some("3004".to_string()),
                    quality_level: Some(2),
                    enchantment_level: Some(3),
                    unit_price_silver: 5_799_990_000,
                    amount: 1,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                },
                albion_rust_albion::MarketOrder {
                    id: 2,
                    item_type_id: "T5_HEAD_LEATHER_FEY@3".to_string(),
                    location_id: Some("3008".to_string()),
                    quality_level: Some(2),
                    enchantment_level: Some(3),
                    unit_price_silver: 6_000_000_000,
                    amount: 1,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                },
                albion_rust_albion::MarketOrder {
                    id: 3,
                    item_type_id: "T5_HEAD_LEATHER_FEY@3".to_string(),
                    location_id: Some("3008".to_string()),
                    quality_level: Some(2),
                    enchantment_level: Some(3),
                    unit_price_silver: 900_000_000,
                    amount: 1,
                    auction_type: "request".to_string(),
                    ..Default::default()
                },
                albion_rust_albion::MarketOrder {
                    id: 4,
                    item_type_id: "T5_HEAD_LEATHER_FEY@3".to_string(),
                    location_id: Some("3004".to_string()),
                    quality_level: Some(2),
                    enchantment_level: Some(3),
                    unit_price_silver: 800_000_000,
                    amount: 1,
                    auction_type: "request".to_string(),
                    ..Default::default()
                },
            ],
        });
        store.insert_observations(&[observation], 1_000).unwrap();
        let quotes = local_quotes(&store, "T5_HEAD_LEATHER_FEY", 2, 3, &[], None).unwrap();
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].city, "Martlock");
        assert_eq!(quotes[0].location_id, "3004");
        assert_eq!(quotes[0].quote.cheapest_ask, Some(579_999));
        assert_eq!(quotes[0].quote.best_bid, Some(90_000));
    }

    /// Bank and market zone ids of one city fold into a single quote, using
    /// the same canonical city key as the price checker.
    #[test]
    fn folds_bank_and_market_zone_ids_from_the_store() {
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
                    location_id: Some("0006".to_string()),
                    unit_price_silver: 910_000,
                    amount: 5,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                },
                albion_rust_albion::MarketOrder {
                    id: 2,
                    item_type_id: "T4_SOUL".to_string(),
                    location_id: Some("0007".to_string()),
                    unit_price_silver: 900_000,
                    amount: 1,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                },
            ],
        });
        store.insert_observations(&[observation], 1_000).unwrap();
        let quotes = local_quotes(&store, "T4_SOUL", 0, 0, &[], None).unwrap();
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].city, "Thetford");
        assert_eq!(quotes[0].quote.cheapest_ask, Some(90));
        assert_eq!(quotes[0].quote.best_bid, None);
    }

    /// An unknown location id keeps its raw id as the city label and is kept
    /// when no city filter is set, instead of vanishing from the board.
    #[test]
    fn unknown_location_id_is_kept_without_a_filter() {
        let mut store = Store::open_in_memory().expect("open");
        let observation = Observation::MarketOrders(albion_rust_albion::MarketOrdersObservation {
            source: AuctionSource::Offers,
            server_id: None,
            location_id: "4008".to_string(),
            context: None,
            snapshot_hash: "h".to_string(),
            orders: vec![albion_rust_albion::MarketOrder {
                id: 1,
                item_type_id: "T5_CAPEITEM_SMUGGLER@3".to_string(),
                location_id: Some("4008".to_string()),
                quality_level: Some(4),
                enchantment_level: Some(3),
                unit_price_silver: 2_999_980_000,
                amount: 1,
                auction_type: "offer".to_string(),
                ..Default::default()
            }],
        });
        store.insert_observations(&[observation], 1_000).unwrap();
        let quotes = local_quotes(&store, "T5_CAPEITEM_SMUGGLER", 4, 3, &[], None).unwrap();
        assert_eq!(quotes.len(), 1);
        assert_eq!(quotes[0].city, "4008");
        assert_eq!(quotes[0].location_id, "4008");
        assert_eq!(quotes[0].quote.cheapest_ask, Some(299_998));
    }

    fn timed_city(city: &str, ask: Option<(i64, i64)>, bid: Option<(i64, i64)>) -> CityQuote {
        CityQuote {
            city: city.to_string(),
            location_id: String::new(),
            quote: Quote {
                cheapest_ask: ask.map(|(price, _)| price),
                cheapest_ask_at: ask.map(|(_, at)| at),
                best_bid: bid.map(|(price, _)| price),
                best_bid_at: bid.map(|(_, at)| at),
            },
        }
    }

    #[test]
    fn stale_cities_reports_locations_with_newer_local_captures() {
        let board = Board::from_quotes(
            "T4_SOUL",
            1,
            0,
            ServerId::Asia,
            BoardSource::Merged,
            9_000,
            vec![
                timed_city("Martlock", Some((385, 5_000)), Some((357, 5_000))),
                timed_city("Bridgewatch", Some((448, 8_000)), Some((381, 8_000))),
            ],
        );

        let local = vec![
            timed_city("Martlock", Some((374, 8_400)), Some((372, 8_500))),
            timed_city("Bridgewatch", Some((448, 7_000)), Some((381, 7_000))),
        ];

        assert_eq!(stale_cities(&board, &local), vec!["Martlock".to_string()]);
    }

    #[test]
    fn stale_cities_is_empty_when_local_is_older_or_equal() {
        let board = Board::from_quotes(
            "T4_SOUL",
            1,
            0,
            ServerId::Asia,
            BoardSource::Merged,
            9_000,
            vec![timed_city(
                "Martlock",
                Some((374, 8_400)),
                Some((372, 8_500)),
            )],
        );

        let local = vec![timed_city(
            "Martlock",
            Some((374, 8_400)),
            Some((372, 8_500)),
        )];

        assert!(stale_cities(&board, &local).is_empty());
    }

    /// Freshness wins at the board quote level too: a newer (more expensive)
    /// observation sets the side's price; the older cheap row is ignored.
    #[test]
    fn local_quotes_pick_the_newest_observation_not_the_cheapest() {
        let mut store = Store::open_in_memory().expect("open");
        let snapshot = |id, wire: i64| {
            Observation::MarketOrders(albion_rust_albion::MarketOrdersObservation {
                source: AuctionSource::Offers,
                server_id: None,
                location_id: "0007".to_string(),
                context: None,
                snapshot_hash: format!("h{id}"),
                orders: vec![albion_rust_albion::MarketOrder {
                    id,
                    item_type_id: "T4_SOUL".to_string(),
                    location_id: Some("0007".to_string()),
                    unit_price_silver: wire,
                    amount: 1,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                }],
            })
        };
        store
            .insert_observations(&[snapshot(1, 910_000)], 1_000)
            .unwrap();
        store
            .insert_observations(&[snapshot(2, 2_000_000)], 5_000)
            .unwrap();

        let quotes = local_quotes(&store, "T4_SOUL", 0, 0, &[], None).unwrap();
        assert_eq!(quotes.len(), 1);
        assert_eq!(
            quotes[0].quote.cheapest_ask,
            Some(200),
            "the newest observation sets the ask, not the older cheaper row"
        );
        assert_eq!(quotes[0].quote.cheapest_ask_at, Some(5_000));
    }

    #[test]
    fn quote_union_prefers_the_newer_observation() {
        let older = Quote {
            best_bid: Some(70),
            best_bid_at: Some(1_000),
            cheapest_ask: Some(90),
            cheapest_ask_at: Some(1_000),
        };
        let newer = Quote {
            best_bid: Some(75),
            best_bid_at: Some(5_000),
            cheapest_ask: Some(95),
            cheapest_ask_at: Some(5_000),
        };
        let merged = older.clone().union(newer.clone());
        assert_eq!(merged.cheapest_ask, Some(95));
        assert_eq!(merged.cheapest_ask_at, Some(5_000));
        assert_eq!(merged.best_bid, Some(75));
        assert_eq!(merged.best_bid_at, Some(5_000));
    }
}
