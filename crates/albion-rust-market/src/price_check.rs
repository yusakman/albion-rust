//! Per-city best-order rows for the price checker.
//!
//! Aggregates the latest local orders for one item into, per
//! `(quality, enchantment, city)`, the best sell order (cheapest listing, the
//! price you can buy for now) and the best buy order (highest bid), each with
//! the summed amount available at that price.

use std::collections::BTreeMap;

use albion_rust_store::{AodpPriceRecord, Store, StoreError, StoredOrder};

use crate::locations::{canonical_location, city_or_raw};
use crate::source::wire_to_silver;

/// Best sell/buy for one item identity in one city.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriceRow {
    pub item_type_id: String,
    /// Raw stored location id (e.g. `4002`), for reference.
    pub location_id: String,
    /// Canonical city name (falls back to the raw id when unknown).
    pub city: String,
    pub quality_level: i64,
    pub enchantment_level: i64,
    /// Best (cheapest) sell order price in silver and the amount at that price.
    pub sell_price: Option<i64>,
    pub sell_amount: i64,
    /// `last_seen_at` of the sell order(s) behind `sell_price`.
    pub sell_at: Option<i64>,
    /// Best (highest) buy order price in silver and the amount at that price.
    pub buy_price: Option<i64>,
    pub buy_amount: i64,
    /// `last_seen_at` of the buy order(s) behind `buy_price`.
    pub buy_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Side {
    price: Option<i64>,
    amount: i64,
    at: Option<i64>,
}

impl Side {
    /// Freshness wins: the newest observation sets the side's price. On an
    /// equal timestamp the cheaper price wins and the amount at that price is
    /// added; an older observation is ignored entirely.
    fn observe_min(&mut self, price: i64, amount: i64, at: i64) {
        match (self.price, self.at) {
            (Some(_), Some(seen)) if at > seen => {
                self.price = Some(price);
                self.amount = amount;
                self.at = Some(at);
            }
            (Some(current), Some(seen)) if at == seen && price < current => {
                self.price = Some(price);
                self.amount = amount;
            }
            (Some(current), Some(seen)) if at == seen && price == current => {
                self.amount += amount;
            }
            (Some(_), Some(_)) => {}
            _ => {
                self.price = Some(price);
                self.amount = amount;
                self.at = Some(at);
            }
        }
    }

    /// Freshness wins: the newest observation sets the side's price. On an
    /// equal timestamp the higher price wins and the amount at that price is
    /// added; an older observation is ignored entirely.
    fn observe_max(&mut self, price: i64, amount: i64, at: i64) {
        match (self.price, self.at) {
            (Some(_), Some(seen)) if at > seen => {
                self.price = Some(price);
                self.amount = amount;
                self.at = Some(at);
            }
            (Some(current), Some(seen)) if at == seen && price > current => {
                self.price = Some(price);
                self.amount = amount;
            }
            (Some(current), Some(seen)) if at == seen && price == current => {
                self.amount += amount;
            }
            (Some(_), Some(_)) => {}
            _ => {
                self.price = Some(price);
                self.amount = amount;
                self.at = Some(at);
            }
        }
    }
}

#[derive(Debug, Default)]
struct Group {
    item_type_id: String,
    location_id: String,
    quality_level: i64,
    enchantment_level: i64,
    sell: Side,
    buy: Side,
}

impl Group {
    fn into_row(self) -> PriceRow {
        PriceRow {
            city: city_or_raw(&self.location_id),
            item_type_id: self.item_type_id,
            location_id: self.location_id,
            quality_level: self.quality_level,
            enchantment_level: self.enchantment_level,
            sell_price: self.sell.price,
            sell_amount: self.sell.amount,
            sell_at: self.sell.at,
            buy_price: self.buy.price,
            buy_amount: self.buy.amount,
            buy_at: self.buy.at,
        }
    }
}

/// Build per-city best sell/buy rows for `item_type_id` from the local store.
pub fn price_check(
    store: &Store,
    item_type_id: &str,
    quality_level: Option<i64>,
    enchantment_level: Option<i64>,
) -> Result<Vec<PriceRow>, StoreError> {
    let orders = store.latest_orders_for_item(item_type_id, quality_level, enchantment_level)?;
    Ok(aggregate(&orders))
}

/// Aggregate already-fetched latest orders into best sell/buy rows.
///
/// Rows are grouped by canonical city (see
/// [`crate::locations::canonical_location`]), not by raw location id: a city
/// can be captured under two ids (the market zone and the bank/city zone, e.g.
/// `0006` Bank of Thetford and `0007` Thetford Market), and those are one
/// market, so they fold into a single city row taking the cheapest sell and
/// highest buy. The kept `location_id` is the smallest raw id in the group so
/// the row stays stable for a given set of rows.
#[must_use]
pub fn aggregate(orders: &[StoredOrder]) -> Vec<PriceRow> {
    let mut groups: BTreeMap<(i64, i64, String), Group> = BTreeMap::new();
    for order in orders {
        let silver = wire_to_silver(order.unit_price_silver);
        let key = (
            order.quality_level,
            order.enchantment_level,
            canonical_location(&order.location_id),
        );
        let group = groups.entry(key).or_default();
        group.item_type_id.clone_from(&order.item_type_id);
        if group.location_id.is_empty() || order.location_id < group.location_id {
            group.location_id.clone_from(&order.location_id);
        }
        group.quality_level = order.quality_level;
        group.enchantment_level = order.enchantment_level;
        match order.auction_type.as_str() {
            "offer" => group
                .sell
                .observe_min(silver, order.amount, order.last_seen_at),
            "request" => group
                .buy
                .observe_max(silver, order.amount, order.last_seen_at),
            _ => {}
        }
    }

    groups.into_values().map(Group::into_row).collect()
}

/// Per-city best sell/buy rows for one item from the local orders plus cached
/// AODP rows, with the newer value per side winning.
///
/// Local rows are aggregated exactly like [`aggregate`] (canonical city,
/// smallest raw id kept, real order amounts). Cached AODP rows are keyed by
/// city name — the canonical city name local rows fold into — and each side is
/// merged in only when its AODP timestamp is strictly newer than the local
/// capture; an equal timestamp keeps the local side (its amount is real).
/// A city that only AODP knows about still appears, with the AODP price and
/// `amount = 0`.
#[must_use]
pub fn merge_aodp(mut rows: Vec<PriceRow>, aodp: &[AodpPriceRecord]) -> Vec<PriceRow> {
    if aodp.is_empty() {
        return rows;
    }
    let mut index: BTreeMap<(i64, i64, String), usize> = rows
        .iter()
        .enumerate()
        .map(|(position, row)| {
            (
                (row.quality_level, row.enchantment_level, row.city.clone()),
                position,
            )
        })
        .collect();

    for record in aodp {
        let city = canonical_location(&record.location_id);
        let key = (record.quality_level, 0, city.clone());
        let position = match index.get(&key) {
            Some(position) => *position,
            None => {
                rows.push(PriceRow {
                    item_type_id: record.item_type_id.clone(),
                    location_id: record.location_id.clone(),
                    city: city.clone(),
                    quality_level: record.quality_level,
                    enchantment_level: 0,
                    sell_price: None,
                    sell_amount: 0,
                    sell_at: None,
                    buy_price: None,
                    buy_amount: 0,
                    buy_at: None,
                });
                let position = rows.len() - 1;
                index.insert(key, position);
                position
            }
        };
        let row = &mut rows[position];
        let sell_at = record
            .sell_price_min_date
            .as_deref()
            .and_then(albion_rust_aodp::parse_price_date);
        let buy_at = record
            .buy_price_max_date
            .as_deref()
            .and_then(albion_rust_aodp::parse_price_date);
        if side_newer(row.sell_at, sell_at) && record.sell_price_min > 0 {
            row.sell_price = Some(record.sell_price_min);
            row.sell_amount = 0;
            row.sell_at = sell_at;
        }
        if side_newer(row.buy_at, buy_at) && record.buy_price_max > 0 {
            row.buy_price = Some(record.buy_price_max);
            row.buy_amount = 0;
            row.buy_at = buy_at;
        }
    }
    rows
}

/// Whether an AODP side (`aodp_at`) is an improvement over the current local
/// side (`local_at`): only a strictly newer AODP observation replaces a local
/// one, and an AODP side with no timestamp is used only when the local side is
/// missing.
fn side_newer(local_at: Option<i64>, aodp_at: Option<i64>) -> bool {
    match (local_at, aodp_at) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(local_at), Some(aodp_at)) => aodp_at > local_at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use albion_rust_albion::{AuctionSource, MarketOrder, MarketOrdersObservation, Observation};
    use albion_rust_store::Store;

    fn order(id: i64, location: &str, kind: &str, wire: i64, amount: i64) -> MarketOrder {
        MarketOrder {
            id,
            item_type_id: "T4_SOUL".to_string(),
            location_id: Some(location.to_string()),
            quality_level: Some(1),
            enchantment_level: Some(0),
            unit_price_silver: wire,
            amount,
            auction_type: kind.to_string(),
            ..Default::default()
        }
    }

    fn insert(store: &mut Store, orders: Vec<MarketOrder>, hash: &str) {
        insert_at(store, orders, hash, 1_000);
    }

    fn insert_at(store: &mut Store, orders: Vec<MarketOrder>, hash: &str, at: i64) {
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: hash.to_string(),
                    orders,
                })],
                at,
            )
            .unwrap();
    }

    #[test]
    fn picks_cheapest_sell_and_highest_buy_per_city() {
        let mut store = Store::open_in_memory().expect("open");
        insert(
            &mut store,
            vec![
                order(1, "0007", "offer", 940_000, 10),
                order(2, "0007", "offer", 910_000, 5),
                order(3, "0007", "request", 800_000, 3),
                order(4, "0007", "request", 830_000, 2),
            ],
            "h1",
        );
        let rows = price_check(&store, "T4_SOUL", None, None).unwrap();
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert_eq!(row.city, "Thetford");
        assert_eq!(row.quality_level, 1);
        assert_eq!(row.sell_price, Some(91));
        assert_eq!(row.sell_amount, 5);
        assert_eq!(row.buy_price, Some(83));
        assert_eq!(row.buy_amount, 2);
    }

    #[test]
    fn sums_amounts_at_the_best_price() {
        let mut store = Store::open_in_memory().expect("open");
        insert(
            &mut store,
            vec![
                order(1, "0007", "offer", 910_000, 5),
                order(2, "0007", "offer", 910_000, 7),
                order(3, "0007", "offer", 920_000, 9),
            ],
            "h1",
        );
        let rows = price_check(&store, "T4_SOUL", None, None).unwrap();
        assert_eq!(rows[0].sell_price, Some(91));
        assert_eq!(rows[0].sell_amount, 12);
    }

    #[test]
    fn splits_by_city_and_quality() {
        let mut store = Store::open_in_memory().expect("open");
        insert(
            &mut store,
            vec![
                order(1, "0007", "offer", 910_000, 5),
                order(2, "4002", "offer", 950_000, 4),
            ],
            "h1",
        );
        let mut other = order(3, "0007", "offer", 700_000, 2);
        other.quality_level = Some(2);
        insert(&mut store, vec![other], "h2");

        let rows = price_check(&store, "T4_SOUL", None, None).unwrap();
        assert_eq!(rows.len(), 3);
        let filtered = price_check(&store, "T4_SOUL", Some(2), None).unwrap();
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].quality_level, 2);
        assert_eq!(filtered[0].sell_price, Some(70));
    }

    /// A row captured under the bank zone (`0006`, Bank of Thetford) and one
    /// captured under the market zone (`0007`, Thetford Market) are the same
    /// market: the price checker shows one Thetford row taking the cheaper
    /// sell and higher buy, instead of two rows with duplicate/partial data.
    #[test]
    fn folds_bank_and_market_zone_ids_into_one_city_row() {
        let mut store = Store::open_in_memory().expect("open");
        insert(
            &mut store,
            vec![
                order(1, "0006", "offer", 940_000, 4),
                order(2, "0006", "request", 810_000, 2),
            ],
            "h1",
        );
        insert(
            &mut store,
            vec![
                order(3, "0007", "offer", 910_000, 5),
                order(4, "0007", "request", 830_000, 3),
            ],
            "h2",
        );
        let rows = price_check(&store, "T4_SOUL", None, None).unwrap();
        assert_eq!(
            rows.len(),
            1,
            "bank and market zones must fold into one row"
        );
        let row = &rows[0];
        assert_eq!(row.city, "Thetford");
        assert_eq!(row.location_id, "0006", "keeps the stable smallest raw id");
        assert_eq!(row.sell_price, Some(91));
        assert_eq!(row.sell_amount, 5);
        assert_eq!(row.buy_price, Some(83));
        assert_eq!(row.buy_amount, 3);
    }

    #[test]
    fn aggregate_folds_raw_ids_without_a_store() {
        let stored = |id: i64, location: &str, kind: &str, wire: i64, amount: i64| StoredOrder {
            order_id: id,
            item_type_id: "T4_SOUL".to_string(),
            item_group_type_id: None,
            location_id: location.to_string(),
            quality_level: 1,
            enchantment_level: 0,
            unit_price_silver: wire,
            amount,
            auction_type: kind.to_string(),
            expires: None,
            source: "capture".to_string(),
            observed_at: 1_000,
            last_seen_at: 1_000,
        };
        let rows = aggregate(&[
            stored(1, "0006", "offer", 920_000, 1),
            stored(2, "0007", "offer", 910_000, 2),
            stored(3, "3006", "request", 830_000, 1),
            stored(4, "3005", "request", 840_000, 1),
        ]);
        assert_eq!(rows.len(), 2);
        let thetford = rows.iter().find(|row| row.city == "Thetford").unwrap();
        assert_eq!(thetford.sell_price, Some(91));
        assert_eq!(thetford.sell_amount, 2);
        let caerleon = rows.iter().find(|row| row.city == "Caerleon").unwrap();
        assert_eq!(caerleon.buy_price, Some(84));
        assert_eq!(caerleon.buy_amount, 1);
    }

    fn aodp_record(
        location: &str,
        quality: i64,
        sell: i64,
        sell_date: Option<&str>,
        buy: i64,
        buy_date: Option<&str>,
    ) -> AodpPriceRecord {
        AodpPriceRecord {
            server_id: 2,
            item_type_id: "T4_SOUL".to_string(),
            quality_level: quality,
            location_id: location.to_string(),
            sell_price_min: sell,
            sell_price_min_date: sell_date.map(str::to_string),
            buy_price_max: buy,
            buy_price_max_date: buy_date.map(str::to_string),
            fetched_at: 2_000,
        }
    }

    #[test]
    fn merge_aodp_keeps_the_newer_side_per_city() {
        let mut store = Store::open_in_memory().expect("open");
        insert(
            &mut store,
            vec![order(1, "0007", "offer", 910_000, 5)],
            "h1",
        );
        // Capture is stamped 1_000 ms (1 Jan 1970 + 1s); AODP dates are real
        // dates, so an AODP row dated 1970-01-01T00:00:02 is newer than the
        // capture and its sell side wins, while an older buy side is ignored.
        let rows = price_check(&store, "T4_SOUL", None, None).unwrap();
        let merged = merge_aodp(
            rows,
            &[aodp_record(
                "Thetford",
                1,
                77,
                Some("1970-01-01T00:00:02"),
                60,
                Some("1969-12-31T23:59:00"),
            )],
        );
        assert_eq!(merged.len(), 1);
        let row = &merged[0];
        assert_eq!(row.city, "Thetford");
        assert_eq!(row.sell_price, Some(77), "newer AODP sell side wins");
        assert_eq!(row.sell_amount, 0, "AODP has no order amount");
        assert_eq!(
            row.buy_price,
            Some(60),
            "an AODP side fills a missing local side regardless of age"
        );
    }

    #[test]
    fn merge_aodp_adds_cities_only_aodp_knows() {
        let mut store = Store::open_in_memory().expect("open");
        insert(
            &mut store,
            vec![order(1, "0007", "offer", 910_000, 5)],
            "h1",
        );
        let rows = price_check(&store, "T4_SOUL", None, None).unwrap();
        let merged = merge_aodp(
            rows,
            &[
                aodp_record("Thetford", 1, 80, Some("1969-12-31T23:00:00"), 0, None),
                aodp_record("Martlock", 1, 85, Some("2026-12-25T10:00:00"), 0, None),
            ],
        );
        assert_eq!(merged.len(), 2);
        let thetford = merged.iter().find(|row| row.city == "Thetford").unwrap();
        assert_eq!(
            thetford.sell_price,
            Some(91),
            "older AODP never overrides a local capture"
        );
        let martlock = merged.iter().find(|row| row.city == "Martlock").unwrap();
        assert_eq!(martlock.sell_price, Some(85));
        assert_eq!(martlock.sell_amount, 0);
    }

    /// Phase 4 regression lock: Price Checker rows carry the same newest
    /// `last_seen_at` as Live for the same scope, including after an identical
    /// snapshot advances freshness.
    #[test]
    fn price_checker_age_matches_live_age_for_the_same_scope() {
        let mut store = Store::open_in_memory().expect("open");
        let now = 1_700_000_000_000i64;
        let snapshot = Observation::MarketOrders(MarketOrdersObservation {
            source: AuctionSource::Offers,
            server_id: None,
            location_id: "0007".to_string(),
            context: None,
            snapshot_hash: "same".to_string(),
            orders: vec![
                order(1, "0007", "offer", 910_000, 5),
                order(2, "0007", "request", 800_000, 3),
            ],
        });
        store
            .insert_observations(std::slice::from_ref(&snapshot), now - 2 * 86_400_000)
            .unwrap();
        store
            .insert_observations(&[snapshot], now - 60_000)
            .unwrap();

        let live = store.latest_orders("T4_SOUL", None).unwrap();
        assert_eq!(live.len(), 2);
        let live_ts = live[0].last_seen_at;

        let rows = price_check(&store, "T4_SOUL", Some(1), Some(0)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].sell_at, Some(live_ts));
        assert_eq!(rows[0].buy_at, Some(live_ts));
        assert_eq!(
            crate::freshness(rows[0].sell_at, now).label,
            crate::freshness(Some(live_ts), now).label,
            "Price Checker must show the same age as Live"
        );
    }

    /// Freshness wins: a newer (but more expensive) listing replaces the old
    /// cheap one; the old cheap row never outranks the fresh price.
    #[test]
    fn newer_price_beats_older_cheaper_row() {
        let mut store = Store::open_in_memory().expect("open");
        insert_at(
            &mut store,
            vec![order(1, "0007", "offer", 910_000, 5)],
            "old-cheap",
            1_000,
        );
        insert_at(
            &mut store,
            vec![order(2, "0007", "offer", 2_000_000, 1)],
            "new-pricey",
            5_000,
        );

        let rows = price_check(&store, "T4_SOUL", Some(1), Some(0)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].sell_price,
            Some(200),
            "the newest observation sets the sell price even though the old row is cheaper"
        );
        assert_eq!(rows[0].sell_at, Some(5_000));
    }
}
