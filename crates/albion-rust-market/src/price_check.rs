//! Per-city best-order rows for the price checker.
//!
//! Aggregates the latest local orders for one item into, per
//! `(quality, enchantment, city)`, the best sell order (cheapest listing, the
//! price you can buy for now) and the best buy order (highest bid), each with
//! the summed amount available at that price.

use std::collections::BTreeMap;

use albion_rust_store::{Store, StoreError, StoredOrder};

use crate::locations::city_or_raw;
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
    pub sell_at: Option<i64>,
    /// Best (highest) buy order price in silver and the amount at that price.
    pub buy_price: Option<i64>,
    pub buy_amount: i64,
    pub buy_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Side {
    price: Option<i64>,
    amount: i64,
    at: Option<i64>,
}

impl Side {
    /// Keep the cheapest price; on a tie, add the amount.
    fn observe_min(&mut self, price: i64, amount: i64, at: i64) {
        match self.price {
            Some(current) if current < price => {}
            Some(current) if current == price => {
                self.amount += amount;
                self.at = Some(self.at.map_or(at, |previous| previous.max(at)));
            }
            _ => {
                self.price = Some(price);
                self.amount = amount;
                self.at = Some(at);
            }
        }
    }

    /// Keep the highest price; on a tie, add the amount.
    fn observe_max(&mut self, price: i64, amount: i64, at: i64) {
        match self.price {
            Some(current) if current > price => {}
            Some(current) if current == price => {
                self.amount += amount;
                self.at = Some(self.at.map_or(at, |previous| previous.max(at)));
            }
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
#[must_use]
pub fn aggregate(orders: &[StoredOrder]) -> Vec<PriceRow> {
    let mut groups: BTreeMap<(i64, i64, String), Group> = BTreeMap::new();
    for order in orders {
        let silver = wire_to_silver(order.unit_price_silver);
        let key = (
            order.quality_level,
            order.enchantment_level,
            order.location_id.clone(),
        );
        let group = groups.entry(key).or_default();
        group.item_type_id.clone_from(&order.item_type_id);
        group.location_id.clone_from(&order.location_id);
        group.quality_level = order.quality_level;
        group.enchantment_level = order.enchantment_level;
        match order.auction_type.as_str() {
            "offer" => group
                .sell
                .observe_min(silver, order.amount, order.observed_at),
            "request" => group
                .buy
                .observe_max(silver, order.amount, order.observed_at),
            _ => {}
        }
    }

    groups
        .into_values()
        .map(|group| PriceRow {
            city: city_or_raw(&group.location_id),
            item_type_id: group.item_type_id,
            location_id: group.location_id,
            quality_level: group.quality_level,
            enchantment_level: group.enchantment_level,
            sell_price: group.sell.price,
            sell_amount: group.sell.amount,
            sell_at: group.sell.at,
            buy_price: group.buy.price,
            buy_amount: group.buy.amount,
            buy_at: group.buy.at,
        })
        .collect()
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
                1_000,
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
}
