//! Ingest wire models and payload construction (port of `lib/market.go`).
//!
//! JSON is PascalCase with exactly the fields the Go client emits. Extra decoded
//! order fields (tier, seller, distance fee) are intentionally dropped so the
//! payload matches `ao-data/albiondata-client` byte-for-byte in shape.

use albion_rust_albion::{MarketOrder, Observation};
use serde::Serialize;

/// Public ingest topic for market offers and requests.
pub const TOPIC_MARKET_ORDERS: &str = "marketorders.ingest";
/// Public ingest topic for market price history.
pub const TOPIC_MARKET_HISTORIES: &str = "markethistories.ingest";
/// Public ingest topic for gold prices.
pub const TOPIC_GOLD_PRICES: &str = "goldprices.ingest";
/// Public ingest topic for bandit events.
pub const TOPIC_BANDIT_EVENT: &str = "banditevent.ingest";
/// Public ingest topic for festivities.
pub const TOPIC_FESTIVITIES: &str = "festivities.ingest";

/// A market order exactly as the ingest endpoints expect it.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct IngestOrder {
    #[serde(rename = "Id")]
    pub id: i64,
    #[serde(rename = "ItemTypeId")]
    pub item_type_id: String,
    #[serde(rename = "ItemGroupTypeId")]
    pub item_group_type_id: String,
    #[serde(rename = "LocationId")]
    pub location_id: String,
    #[serde(rename = "QualityLevel")]
    pub quality_level: i64,
    #[serde(rename = "EnchantmentLevel")]
    pub enchantment_level: i64,
    #[serde(rename = "UnitPriceSilver")]
    pub unit_price_silver: i64,
    #[serde(rename = "Amount")]
    pub amount: i64,
    #[serde(rename = "AuctionType")]
    pub auction_type: String,
    #[serde(rename = "Expires")]
    pub expires: String,
}

impl From<&MarketOrder> for IngestOrder {
    fn from(order: &MarketOrder) -> Self {
        Self {
            id: order.id,
            item_type_id: order.item_type_id.clone(),
            item_group_type_id: order.item_group_type_id.clone().unwrap_or_default(),
            location_id: order.location_id().to_string(),
            quality_level: order.quality_level(),
            enchantment_level: order.enchantment_level(),
            unit_price_silver: order.unit_price_silver,
            amount: order.amount,
            auction_type: order.auction_type.clone(),
            expires: order.expires.clone().unwrap_or_default(),
        }
    }
}

/// The `MarketUpload` body: `{ "Orders": [ ... ] }`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct MarketUpload {
    #[serde(rename = "Orders")]
    pub orders: Vec<IngestOrder>,
}

/// One price-history point exactly as the ingest endpoint expects it.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct IngestMarketHistory {
    #[serde(rename = "ItemAmount")]
    pub item_amount: i64,
    #[serde(rename = "SilverAmount")]
    pub silver_amount: i64,
    #[serde(rename = "Timestamp")]
    pub timestamp: i64,
}

/// The `MarketHistoriesUpload` body (port of `lib/marketHistory.go`).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct MarketHistoriesUpload {
    #[serde(rename = "AlbionId")]
    pub albion_id: i64,
    #[serde(rename = "LocationId")]
    pub location_id: String,
    #[serde(rename = "QualityLevel")]
    pub quality_level: i64,
    #[serde(rename = "Timescale")]
    pub timescale: i64,
    #[serde(rename = "MarketHistories")]
    pub market_histories: Vec<IngestMarketHistory>,
}

/// The `GoldPriceUpload` body (port of `lib/gold.go`).
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GoldPricesUpload {
    #[serde(rename = "Prices")]
    pub prices: Vec<i64>,
    #[serde(rename = "Timestamps")]
    pub timestamps: Vec<i64>,
}

/// An upload-ready message: its topic and the JSON `natsmsg`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestMessage {
    pub topic: String,
    pub payload: String,
}

impl IngestMessage {
    /// True when this message's topic is enabled by `allowed` (empty = all).
    #[must_use]
    pub fn is_enabled(&self, allowed: &[String]) -> bool {
        allowed.is_empty() || allowed.iter().any(|topic| topic == &self.topic)
    }
}

/// Build the ingest message for an observation, or `None` when it carries nothing
/// to upload (for example an empty order snapshot).
#[must_use]
pub fn build_message(observation: &Observation) -> Option<IngestMessage> {
    match observation {
        Observation::MarketOrders(snapshot) => {
            if snapshot.orders.is_empty() {
                return None;
            }
            let orders = snapshot.orders.iter().map(IngestOrder::from).collect();
            let payload = serde_json::to_string(&MarketUpload { orders }).ok()?;
            Some(IngestMessage {
                topic: TOPIC_MARKET_ORDERS.to_string(),
                payload,
            })
        }
        Observation::MarketHistories(history) => {
            if history.entries.is_empty() {
                return None;
            }
            let market_histories = history
                .entries
                .iter()
                .map(|entry| IngestMarketHistory {
                    item_amount: entry.item_amount,
                    silver_amount: entry.silver_amount,
                    timestamp: entry.timestamp,
                })
                .collect();
            let payload = serde_json::to_string(&MarketHistoriesUpload {
                albion_id: history.albion_id,
                location_id: history.location_id.clone(),
                quality_level: history.quality_level,
                timescale: history.timescale,
                market_histories,
            })
            .ok()?;
            Some(IngestMessage {
                topic: TOPIC_MARKET_HISTORIES.to_string(),
                payload,
            })
        }
        Observation::GoldPrices(gold) => {
            if gold.prices.is_empty() {
                return None;
            }
            let payload = serde_json::to_string(&GoldPricesUpload {
                prices: gold.prices.clone(),
                timestamps: gold.timestamps.clone(),
            })
            .ok()?;
            Some(IngestMessage {
                topic: TOPIC_GOLD_PRICES.to_string(),
                payload,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use albion_rust_albion::{
        AuctionSource, GoldPricesObservation, MarketHistoriesObservation, MarketHistoryEntry,
        MarketOrdersObservation,
    };

    fn order() -> MarketOrder {
        MarketOrder {
            id: 42,
            item_type_id: "T4_BAG".to_string(),
            item_group_type_id: Some("T4_BAG".to_string()),
            location_id: Some("3005".to_string()),
            quality_level: Some(2),
            enchantment_level: Some(1),
            unit_price_silver: 1234,
            amount: 5,
            auction_type: "offer".to_string(),
            expires: Some("2026-12-23T00:00:00".to_string()),
            ..MarketOrder::default()
        }
    }

    fn observation(orders: Vec<MarketOrder>) -> Observation {
        Observation::MarketOrders(MarketOrdersObservation {
            source: AuctionSource::Offers,
            server_id: None,
            location_id: "3005".to_string(),
            context: None,
            snapshot_hash: "h".to_string(),
            orders,
        })
    }

    #[test]
    fn builds_pascalcase_payload() {
        let message = build_message(&observation(vec![order()])).expect("message");
        assert_eq!(message.topic, TOPIC_MARKET_ORDERS);
        let value: serde_json::Value = serde_json::from_str(&message.payload).expect("json");
        let first = &value["Orders"][0];
        assert_eq!(first["Id"], 42);
        assert_eq!(first["ItemTypeId"], "T4_BAG");
        assert_eq!(first["ItemGroupTypeId"], "T4_BAG");
        assert_eq!(first["LocationId"], "3005");
        assert_eq!(first["QualityLevel"], 2);
        assert_eq!(first["EnchantmentLevel"], 1);
        assert_eq!(first["UnitPriceSilver"], 1234);
        assert_eq!(first["Amount"], 5);
        assert_eq!(first["AuctionType"], "offer");
        assert_eq!(first["Expires"], "2026-12-23T00:00:00");
    }

    #[test]
    fn defaults_missing_optionals() {
        let mut order = order();
        order.item_group_type_id = None;
        order.expires = None;
        let message = build_message(&observation(vec![order])).expect("message");
        let value: serde_json::Value = serde_json::from_str(&message.payload).expect("json");
        assert_eq!(value["Orders"][0]["ItemGroupTypeId"], "");
        assert_eq!(value["Orders"][0]["Expires"], "");
    }

    #[test]
    fn empty_snapshot_produces_no_message() {
        assert!(build_message(&observation(Vec::new())).is_none());
    }

    #[test]
    fn enabled_filter_is_respected() {
        let message = build_message(&observation(vec![order()])).expect("message");
        assert!(message.is_enabled(&[]));
        assert!(message.is_enabled(&[TOPIC_MARKET_ORDERS.to_string()]));
        assert!(!message.is_enabled(&[TOPIC_GOLD_PRICES.to_string()]));
    }

    #[test]
    fn builds_history_payload() {
        let observation = Observation::MarketHistories(MarketHistoriesObservation {
            server_id: None,
            location_id: "3005".to_string(),
            albion_id: 2006,
            quality_level: 1,
            timescale: 2,
            snapshot_hash: "h".to_string(),
            entries: vec![MarketHistoryEntry {
                item_amount: 10,
                silver_amount: 1000,
                timestamp: 639_334_656_000_000_000,
            }],
        });
        let message = build_message(&observation).expect("message");
        assert_eq!(message.topic, TOPIC_MARKET_HISTORIES);
        let value: serde_json::Value = serde_json::from_str(&message.payload).expect("json");
        assert_eq!(value["AlbionId"], 2006);
        assert_eq!(value["LocationId"], "3005");
        assert_eq!(value["QualityLevel"], 1);
        assert_eq!(value["Timescale"], 2);
        assert_eq!(value["MarketHistories"][0]["ItemAmount"], 10);
        assert_eq!(value["MarketHistories"][0]["SilverAmount"], 1000);
        assert_eq!(
            value["MarketHistories"][0]["Timestamp"],
            639_334_656_000_000_000_i64
        );
    }

    #[test]
    fn builds_gold_payload() {
        let observation = Observation::GoldPrices(GoldPricesObservation {
            server_id: None,
            prices: vec![3000, 3050],
            timestamps: vec![639_334_656_000_000_000, 639_334_692_000_000_000],
            snapshot_hash: "h".to_string(),
        });
        let message = build_message(&observation).expect("message");
        assert_eq!(message.topic, TOPIC_GOLD_PRICES);
        let value: serde_json::Value = serde_json::from_str(&message.payload).expect("json");
        assert_eq!(value["Prices"][0], 3000);
        assert_eq!(value["Prices"][1], 3050);
        assert_eq!(value["Timestamps"][0], 639_334_656_000_000_000_i64);
    }
}
