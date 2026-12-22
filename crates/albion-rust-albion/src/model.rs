//! Market-order models and decoded observations.

use albion_rust_core::ServerId;
use serde::{Deserialize, Deserializer, Serialize};

/// Deserialize a JSON string that may be explicitly `null` as an empty string.
fn null_to_empty_string<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

/// A decoded market order (offer or request).
///
/// JSON field names are PascalCase exactly as the game emits them (see
/// `docs/PROTOCOL.md` §7). The real capture shows the game emits `null` for
/// several fields (`LocationId`, `SellerName`, `ItemTypeId` may be absent or
/// null), so string fields are null-tolerant. Missing quality/enchantment are
/// filled from the matching auction request context by the dispatcher.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", default)]
pub struct MarketOrder {
    pub id: i64,
    #[serde(deserialize_with = "null_to_empty_string")]
    pub item_type_id: String,
    pub item_group_type_id: Option<String>,
    pub location_id: Option<String>,
    pub quality_level: Option<i64>,
    pub enchantment_level: Option<i64>,
    pub unit_price_silver: i64,
    pub amount: i64,
    #[serde(deserialize_with = "null_to_empty_string")]
    pub auction_type: String,
    pub expires: Option<String>,
    pub distance_fee: Option<i64>,
    pub total_price_silver: Option<i64>,
    pub tier: Option<i64>,
    pub is_finished: Option<bool>,
    pub seller_character_id: Option<String>,
    pub seller_name: Option<String>,
}

impl MarketOrder {
    #[must_use]
    pub fn quality_level(&self) -> i64 {
        self.quality_level.unwrap_or_default()
    }

    #[must_use]
    pub fn enchantment_level(&self) -> i64 {
        self.enchantment_level.unwrap_or_default()
    }

    #[must_use]
    pub fn location_id(&self) -> &str {
        self.location_id.as_deref().unwrap_or_default()
    }
}

/// Which auction endpoint produced a set of orders.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AuctionSource {
    Offers,
    Requests,
}

impl AuctionSource {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Offers => "offers",
            Self::Requests => "requests",
        }
    }
}

/// Context cached from an `AuctionGetOffers`/`AuctionGetRequests` request so the
/// matching response's orders can be enriched (message id `param 255`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RequestContext {
    pub message_id: Option<u64>,
    pub category: Option<String>,
    pub sub_category: Option<String>,
    pub quality: Option<i64>,
    pub enchantment: Option<i64>,
    pub item_ids: Vec<u16>,
}

/// A decoded set of market orders for one location/source.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketOrdersObservation {
    pub source: AuctionSource,
    pub server_id: Option<ServerId>,
    pub location_id: String,
    pub context: Option<RequestContext>,
    pub snapshot_hash: String,
    pub orders: Vec<MarketOrder>,
}

/// One point of a market price history (a bucket of the in-game chart).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "PascalCase", default)]
pub struct MarketHistoryEntry {
    pub item_amount: i64,
    pub silver_amount: i64,
    pub timestamp: i64,
}

/// Context cached from an `AuctionGetItemAverageStats` request, matched to its
/// response via the `253`/`255` message id.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HistoryRequest {
    pub message_id: Option<u64>,
    pub item_id: i64,
    pub quality_level: i64,
    pub timescale: i64,
}

/// A decoded market price history for one item/location/timescale.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MarketHistoriesObservation {
    pub server_id: Option<ServerId>,
    pub location_id: String,
    pub albion_id: i64,
    pub quality_level: i64,
    pub timescale: i64,
    pub snapshot_hash: String,
    pub entries: Vec<MarketHistoryEntry>,
}

/// A decoded gold-price history snapshot (`UpdateGold`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GoldPricesObservation {
    pub server_id: Option<ServerId>,
    pub prices: Vec<i64>,
    pub timestamps: Vec<i64>,
    pub snapshot_hash: String,
}

/// Any observation the dispatcher can emit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Observation {
    MarketOrders(MarketOrdersObservation),
    MarketHistories(MarketHistoriesObservation),
    GoldPrices(GoldPricesObservation),
}

impl Observation {
    #[must_use]
    pub fn record_count(&self) -> usize {
        match self {
            Self::MarketOrders(observation) => observation.orders.len(),
            Self::MarketHistories(observation) => observation.entries.len(),
            Self::GoldPrices(observation) => observation.prices.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_minimal_real_order() {
        let raw = r#"{"Id":123,"UnitPriceSilver":4500,"Amount":7,"AuctionType":"offer"}"#;
        let order: MarketOrder = serde_json::from_str(raw).expect("parses");
        assert_eq!(order.id, 123);
        assert_eq!(order.unit_price_silver, 4500);
        assert_eq!(order.amount, 7);
        assert_eq!(order.auction_type, "offer");
        assert_eq!(order.quality_level(), 0);
        assert!(order.item_type_id.is_empty());
    }

    #[test]
    fn parses_full_order_and_ignores_unknown_fields() {
        let raw = r#"{
            "Id": 1,
            "ItemTypeId": "T4_BAG",
            "ItemGroupTypeId": "T4_BAG",
            "LocationId": "3005",
            "QualityLevel": 2,
            "EnchantmentLevel": 1,
            "UnitPriceSilver": 999,
            "Amount": 3,
            "AuctionType": "request",
            "Expires": "2026-12-23T00:00:00",
            "DistanceFee": 10,
            "IsFinished": false,
            "SellerName": "Someone",
            "UnknownField": 42
        }"#;
        let order: MarketOrder = serde_json::from_str(raw).expect("parses");
        assert_eq!(order.item_type_id, "T4_BAG");
        assert_eq!(order.quality_level(), 2);
        assert_eq!(order.enchantment_level(), 1);
        assert_eq!(order.total_price_silver, None);
    }

    #[test]
    fn parses_history_entry_and_defaults() {
        let raw = r#"{"ItemAmount":120,"SilverAmount":48000,"Timestamp":639334656000000000}"#;
        let entry: MarketHistoryEntry = serde_json::from_str(raw).expect("parses");
        assert_eq!(entry.item_amount, 120);
        assert_eq!(entry.silver_amount, 48000);
        assert_eq!(entry.timestamp, 639334656000000000);

        let entry: MarketHistoryEntry = serde_json::from_str("{}").expect("defaults");
        assert_eq!(entry, MarketHistoryEntry::default());
    }

    #[test]
    fn tolerates_null_fields_from_real_capture() {
        let raw = r#"{"Id":3406990413,"UnitPriceSilver":1070000,"DistanceFee":0,
            "TotalPriceSilver":1388860000,"Amount":1298,"Tier":3,"IsFinished":false,
            "AuctionType":"request","HasBuyerFetched":false,"HasSellerFetched":false,
            "SellerCharacterId":null,"SellerName":null,
            "BuyerCharacterId":"93cc065d-3fa5-4635-b691-596a7f148837","BuyerName":"QianHan",
            "ItemTypeId":"T3_2H_TOOL_FISHINGROD","ItemGroupTypeId":"T3_2H_TOOL_FISHINGROD",
            "EnchantmentLevel":0,"QualityLevel":2,
            "Expires":"2026-12-31T06:24:04.734987",
            "ReferenceId":"bd10a084-92f6-4163-961c-fb68ae84b27e","LocationId":null}"#;
        let order: MarketOrder = serde_json::from_str(raw).expect("parses");
        assert_eq!(order.item_type_id, "T3_2H_TOOL_FISHINGROD");
        assert_eq!(order.location_id(), "");
        assert_eq!(order.seller_name, None);
        assert_eq!(order.quality_level(), 2);
    }
}
