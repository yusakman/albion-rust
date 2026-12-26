//! Wire shapes for `cloud_ingest` / `cloud_pull`.
//!
//! Rows use snake_case field names that match the local SQLite schema and the
//! Supabase tables one-for-one, so a pulled row can be written straight into
//! `observed_orders` / `observed_histories` / `observed_gold` without a
//! translation table. A `kind` tag on each pushed row lets a batch mix tables
//! in a single RPC call.

use albion_rust_store::{CloudPushGold, CloudPushHistory, CloudPushOrder};
use serde::{Deserialize, Serialize};

/// Maximum rows pushed per `cloud_ingest` call. A thousand keeps request
/// bodies small enough for PostgREST while halving the number of serial round
/// trips a large push needs (0.7 / EF-5).
pub const ROW_BATCH: usize = 1000;

/// Maximum rows requested per `cloud_pull` page (Phase 3.4 / EF-4). A pull
/// walks the shared table in pages of this size so the client never holds
/// more than one page in memory.
pub const CLOUD_PULL_PAGE: usize = 500;

/// One pushed row, tagged by which table it belongs to.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CloudRow {
    Orders(CloudOrderRow),
    Histories(CloudHistoryRow),
    Gold(CloudGoldRow),
}

/// A push envelope: the rows plus the per-install device identity (`p_device`,
/// Phase 1.1) that the server stamps into each row's `device` column. The
/// password hash in `p_key` stays the auth/gate key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PushBatch<'a> {
    pub device: &'a str,
    pub rows: &'a [CloudRow],
}

/// A local `observed_orders` row ready to push.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CloudOrderRow {
    pub server_id: i64,
    pub order_id: i64,
    pub item_type_id: String,
    pub item_group_type_id: Option<String>,
    pub location_id: String,
    pub quality_level: i64,
    pub enchantment_level: i64,
    pub unit_price_silver: i64,
    pub amount: i64,
    pub auction_type: String,
    pub expires: Option<String>,
    pub source: String,
    pub observed_at: i64,
    pub snapshot_hash: String,
}

/// A local `observed_histories` row ready to push.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CloudHistoryRow {
    pub server_id: i64,
    pub albion_id: i64,
    pub location_id: String,
    pub quality_level: i64,
    pub timescale: i64,
    pub item_amount: i64,
    pub silver_amount: i64,
    pub ts: i64,
    pub snapshot_hash: String,
    pub observed_at: i64,
}

/// A local `observed_gold` row ready to push.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CloudGoldRow {
    pub server_id: i64,
    pub ts: i64,
    pub price: i64,
    pub observed_at: i64,
}

/// A market order as returned by `cloud_pull`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct CloudOrder {
    pub device: String,
    pub server_id: i64,
    pub order_id: i64,
    pub item_type_id: String,
    pub item_group_type_id: Option<String>,
    pub location_id: String,
    pub quality_level: i64,
    pub enchantment_level: i64,
    pub unit_price_silver: i64,
    pub amount: i64,
    pub auction_type: String,
    pub expires: Option<String>,
    pub source: String,
    pub observed_at: i64,
    pub snapshot_hash: String,
}

/// A price-history point as returned by `cloud_pull`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct CloudHistory {
    pub device: String,
    pub server_id: i64,
    pub albion_id: i64,
    pub location_id: String,
    pub quality_level: i64,
    pub timescale: i64,
    pub item_amount: i64,
    pub silver_amount: i64,
    pub ts: i64,
    pub snapshot_hash: String,
    pub observed_at: i64,
}

/// A gold price as returned by `cloud_pull`.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct CloudGold {
    pub device: String,
    pub server_id: i64,
    pub ts: i64,
    pub price: i64,
    pub observed_at: i64,
}

/// The `cloud_pull` response body.
///
/// Phase 3: an upgraded server returns a monotonic `next_seq` cursor
/// (`ingest_seq` of the last row in this page). A server that predates the
/// seq cursor omits it; the client then falls back to the `observed_at`
/// watermark. Missing tables decode as empty (E4.3).
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct CloudPull {
    #[serde(default)]
    pub orders: Vec<CloudOrder>,
    #[serde(default)]
    pub histories: Vec<CloudHistory>,
    #[serde(default)]
    pub gold: Vec<CloudGold>,
    /// Monotonic cursor to pass back as `p_since_seq` for the next page
    /// (Phase 3.1). `None` when the server does not send it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_seq: Option<i64>,
}

impl CloudPull {
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.orders.is_empty() && self.histories.is_empty() && self.gold.is_empty()
    }

    /// Highest `observed_at` across all three tables, for advancing the pull
    /// watermark (the pull is `observed_at > since`, so the newest row's stamp
    /// is the next `since`).
    #[must_use]
    pub fn newest_observed_at(&self) -> Option<i64> {
        self.orders
            .iter()
            .map(|row| row.observed_at)
            .chain(self.histories.iter().map(|row| row.observed_at))
            .chain(self.gold.iter().map(|row| row.observed_at))
            .max()
    }

    /// Number of rows in the page across all three tables.
    #[must_use]
    pub fn row_count(&self) -> usize {
        self.orders.len() + self.histories.len() + self.gold.len()
    }

    /// Whether this page has fewer rows than the requested limit, so no more
    /// pages follow (Phase 3.4).
    #[must_use]
    pub fn is_last_page(&self, limit: usize) -> bool {
        self.row_count() < limit
    }
}

/// Convert local rows to push rows. `observed_at` is the row's own timestamp,
/// not "now": the partner should see when the data was actually seen.
impl From<&CloudPushOrder> for CloudOrderRow {
    fn from(order: &CloudPushOrder) -> Self {
        Self {
            server_id: order.server_id,
            order_id: order.order_id,
            item_type_id: order.item_type_id.clone(),
            item_group_type_id: order.item_group_type_id.clone(),
            location_id: order.location_id.clone(),
            quality_level: order.quality_level,
            enchantment_level: order.enchantment_level,
            unit_price_silver: order.unit_price_silver,
            amount: order.amount,
            auction_type: order.auction_type.clone(),
            expires: order.expires.clone(),
            source: order.source.clone(),
            observed_at: order.observed_at,
            snapshot_hash: order.snapshot_hash.clone(),
        }
    }
}

/// Convert a stored history to a push row.
impl From<&CloudPushHistory> for CloudHistoryRow {
    fn from(history: &CloudPushHistory) -> Self {
        Self {
            server_id: history.server_id,
            albion_id: history.albion_id,
            location_id: history.location_id.clone(),
            quality_level: history.quality_level,
            timescale: history.timescale,
            item_amount: history.item_amount,
            silver_amount: history.silver_amount,
            ts: history.timestamp,
            snapshot_hash: history.snapshot_hash.clone(),
            observed_at: history.observed_at,
        }
    }
}

/// Convert a stored gold point to a push row.
impl From<&CloudPushGold> for CloudGoldRow {
    fn from(gold: &CloudPushGold) -> Self {
        Self {
            server_id: gold.server_id,
            ts: gold.timestamp,
            price: gold.price,
            observed_at: gold.observed_at,
        }
    }
}

/// Chunk push rows into request-sized batches.
#[must_use]
pub fn chunks(rows: &[CloudRow]) -> Vec<&[CloudRow]> {
    rows.chunks(ROW_BATCH).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pull_response_decodes_missing_tables_as_empty() {
        let pull: CloudPull = serde_json::from_str(r#"{"orders":[]}"#).expect("decode");
        assert!(pull.is_empty());
        assert_eq!(pull.newest_observed_at(), None);
    }

    #[test]
    fn pull_response_round_trips_and_tracks_newest() {
        let json = r#"{
            "orders": [{"device":"d","server_id":2,"order_id":1,"item_type_id":"T4_SOUL",
                        "item_group_type_id":null,"location_id":"4002","quality_level":1,
                        "enchantment_level":0,"unit_price_silver":100,"amount":2,
                        "auction_type":"offer","expires":null,"source":"offers",
                        "observed_at":500,"snapshot_hash":"h1"}],
            "histories": [],
            "gold": [{"device":"d","server_id":2,"ts":10,"price":4200,"observed_at":900}]
        }"#;
        let pull: CloudPull = serde_json::from_str(json).expect("decode");
        assert_eq!(pull.orders.len(), 1);
        assert_eq!(pull.gold.len(), 1);
        assert_eq!(pull.newest_observed_at(), Some(900));
    }

    #[test]
    fn pushed_rows_tag_their_table() {
        let row = CloudRow::Gold(CloudGoldRow {
            server_id: 2,
            ts: 10,
            price: 4200,
            observed_at: 900,
        });
        let value = serde_json::to_value(&row).expect("encode");
        assert_eq!(value["kind"], "gold");
        assert_eq!(value["price"], 4200);
    }
}
