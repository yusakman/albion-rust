//! End-to-end board construction: AODP fetch (+cache) merged with local data.

use std::path::Path;
use std::time::Duration;

use albion_rust_aodp::{PricesRequest, ReadClient};
use albion_rust_core::ServerId;
use albion_rust_store::{AodpPriceRecord, Store, StoreError};
use thiserror::Error;

use crate::board::{Board, BoardSource, CityQuote};
use crate::source::{local_quotes, quotes_from_cached};

/// Errors from [`build_board`].
#[derive(Debug, Error)]
pub enum MarketError {
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("aodp error: {0}")]
    Aodp(#[from] albion_rust_aodp::AodpError),
    #[error("runtime error: {0}")]
    Runtime(String),
}

/// Which sources to combine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PriceSource {
    /// AODP plus local, newer value per side wins.
    Auto,
    /// AODP read API only.
    Aodp,
    /// Local captured observations only.
    Local,
}

/// Parameters for a board build.
#[derive(Debug, Clone)]
pub struct BoardQuery {
    pub server: ServerId,
    pub item_type_id: String,
    pub quality_level: i64,
    pub enchantment_level: i64,
    pub cities: Vec<String>,
    pub source: PriceSource,
    /// Override the AODP base URL (tests / mock server).
    pub endpoint: Option<String>,
    /// Cache freshness window.
    pub max_age: Duration,
    /// Ignore the cache read (fresh data is still written back).
    pub no_cache: bool,
    pub timeout: Duration,
}

/// A built board plus any non-fatal warning (e.g. AODP was unreachable).
#[derive(Debug)]
pub struct BuiltBoard {
    pub board: Board,
    pub warning: Option<String>,
}

/// Open `db_path` and build a board for `query`.
pub fn build_board(
    db_path: &Path,
    query: &BoardQuery,
    now: i64,
) -> Result<BuiltBoard, MarketError> {
    let store = Store::open(db_path)?;
    build_board_with_store(&store, query, now)
}

/// Build a board using an already-open store.
pub fn build_board_with_store(
    store: &Store,
    query: &BoardQuery,
    now: i64,
) -> Result<BuiltBoard, MarketError> {
    let aodp_id = crate::enchanted_id(&query.item_type_id, query.enchantment_level);

    let mut warning = None;
    let mut aodp_quotes = Vec::new();
    if query.source != PriceSource::Local {
        match fetch_aodp_quotes(store, query, &aodp_id, now) {
            Ok(quotes) => aodp_quotes = quotes,
            Err(error) => {
                warning = Some(format!("AODP unavailable ({error}); using local data only"));
            }
        }
    }

    let local = if query.source != PriceSource::Aodp {
        local_quotes(
            store,
            &query.item_type_id,
            query.quality_level,
            query.enchantment_level,
            &query.cities,
        )?
    } else {
        Vec::new()
    };

    let board = match query.source {
        PriceSource::Aodp => Board::from_quotes(
            query.item_type_id.clone(),
            query.quality_level,
            query.enchantment_level,
            query.server,
            BoardSource::Aodp,
            now,
            aodp_quotes,
        ),
        PriceSource::Local => Board::from_quotes(
            query.item_type_id.clone(),
            query.quality_level,
            query.enchantment_level,
            query.server,
            BoardSource::Local,
            now,
            local,
        ),
        PriceSource::Auto => Board::merge(
            query.item_type_id.clone(),
            query.quality_level,
            query.enchantment_level,
            query.server,
            now,
            aodp_quotes,
            local,
        ),
    };

    Ok(BuiltBoard { board, warning })
}

fn fetch_aodp_quotes(
    store: &Store,
    query: &BoardQuery,
    aodp_id: &str,
    now: i64,
) -> Result<Vec<CityQuote>, MarketError> {
    let server_numeric = i64::from(query.server.numeric());
    if !query.no_cache {
        let cached = store.aodp_prices(server_numeric, aodp_id, query.quality_level)?;
        let fresh = cached
            .iter()
            .map(|record| record.fetched_at)
            .max()
            .is_some_and(|fetched| now.saturating_sub(fetched) <= query.max_age.as_millis() as i64);
        if !cached.is_empty() && fresh {
            return Ok(quotes_from_cached(&cached, &query.cities));
        }
    }

    let client = match &query.endpoint {
        Some(url) => ReadClient::new(url.clone(), query.timeout)?,
        None => ReadClient::from_server(query.server, query.timeout)?,
    };
    let request = PricesRequest::new([aodp_id.to_string()])
        .with_locations(query.cities.iter().cloned())
        .with_qualities([u8::try_from(query.quality_level).unwrap_or(1)]);
    let runtime =
        tokio::runtime::Runtime::new().map_err(|error| MarketError::Runtime(error.to_string()))?;
    let rows = runtime.block_on(client.fetch_prices(&request))?;

    let records: Vec<AodpPriceRecord> = rows
        .iter()
        .map(|row| AodpPriceRecord {
            server_id: server_numeric,
            item_type_id: aodp_id.to_string(),
            quality_level: row.quality,
            location_id: row.city.clone(),
            sell_price_min: row.sell_price_min,
            sell_price_min_date: row.cheapest_ask().map(|_| row.sell_price_min_date.clone()),
            buy_price_max: row.buy_price_max,
            buy_price_max_date: row.best_bid().map(|_| row.buy_price_max_date.clone()),
            fetched_at: now,
        })
        .collect();
    store.upsert_aodp_prices(&records)?;
    Ok(quotes_from_cached(&records, &query.cities))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::board::{BoardSource as Source, Quote};
    use albion_rust_albion::{AuctionSource, MarketOrder, MarketOrdersObservation, Observation};
    use albion_rust_store::Store;

    fn order(id: i64, location: &str, kind: &str, wire: i64) -> MarketOrder {
        MarketOrder {
            id,
            item_type_id: "T4_SOUL".to_string(),
            location_id: Some(location.to_string()),
            unit_price_silver: wire,
            amount: 1,
            auction_type: kind.to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn local_source_skips_aodp_and_merges_nothing() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: "h".to_string(),
                    orders: vec![order(1, "0007", "offer", 910_000)],
                })],
                1_000,
            )
            .unwrap();

        let query = BoardQuery {
            server: ServerId::Asia,
            item_type_id: "T4_SOUL".to_string(),
            quality_level: 0,
            enchantment_level: 0,
            cities: Vec::new(),
            source: PriceSource::Local,
            endpoint: None,
            max_age: Duration::from_secs(600),
            no_cache: false,
            timeout: Duration::from_secs(5),
        };
        let built = build_board_with_store(&store, &query, 2_000).expect("build");
        assert!(built.warning.is_none());
        assert_eq!(built.board.source, Source::Local);
        assert_eq!(built.board.quotes.len(), 1);
        assert_eq!(built.board.quotes[0].city, "Thetford");
        assert_eq!(
            built.board.quotes[0].quote,
            Quote {
                best_bid: None,
                best_bid_at: None,
                cheapest_ask: Some(91),
                cheapest_ask_at: Some(1_000),
            }
        );
    }
}
