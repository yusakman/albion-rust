//! End-to-end board construction: AODP fetch (+cache) merged with local data.

use std::path::Path;
use std::time::Duration;

use albion_rust_aodp::{PricesRequest, ReadClient};
use albion_rust_core::ServerId;
use albion_rust_store::{AodpPriceRecord, Store, StoreError};
use thiserror::Error;

use crate::board::{Board, BoardSource, CityQuote};
use crate::source::{local_quotes_detailed, quotes_from_cached, stale_cities};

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
    /// Local observations older than this are ignored (zero disables the cap).
    ///
    /// Market orders are re-seen every time a city's market is opened, so a
    /// row whose newest observation is older than this was almost certainly
    /// delisted or bought since — showing it would present a stale price.
    pub max_local_age: Duration,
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
///
/// The query may address the item either as its base id (`T6_X`) with an
/// explicit `enchantment_level`, or as the enchanted id captured rows use
/// (`T6_X@3`). Both legs are resolved from the base id so AODP and local data
/// always refer to the same item.
pub fn build_board_with_store(
    store: &Store,
    query: &BoardQuery,
    now: i64,
) -> Result<BuiltBoard, MarketError> {
    let (base_id, inline_enchant) = crate::split_enchanted_id(&query.item_type_id);
    let enchantment_level = if query.enchantment_level > 0 {
        query.enchantment_level
    } else {
        inline_enchant.unwrap_or(query.enchantment_level)
    };
    let aodp_id = crate::enchanted_id(base_id, enchantment_level);

    let mut warning = None;
    let mut aodp_quotes = fetch_aodp(store, query, &aodp_id, now, &mut warning);

    let mut local_skipped = 0usize;
    let mut local_newest_skipped_at = None;
    let local = if query.source != PriceSource::Aodp {
        let min_observed_at = (query.max_local_age > Duration::ZERO)
            .then(|| now - query.max_local_age.as_millis() as i64);
        let detailed = local_quotes_detailed(
            store,
            base_id,
            query.quality_level,
            enchantment_level,
            &query.cities,
            min_observed_at,
        )?;
        local_skipped = detailed.skipped_stale;
        local_newest_skipped_at = detailed.newest_skipped_at;
        detailed.quotes
    } else {
        Vec::new()
    };
    if local_skipped > 0 && local.is_empty() {
        warning = Some(format!(
            "all local rows are older than the {} window (newest {} ago); showing no local prices",
            crate::short_age(query.max_local_age.as_secs() as i64),
            crate::freshness(local_newest_skipped_at, now).label,
        ));
    }

    let mut board = make_board(
        query,
        base_id,
        enchantment_level,
        now,
        aodp_quotes.clone(),
        &local,
    );

    // A board can merge a cached AODP side whose own date is a near-tie with
    // the capture (second-granularity AODP dates vs millisecond captures), so
    // a fresh capture can still lose. When a local capture beats the merged
    // board, force one cache-bypassing AODP fetch and merge again; bounded to
    // a single retry so a dead read API cannot spin.
    if query.source == PriceSource::Auto && !stale_cities(&board, &local).is_empty() {
        let mut retry_query = query.clone();
        retry_query.no_cache = true;
        let mut retry_warning = None;
        let fresh = fetch_aodp(store, &retry_query, &aodp_id, now, &mut retry_warning);
        if retry_warning.is_some() {
            warning = retry_warning;
        }
        if !fresh.is_empty() {
            aodp_quotes = fresh;
            board = make_board(query, base_id, enchantment_level, now, aodp_quotes, &local);
        }
    }

    Ok(BuiltBoard { board, warning })
}

fn make_board(
    query: &BoardQuery,
    base_id: &str,
    enchantment_level: i64,
    now: i64,
    aodp_quotes: Vec<CityQuote>,
    local: &[CityQuote],
) -> Board {
    match query.source {
        PriceSource::Aodp => Board::from_quotes(
            base_id,
            query.quality_level,
            enchantment_level,
            query.server,
            BoardSource::Aodp,
            now,
            aodp_quotes,
        ),
        PriceSource::Local => Board::from_quotes(
            base_id,
            query.quality_level,
            enchantment_level,
            query.server,
            BoardSource::Local,
            now,
            local.to_vec(),
        ),
        PriceSource::Auto => Board::merge(
            base_id,
            query.quality_level,
            enchantment_level,
            query.server,
            now,
            aodp_quotes,
            local.to_vec(),
        ),
    }
}

fn fetch_aodp(
    store: &Store,
    query: &BoardQuery,
    aodp_id: &str,
    now: i64,
    warning: &mut Option<String>,
) -> Vec<CityQuote> {
    if query.source == PriceSource::Local {
        return Vec::new();
    }
    match fetch_aodp_quotes(store, query, aodp_id, now) {
        Ok(quotes) => quotes,
        Err(error) => {
            *warning = Some(format!("AODP unavailable ({error}); using local data only"));
            Vec::new()
        }
    }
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
    fn local_board_compares_only_the_requested_quality() {
        let mut store = Store::open_in_memory().expect("open");
        let mut orders = Vec::new();
        for (id, city, quality, price) in [
            (1, "0007", Some(1), 900_000),
            (2, "4002", Some(1), 950_000),
            (3, "0007", Some(4), 400_000),
            (4, "4002", Some(4), 420_000),
        ] {
            orders.push(MarketOrder {
                id,
                item_type_id: "T4_SOUL".to_string(),
                location_id: Some(city.to_string()),
                quality_level: quality,
                enchantment_level: Some(0),
                unit_price_silver: price,
                amount: 1,
                auction_type: "offer".to_string(),
                ..Default::default()
            });
        }
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: "h".to_string(),
                    orders,
                })],
                1_000,
            )
            .unwrap();

        let query = |quality_level| BoardQuery {
            server: ServerId::Asia,
            item_type_id: "T4_SOUL".to_string(),
            quality_level,
            enchantment_level: 0,
            cities: Vec::new(),
            source: PriceSource::Local,
            endpoint: None,
            max_age: Duration::from_secs(600),
            max_local_age: Duration::ZERO,
            no_cache: false,
            timeout: Duration::from_secs(5),
        };
        let excellent = build_board_with_store(&store, &query(4), 2_000).expect("build");
        assert_eq!(excellent.board.quotes.len(), 2);
        assert!(
            excellent
                .board
                .quotes
                .iter()
                .all(|entry| entry.quote.cheapest_ask == Some(40)
                    || entry.quote.cheapest_ask == Some(42))
        );
        let normal = build_board_with_store(&store, &query(1), 2_000).expect("build");
        assert_eq!(normal.board.quotes.len(), 2);
        assert!(
            normal
                .board
                .quotes
                .iter()
                .all(|entry| entry.quote.cheapest_ask == Some(90)
                    || entry.quote.cheapest_ask == Some(95))
        );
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
            max_local_age: Duration::ZERO,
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

    /// A board query for the local-only path, with an explicit staleness cap.
    fn local_query(item_type_id: &str, quality_level: i64, enchantment_level: i64) -> BoardQuery {
        BoardQuery {
            server: ServerId::Asia,
            item_type_id: item_type_id.to_string(),
            quality_level,
            enchantment_level,
            cities: Vec::new(),
            source: PriceSource::Local,
            endpoint: None,
            max_age: Duration::from_secs(600),
            max_local_age: Duration::from_secs(12 * 60 * 60),
            no_cache: false,
            timeout: Duration::from_secs(5),
        }
    }

    /// Capture stores enchanted orders under `<base>@N`; a query that addresses
    /// the item as `<base>` plus a separate enchantment level must find them.
    #[test]
    fn base_item_id_with_enchant_level_resolves_captured_rows() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "4002".to_string(),
                    context: None,
                    snapshot_hash: "h".to_string(),
                    orders: vec![MarketOrder {
                        id: 1,
                        item_type_id: "T6_CAPEITEM_MORGANA@3".to_string(),
                        location_id: Some("4002".to_string()),
                        quality_level: Some(4),
                        enchantment_level: Some(3),
                        unit_price_silver: 9_000_000,
                        amount: 1,
                        auction_type: "offer".to_string(),
                        ..Default::default()
                    }],
                })],
                1_000,
            )
            .unwrap();

        let built =
            build_board_with_store(&store, &local_query("T6_CAPEITEM_MORGANA", 4, 3), 2_000)
                .expect("build");
        assert_eq!(built.board.quotes.len(), 1);
        assert_eq!(built.board.quotes[0].city, "Fort Sterling");
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(900));
        // The board identity is the base id plus the resolved enchantment.
        assert_eq!(built.board.item_type_id, "T6_CAPEITEM_MORGANA");
        assert_eq!(built.board.enchantment_level, 3);

        // Passing the enchanted id directly also works.
        let built =
            build_board_with_store(&store, &local_query("T6_CAPEITEM_MORGANA@3", 4, 0), 2_000)
                .expect("build");
        assert_eq!(built.board.quotes.len(), 1);
        assert_eq!(built.board.enchantment_level, 3);
    }

    /// Phase 1.5 (RC-9): a slice is additive, so a later snapshot that no
    /// longer lists an order does not erase it; the order stays until its own
    /// `last_seen_at` falls outside the freshness window. A price the newer
    /// snapshot does list wins over the older observation of the same order.
    #[test]
    fn a_newer_snapshot_adds_to_the_listing_and_supersedes_the_same_order() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: "old".to_string(),
                    orders: vec![order(1, "0007", "offer", 910_000)],
                })],
                100_000,
            )
            .unwrap();
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: "new".to_string(),
                    orders: vec![order(2, "0007", "offer", 950_000)],
                })],
                200_000,
            )
            .unwrap();

        // Inside the freshness window both orders are in the slice, so the
        // cheaper older one is still visible (it was not seen to be sold).
        let built =
            build_board_with_store(&store, &local_query("T4_SOUL", 0, 0), 200_000).expect("build");
        assert_eq!(built.board.quotes.len(), 1);
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(91));

        // With the staleness cap disabled (`Duration::ZERO`) it never hides the
        // older row; the additive slice is the trade-off, not a lost snapshot.
        let mut query = local_query("T4_SOUL", 0, 0);
        query.max_local_age = Duration::ZERO;
        let built = build_board_with_store(&store, &query, 200_000).expect("build");
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(91));

        // Once the older order's own `last_seen_at` is past a tight window it
        // ages out and the newer one is what the board shows.
        let mut tight = local_query("T4_SOUL", 0, 0);
        tight.max_local_age = Duration::from_millis(50_000);
        let built = build_board_with_store(&store, &tight, 200_000).expect("build");
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(95));

        // Re-observing the same order with a newer price supersedes its older
        // price even inside the additive slice.
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: "newer-same-order".to_string(),
                    orders: vec![order(2, "0007", "offer", 800_000)],
                })],
                300_000,
            )
            .unwrap();
        let built =
            build_board_with_store(&store, &local_query("T4_SOUL", 0, 0), 300_000).expect("build");
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(80));
    }

    /// A slice whose newest snapshot is older than `max_local_age` is dropped,
    /// while a freshly captured one for another city still shows.
    #[test]
    fn stale_local_observations_are_dropped() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: "old".to_string(),
                    orders: vec![order(1, "0007", "offer", 910_000)],
                })],
                100_000,
            )
            .unwrap();
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "4002".to_string(),
                    context: None,
                    snapshot_hash: "new".to_string(),
                    orders: vec![order(2, "4002", "offer", 950_000)],
                })],
                200_000,
            )
            .unwrap();

        let now = 100_000 + 12 * 60 * 60 * 1000 + 1;
        let built =
            build_board_with_store(&store, &local_query("T4_SOUL", 0, 0), now).expect("build");
        assert_eq!(built.board.quotes.len(), 1);
        assert_eq!(built.board.quotes[0].city, "Fort Sterling");
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(95));
    }

    /// The default window is a day, not zero: a capture older than that is
    /// stale and the board says so instead of presenting it as live.
    #[test]
    fn default_local_window_drops_day_old_observations_with_a_warning() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "4002".to_string(),
                    context: None,
                    snapshot_hash: "old".to_string(),
                    orders: vec![order(1, "4002", "offer", 910_000)],
                })],
                100_000,
            )
            .unwrap();

        let mut query = local_query("T4_SOUL", 0, 0);
        query.max_local_age = crate::DEFAULT_MAX_LOCAL_AGE;
        let built = build_board_with_store(&store, &query, 100_000 + 30 * 24 * 60 * 60 * 1000)
            .expect("build");
        assert!(
            built.board.quotes.is_empty(),
            "day-old captures must not be presented as a live quote"
        );
        let warning = built.warning.expect("stale local data must be reported");
        assert!(
            warning.contains("older than") && warning.contains("30d"),
            "warning must name the age that was dropped: {warning}"
        );

        // Inside the window the same row is still shown.
        let built =
            build_board_with_store(&store, &query, 100_000 + 60 * 60 * 1000).expect("build");
        assert_eq!(built.board.quotes.len(), 1);
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(91));
    }

    /// Zero disables the cap entirely for callers that want every location.
    #[test]
    fn zero_local_window_keeps_everything() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: None,
                    location_id: "4002".to_string(),
                    context: None,
                    snapshot_hash: "old".to_string(),
                    orders: vec![order(1, "4002", "offer", 910_000)],
                })],
                100_000,
            )
            .unwrap();
        let mut query = local_query("T4_SOUL", 0, 0);
        query.max_local_age = Duration::ZERO;
        let built = build_board_with_store(&store, &query, 100_000 + 30 * 24 * 60 * 60 * 1000)
            .expect("build");
        assert_eq!(built.board.quotes.len(), 1);
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(91));
    }

    /// A repeated identical snapshot advances `last_seen_at`, so an order that
    /// is still listed stays inside the default window and its board quote
    /// carries the fresh timestamp.
    #[test]
    fn reobserved_snapshot_stays_inside_the_default_window() {
        let mut store = Store::open_in_memory().expect("open");
        let observation = Observation::MarketOrders(MarketOrdersObservation {
            source: AuctionSource::Offers,
            server_id: None,
            location_id: "4002".to_string(),
            context: None,
            snapshot_hash: "same".to_string(),
            orders: vec![order(1, "4002", "offer", 910_000)],
        });
        store
            .insert_observations(std::slice::from_ref(&observation), 100_000)
            .unwrap();
        let now = 100_000 + 2 * 24 * 60 * 60 * 1000;
        store
            .insert_observations(&[observation], now - 5_000)
            .unwrap();

        let built =
            build_board_with_store(&store, &local_query("T4_SOUL", 0, 0), now).expect("build");
        assert_eq!(built.board.quotes.len(), 1);
        assert_eq!(built.board.quotes[0].quote.cheapest_ask, Some(91));
        assert_eq!(
            built.board.quotes[0].quote.cheapest_ask_at,
            Some(now - 5_000)
        );
        assert!(built.warning.is_none());
    }

    /// A fresh local capture must beat a cached AODP row whose own date is
    /// slightly later, even while that AODP row is still inside the cache
    /// freshness window. Regression for "Best price shows yesterday's numbers
    /// although the Live tab just captured the item".
    #[test]
    fn newer_local_capture_beats_a_still_fresh_aodp_cache_entry() {
        let mut store = Store::open_in_memory().expect("open");
        // AODP says Martlock asks 500, dated 2026-12-24T10:30:00 UTC.
        store
            .upsert_aodp_prices(&[AodpPriceRecord {
                server_id: 2,
                item_type_id: "T4_RELIC".to_string(),
                quality_level: 1,
                location_id: "Martlock".to_string(),
                sell_price_min: 500,
                sell_price_min_date: Some("2026-12-24T10:30:00".to_string()),
                buy_price_max: 0,
                buy_price_max_date: None,
                fetched_at: 1_800_000_000_000,
            }])
            .unwrap();
        // A local capture is stamped 10:31 UTC - one minute newer.
        let observed_at = 1_798_108_260_000;
        store
            .insert_observations(
                &[Observation::MarketOrders(MarketOrdersObservation {
                    source: AuctionSource::Offers,
                    server_id: Some(ServerId::Asia),
                    location_id: "3004".to_string(),
                    context: None,
                    snapshot_hash: "local".to_string(),
                    orders: vec![MarketOrder {
                        id: 1,
                        item_type_id: "T4_RELIC".to_string(),
                        location_id: Some("3004".to_string()),
                        quality_level: Some(1),
                        enchantment_level: Some(0),
                        unit_price_silver: 3_740_000,
                        amount: 1,
                        auction_type: "offer".to_string(),
                        ..Default::default()
                    }],
                })],
                observed_at,
            )
            .unwrap();

        let mut query = local_query("T4_RELIC", 1, 0);
        query.source = PriceSource::Auto;
        query.endpoint = Some("http://127.0.0.1:1".to_string());
        query.timeout = Duration::from_millis(50);
        let built = build_board_with_store(&store, &query, observed_at + 10_000).expect("build");
        let martlock = built
            .board
            .quotes
            .iter()
            .find(|entry| entry.city == "Martlock")
            .expect("martlock row");
        assert_eq!(martlock.quote.cheapest_ask, Some(374));
    }
}
