//! Phase 4 integration lock: one store, one refresh loop.
//!
//! Capture-style observations are inserted, the three tabs (Live, Price
//! Checker, Best board) are queried, then the same identical snapshots are
//! refreshed a second time. After the refresh the three tabs must report the
//! same newest timestamp for a scope, with no duplicate rows.

use albion_rust_albion::{AuctionSource, MarketOrder, MarketOrdersObservation, Observation};
use albion_rust_market::{
    BoardQuery, FreshnessScope, PriceSource, Side, build_board_with_store, live_freshness_samples,
    local_quotes, price_check, report_board_against_live, report_price_check_against_live,
};
use albion_rust_store::Store;

const ITEM: &str = "T4_SOUL";
const CITY: &str = "0007";
const QUALITY: i64 = 1;
const ENCHANT: i64 = 0;

/// A capture-style market-orders snapshot for one city: one sell listing and
/// one buy order under a fixed snapshot hash (the same shape capture produces
/// when an identical market snapshot arrives again).
fn snapshot(hash: &str) -> Observation {
    Observation::MarketOrders(MarketOrdersObservation {
        source: AuctionSource::Offers,
        server_id: None,
        location_id: CITY.to_string(),
        context: None,
        snapshot_hash: hash.to_string(),
        orders: vec![
            MarketOrder {
                id: 1,
                item_type_id: ITEM.to_string(),
                location_id: Some(CITY.to_string()),
                quality_level: Some(QUALITY),
                enchantment_level: Some(ENCHANT),
                unit_price_silver: 910_000,
                amount: 5,
                auction_type: "offer".to_string(),
                ..Default::default()
            },
            MarketOrder {
                id: 2,
                item_type_id: ITEM.to_string(),
                location_id: Some(CITY.to_string()),
                quality_level: Some(QUALITY),
                enchantment_level: Some(ENCHANT),
                unit_price_silver: 800_000,
                amount: 3,
                auction_type: "request".to_string(),
                ..Default::default()
            },
        ],
    })
}

fn board_query() -> BoardQuery {
    BoardQuery {
        server: albion_rust_core::server::ServerId::Asia,
        item_type_id: ITEM.to_string(),
        quality_level: QUALITY,
        enchantment_level: ENCHANT,
        cities: Vec::new(),
        source: PriceSource::Local,
        endpoint: None,
        max_age: std::time::Duration::from_secs(600),
        max_local_age: std::time::Duration::ZERO,
        no_cache: false,
        timeout: std::time::Duration::from_secs(5),
    }
}

/// Capture-style insert → query → refresh twice with identical snapshots.
///
/// The second identical insert must not create duplicate rows; it must advance
/// `last_seen_at`, and Price Checker and the Best board must see that same
/// newest timestamp as Live for the scope.
#[test]
fn identical_refresh_advances_every_tab_to_the_same_newest_timestamp() {
    let mut store = Store::open_in_memory().expect("open");
    let now = 1_700_000_000_000i64;
    let first_seen = now - 86_400_000;
    let refreshed_at = now - 60_000;

    let inserted = store
        .insert_observations(&[snapshot("market-snap")], first_seen)
        .expect("first insert");
    assert_eq!(inserted, 2);
    assert_eq!(store.order_count(), 2);

    // First refresh: same snapshot one day later.
    store
        .insert_observations(&[snapshot("market-snap")], refreshed_at)
        .expect("identical refresh");
    assert_eq!(
        store.order_count(),
        2,
        "no duplicate rows on re-observation"
    );

    let live = store.latest_orders(ITEM, Some(CITY)).expect("live");
    assert_eq!(live.len(), 2);
    assert!(
        live.iter()
            .all(|order| order.observed_at == first_seen && order.last_seen_at == refreshed_at),
        "re-observation advances freshness but keeps the first capture time"
    );
    let live_ts = live[0].last_seen_at;

    let rows = price_check(&store, ITEM, Some(QUALITY), Some(ENCHANT)).expect("price check");
    assert_eq!(rows.len(), 1, "one Thetford row");
    assert_eq!(rows[0].sell_at, Some(live_ts));
    assert_eq!(rows[0].buy_at, Some(live_ts));

    let quotes = local_quotes(&store, ITEM, QUALITY, ENCHANT, &[], None).expect("quotes");
    assert_eq!(quotes.len(), 1);
    assert_eq!(quotes[0].quote.cheapest_ask_at, Some(live_ts));
    assert_eq!(quotes[0].quote.best_bid_at, Some(live_ts));

    let built = build_board_with_store(&store, &board_query(), now).expect("board");
    assert!(built.warning.is_none(), "fresh rows stay inside the window");
    let thetford = built
        .board
        .quotes
        .iter()
        .find(|entry| entry.city == "Thetford")
        .expect("Thetford quote");
    assert_eq!(thetford.quote.cheapest_ask_at, Some(live_ts));
    assert_eq!(thetford.quote.best_bid_at, Some(live_ts));

    // The cross-tab freshness report agrees once every tab reads the same
    // newest timestamp.
    assert!(
        report_price_check_against_live(&store, ITEM, None, &rows)
            .expect("report")
            .is_empty(),
        "Price Checker is not lagging Live"
    );
    assert!(
        report_board_against_live(&store, &built.board).is_empty(),
        "Best board is not lagging Live"
    );
    let live_scope = live_freshness_samples(&store, Some(ITEM), Some(CITY)).expect("samples");
    assert_eq!(
        live_scope.get(&FreshnessScope::new(ITEM, CITY, Side::Sell)),
        Some(&Some(live_ts))
    );
    assert_eq!(
        live_scope.get(&FreshnessScope::new(ITEM, CITY, Side::Buy)),
        Some(&Some(live_ts))
    );
}

/// Freshness wins across the shared cloud: an older cheap local capture plus a
/// newer (more expensive) cloud row for the same scope must make Live, Price
/// Checker and the Best board all show the newer price and the newer
/// timestamp, with no divergence banner.
#[test]
fn a_newer_cloud_row_wins_over_an_older_cheaper_local_row_in_every_tab() {
    use albion_rust_market::{freshness, price_check, report_board_against_live};
    use albion_rust_store::CloudPushOrder;

    let mut store = Store::open_in_memory().expect("open");
    let now = 1_700_000_000_000i64;
    let old_at = now - 2 * 86_400_000;
    let fresh_at = now - 60_000;

    // Old, cheap local capture: a day-old price the partner already left.
    store
        .insert_observations(&[snapshot("old-local")], old_at)
        .expect("old local insert");

    // Fresh cloud row from the partner, more expensive than the old local one.
    let pushed = CloudPushOrder {
        server_id: i64::from(albion_rust_core::server::ServerId::Asia.numeric()),
        order_id: 99,
        item_type_id: ITEM.to_string(),
        item_group_type_id: Some(ITEM.to_string()),
        location_id: CITY.to_string(),
        quality_level: QUALITY,
        enchantment_level: ENCHANT,
        unit_price_silver: 2_000_000,
        amount: 1,
        auction_type: "offer".to_string(),
        expires: None,
        source: "cloud:partner:offers".to_string(),
        observed_at: fresh_at,
        snapshot_hash: "fresh-cloud".to_string(),
    };
    store
        .insert_cloud_rows(&[pushed], &[], &[])
        .expect("cloud pull");

    // Live: the fresh cloud order is the newest offer in the slice.
    let live = store
        .latest_orders(ITEM, Some(CITY))
        .expect("live snapshot");
    let newest_ask = live
        .iter()
        .filter(|order| order.auction_type == "offer" && order.location_id == CITY)
        .max_by_key(|order| order.last_seen_at)
        .expect("an offer");
    assert_eq!(newest_ask.last_seen_at, fresh_at);
    assert_eq!(newest_ask.unit_price_silver, 2_000_000);

    // Price Checker: the fresh cloud offer sets the Thetford row.
    let rows = price_check(&store, ITEM, Some(QUALITY), Some(ENCHANT)).expect("price check");
    let thetford = rows
        .iter()
        .find(|row| row.city == "Thetford")
        .expect("Thetford row");
    assert_eq!(thetford.sell_price, Some(200));
    assert_eq!(thetford.sell_at, Some(fresh_at));

    // Best board: same price and same newest timestamp, no age cutoff, no banner.
    let built = build_board_with_store(&store, &board_query(), now).expect("board");
    let quote = built
        .board
        .quotes
        .iter()
        .find(|entry| entry.city == "Thetford")
        .expect("Thetford quote");
    assert_eq!(quote.quote.cheapest_ask, Some(200));
    assert_eq!(quote.quote.cheapest_ask_at, Some(fresh_at));
    assert!(
        report_board_against_live(&store, &built.board).is_empty(),
        "Best board agrees with Live"
    );
    assert_eq!(
        freshness(Some(quote.quote.cheapest_ask_at.unwrap()), now).label,
        "1m"
    );
}
