//! One freshness model shared by every tab.
//!
//! Live's AGE column, the Price Checker rows and the Best board all describe
//! "*when was this price last seen*" the same way: the newest `last_seen_at`
//! (or AODP timestamp) for a slice, rendered with the same label and the same
//! three-tier colour buckets. Tabs therefore agree on when a row stopped being
//! fresh; none of them treats "the row was first captured yesterday" as
//! "the price is a day old".

/// Age of a timestamp in whole seconds, clamped at zero for clock skew.
#[must_use]
pub fn age_secs(timestamp: i64, now: i64) -> i64 {
    (now - timestamp).max(0) / 1000
}

/// How a freshness timestamp should be presented.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AgeBucket {
    /// Seen within the last [`FRESH_SECS`] seconds.
    Fresh,
    /// Older than fresh but within [`RECENT_SECS`] seconds.
    Recent,
    /// Older than [`RECENT_SECS`] seconds: visibly stale.
    Stale,
    /// No timestamp was reported for the slice.
    Unknown,
}

/// Upper bound (inclusive below) for the "fresh" bucket: under a minute.
pub const FRESH_SECS: i64 = 60;
/// Upper bound for the "recent" bucket: under an hour.
pub const RECENT_SECS: i64 = 3_600;
/// Anything at or above this age is stale and must be visible as such.
pub const STALE_SECS: i64 = 86_400;

/// Bucket a timestamp falls into.
#[must_use]
pub fn age_bucket(timestamp: Option<i64>, now: i64) -> AgeBucket {
    let Some(timestamp) = timestamp else {
        return AgeBucket::Unknown;
    };
    let secs = age_secs(timestamp, now);
    if secs < FRESH_SECS {
        AgeBucket::Fresh
    } else if secs < RECENT_SECS {
        AgeBucket::Recent
    } else {
        AgeBucket::Stale
    }
}

/// Compact duration label for an elapsed number of seconds (`5s`, `2m`,
/// `3h`, `4d`).
#[must_use]
pub fn short_age(seconds: i64) -> String {
    let seconds = seconds.max(0);
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3_600 {
        format!("{}m", seconds / 60)
    } else if seconds < STALE_SECS {
        format!("{}h", seconds / 3_600)
    } else {
        format!("{}d", seconds / STALE_SECS)
    }
}

/// The rendered freshness of one timestamp.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Freshness {
    /// Compact age label (`5s`, `2m`, `1d`) or `-` when unknown.
    pub label: String,
    /// Colour tier for the label.
    pub bucket: AgeBucket,
    /// Age in whole seconds, `None` when no timestamp was given.
    pub age_secs: Option<i64>,
}

/// Compute the label + bucket for a freshness timestamp (unix millis), or
/// `Unknown` / `-` when the slice carried no timestamp.
#[must_use]
pub fn freshness(timestamp: Option<i64>, now: i64) -> Freshness {
    match timestamp {
        Some(timestamp) => {
            let secs = age_secs(timestamp, now);
            Freshness {
                label: short_age(secs),
                bucket: age_bucket(Some(timestamp), now),
                age_secs: Some(secs),
            }
        }
        None => Freshness {
            label: "-".to_string(),
            bucket: AgeBucket::Unknown,
            age_secs: None,
        },
    }
}

/// The newest timestamp among `timestamps`, ignoring `None`/zero entries.
#[must_use]
pub fn newest(timestamps: impl IntoIterator<Item = i64>) -> Option<i64> {
    timestamps.into_iter().filter(|t| *t > 0).max()
}

/// Which side of a market order a freshness slice describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Side {
    /// Sell listing (`auction_type = "offer"`).
    Sell,
    /// Buy order (`auction_type = "request"`).
    Buy,
}

impl Side {
    /// Map a stored `auction_type` to a side, `None` for unknown values.
    #[must_use]
    pub fn from_auction_type(auction_type: &str) -> Option<Self> {
        match auction_type {
            "offer" => Some(Self::Sell),
            "request" => Some(Self::Buy),
            _ => None,
        }
    }

    /// The stored `auction_type` string.
    #[must_use]
    pub fn auction_type(self) -> &'static str {
        match self {
            Self::Sell => "offer",
            Self::Buy => "request",
        }
    }
}

/// The slice identity every tab's freshness is compared on: item, canonical
/// city and side (the same partition the latest-orders query ranks on, folded
/// by [`crate::canonical_location`] so a bank and market zone id are one city).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FreshnessScope {
    pub item_type_id: String,
    pub location: String,
    pub side: Side,
}

impl FreshnessScope {
    /// Build a scope, folding `location` to its canonical city name.
    #[must_use]
    pub fn new(item_type_id: &str, location: &str, side: Side) -> Self {
        Self {
            item_type_id: item_type_id.to_string(),
            location: crate::locations::canonical_location(location),
            side,
        }
    }
}

/// Which tab a freshness timestamp came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FreshnessSource {
    /// The Live snapshot table.
    Live,
    /// The Price Checker rows.
    PriceChecker,
    /// The Best Price board.
    BestBoard,
}

impl FreshnessSource {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::PriceChecker => "price_checker",
            Self::BestBoard => "best_board",
        }
    }
}

/// One scope where a tab's newest timestamp is older than another tab's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreshnessDivergence {
    pub scope: FreshnessScope,
    /// The newer timestamp (the one every tab should show).
    pub newest_at: Option<i64>,
    /// The tab that owns `newest_at`.
    pub newest_source: FreshnessSource,
    /// The tab lagging behind.
    pub tab: FreshnessSource,
    /// The tab's own newest timestamp.
    pub tab_at: Option<i64>,
    /// `newest_at - tab_at` in milliseconds (`0` when the tab has no timestamp).
    pub lag_ms: i64,
}

impl FreshnessDivergence {
    /// Compact one-line summary for logs, banners and diagnostics.
    #[must_use]
    pub fn summary(&self, now: i64) -> String {
        format!(
            "{} {} {}: {} {} behind {} ({} vs {})",
            self.scope.item_type_id,
            self.scope.location,
            self.scope.side.auction_type(),
            self.tab.as_str(),
            short_age(self.lag_ms / 1000),
            self.newest_source.as_str(),
            freshness(self.tab_at, now).label,
            freshness(self.newest_at, now).label,
        )
    }
}

/// Build a [`FreshnessScope`] -> newest timestamp map for one tab's samples,
/// keeping the newer timestamp when the same scope arrives twice (e.g. two
/// raw location ids folding into one city).
#[must_use]
pub fn latest_by_scope(
    samples: impl IntoIterator<Item = (FreshnessScope, Option<i64>)>,
) -> std::collections::BTreeMap<FreshnessScope, Option<i64>> {
    let mut map: std::collections::BTreeMap<FreshnessScope, Option<i64>> =
        std::collections::BTreeMap::new();
    for (scope, at) in samples {
        let entry = map.entry(scope).or_insert(None);
        *entry = match (*entry, at) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
    }
    map
}

/// Compare the newest `last_seen_at` per `(item, canonical city, side)` across
/// the three tabs and report every scope where one tab is older than another.
///
/// Pure: callers gather each tab's samples (see [`latest_by_scope`]) and pass
/// them in. A tab that does not know about a scope at all is not reported as
/// lagging — only a tab that has its own (older) timestamp for the scope is.
/// Divergences are sorted by scope so the report is deterministic.
#[must_use]
pub fn freshness_report(
    live: &std::collections::BTreeMap<FreshnessScope, Option<i64>>,
    price_checker: &std::collections::BTreeMap<FreshnessScope, Option<i64>>,
    best_board: &std::collections::BTreeMap<FreshnessScope, Option<i64>>,
) -> Vec<FreshnessDivergence> {
    let mut newest: std::collections::BTreeMap<&FreshnessScope, (Option<i64>, FreshnessSource)> =
        std::collections::BTreeMap::new();
    for (source, map) in [
        (FreshnessSource::Live, live),
        (FreshnessSource::PriceChecker, price_checker),
        (FreshnessSource::BestBoard, best_board),
    ] {
        for (scope, at) in map {
            let Some(at) = at else { continue };
            let entry = newest.entry(scope).or_insert((None, source));
            if entry.0.is_none_or(|current| *at > current) {
                *entry = (Some(*at), source);
            }
        }
    }

    let mut divergences = Vec::new();
    for (source, map) in [
        (FreshnessSource::PriceChecker, price_checker),
        (FreshnessSource::BestBoard, best_board),
    ] {
        for (scope, at) in map {
            let Some(at) = *at else { continue };
            let Some((Some(newest_at), newest_source)) = newest.get(scope).copied() else {
                continue;
            };
            if newest_source == source || newest_at <= at {
                continue;
            }
            divergences.push(FreshnessDivergence {
                scope: scope.clone(),
                newest_at: Some(newest_at),
                newest_source,
                tab: source,
                tab_at: Some(at),
                lag_ms: newest_at - at,
            });
        }
    }
    divergences.sort_by(|a, b| {
        a.scope
            .cmp(&b.scope)
            .then_with(|| a.tab.as_str().cmp(b.tab.as_str()))
    });
    divergences
}

/// Gather the Live snapshot's newest `last_seen_at` per scope.
///
/// Reads the same latest-orders rule the Live table renders (local and cloud
/// rows, local winning ties), optionally narrowed to one item id and one
/// canonical city so a report for the active scope never drags in every row.
/// The store is queried with no substring filter and folded by canonical
/// city/side here, so a bank and market zone id land on the same scope.
pub fn live_freshness_samples(
    store: &albion_rust_store::Store,
    item_type_id: Option<&str>,
    location: Option<&str>,
) -> Result<std::collections::BTreeMap<FreshnessScope, Option<i64>>, albion_rust_store::StoreError>
{
    let orders = match item_type_id {
        Some(item) => store.latest_orders(item, None)?,
        None => store.latest_orders_filtered(None, None, i64::MAX)?,
    };
    let location_filter = location.map(crate::locations::canonical_location);
    Ok(latest_by_scope(orders.into_iter().filter_map(|order| {
        let side = Side::from_auction_type(&order.auction_type)?;
        let scope = FreshnessScope::new(&order.item_type_id, &order.location_id, side);
        if location_filter
            .as_deref()
            .is_some_and(|city| city != scope.location)
        {
            return None;
        }
        Some((scope, Some(order.last_seen_at)))
    })))
}

/// Gather a Price Checker row set's newest `sell_at`/`buy_at` per scope.
///
/// Rows are already folded per canonical city by [`crate::price_check::aggregate`],
/// so this only maps each row's sell/buy timestamps onto the shared scope key.
pub fn price_check_freshness_samples(
    rows: &[crate::price_check::PriceRow],
) -> std::collections::BTreeMap<FreshnessScope, Option<i64>> {
    let mut samples = Vec::with_capacity(rows.len() * 2);
    for row in rows {
        samples.push((
            FreshnessScope::new(&row.item_type_id, &row.location_id, Side::Sell),
            row.sell_at,
        ));
        samples.push((
            FreshnessScope::new(&row.item_type_id, &row.location_id, Side::Buy),
            row.buy_at,
        ));
    }
    latest_by_scope(samples)
}

/// Gather a Best board's newest ask/bid timestamp per scope.
///
/// A board knows the city (not a raw location id), which is already the
/// canonical key `FreshnessScope` folds to.
pub fn board_freshness_samples(
    board: &crate::board::Board,
) -> std::collections::BTreeMap<FreshnessScope, Option<i64>> {
    let mut samples = Vec::with_capacity(board.quotes.len() * 2);
    for entry in &board.quotes {
        samples.push((
            FreshnessScope::new(&board.item_type_id, &entry.city, Side::Sell),
            entry.quote.cheapest_ask_at,
        ));
        samples.push((
            FreshnessScope::new(&board.item_type_id, &entry.city, Side::Buy),
            entry.quote.best_bid_at,
        ));
    }
    latest_by_scope(samples)
}

/// Convenience: compare the Live snapshot against the Price Checker's rows for
/// one item/location scope and return the divergences sorted by scope.
pub fn report_price_check_against_live(
    store: &albion_rust_store::Store,
    item_type_id: &str,
    location: Option<&str>,
    rows: &[crate::price_check::PriceRow],
) -> Result<Vec<FreshnessDivergence>, albion_rust_store::StoreError> {
    let live = live_freshness_samples(store, Some(item_type_id), location)?;
    let price_checker = price_check_freshness_samples(rows);
    let empty = std::collections::BTreeMap::new();
    Ok(freshness_report(&live, &price_checker, &empty))
}

/// Convenience: compare the Live snapshot against a Best board for its own
/// item identity (the board always knows its item; its city rows fold to the
/// same canonical scope key the snapshot uses).
#[must_use]
pub fn report_board_against_live(
    store: &albion_rust_store::Store,
    board: &crate::board::Board,
) -> Vec<FreshnessDivergence> {
    let Ok(live) = live_freshness_samples(store, Some(&board.item_type_id), None) else {
        return Vec::new();
    };
    let best = board_freshness_samples(board);
    let empty = std::collections::BTreeMap::new();
    freshness_report(&live, &empty, &best)
}

/// Adopt the newest timestamp for every scope in a Price Checker row set that
/// is lagging behind Live: raises `sell_at`/`buy_at` to the live timestamp and
/// returns the divergences that were adopted.
///
/// This is the "use the newest data" half of the divergence contract: the tab
/// keeps rendering its own price values, but its freshness label reads what
/// Live actually observed so a day-old capture can no longer make a fresh
/// price look stale (or hide that it is fresh). The store query already picks
/// the newest slice, so adoption is a safety net for a stale in-memory row.
pub fn adopt_price_check_freshness(
    rows: &mut [crate::price_check::PriceRow],
    divergences: &[FreshnessDivergence],
) -> usize {
    let mut adopted = 0usize;
    for divergence in divergences {
        if divergence.tab != FreshnessSource::PriceChecker {
            continue;
        }
        let Some(newest_at) = divergence.newest_at else {
            continue;
        };
        for row in rows.iter_mut() {
            if row.item_type_id != divergence.scope.item_type_id
                || crate::locations::canonical_location(&row.location_id)
                    != divergence.scope.location
            {
                continue;
            }
            let slot = match divergence.scope.side {
                Side::Sell => &mut row.sell_at,
                Side::Buy => &mut row.buy_at,
            };
            if slot.is_none_or(|current| newest_at > current) {
                *slot = Some(newest_at);
                adopted += 1;
            }
        }
    }
    adopted
}

pub fn self_check() {
    let _ = age_bucket(Some(0), 0);
    let _ = freshness(None, 0);
    let _ = short_age(1);
    let _ = newest([0, 1]);
    let _ = Side::from_auction_type("offer");
    let empty = std::collections::BTreeMap::new();
    let _ = freshness_report(&empty, &empty, &empty);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_match_the_shared_thresholds() {
        let now = 10_000_000;
        assert_eq!(age_bucket(Some(now - 1_000), now), AgeBucket::Fresh);
        assert_eq!(age_bucket(Some(now - 120_000), now), AgeBucket::Recent);
        assert_eq!(age_bucket(Some(now - 7_200_000), now), AgeBucket::Stale);
        assert_eq!(age_bucket(None, now), AgeBucket::Unknown);
    }

    #[test]
    fn labels_are_compact_and_never_negative() {
        assert_eq!(short_age(5), "5s");
        assert_eq!(short_age(120), "2m");
        assert_eq!(short_age(7_200), "2h");
        assert_eq!(short_age(172_800), "2d");
        assert_eq!(short_age(-5), "0s");
    }

    #[test]
    fn freshness_reports_unknown_without_a_timestamp() {
        let unknown = freshness(None, 1_000);
        assert_eq!(unknown.label, "-");
        assert_eq!(unknown.bucket, AgeBucket::Unknown);
        assert_eq!(unknown.age_secs, None);
    }

    #[test]
    fn newest_ignores_zero_and_missing_values() {
        assert_eq!(newest([0, 5, 3]), Some(5));
        assert_eq!(newest([]), None);
    }

    fn scope(item: &str, city: &str, side: Side) -> FreshnessScope {
        FreshnessScope::new(item, city, side)
    }

    fn map(
        entries: impl IntoIterator<Item = (FreshnessScope, Option<i64>)>,
    ) -> std::collections::BTreeMap<FreshnessScope, Option<i64>> {
        latest_by_scope(entries)
    }

    #[test]
    fn report_is_empty_when_every_tab_agrees() {
        let live = map([(scope("T4_SOUL", "0007", Side::Sell), Some(10_000))]);
        let checker = map([(scope("T4_SOUL", "0007", Side::Sell), Some(10_000))]);
        let best = map([(scope("T4_SOUL", "Thetford", Side::Sell), Some(10_000))]);
        assert!(freshness_report(&live, &checker, &best).is_empty());
    }

    #[test]
    fn report_flags_a_tab_that_is_older_than_live_with_the_lag() {
        let live = map([(scope("T4_SOUL", "0007", Side::Sell), Some(70_000))]);
        let checker = map([(scope("T4_SOUL", "0007", Side::Sell), Some(10_000))]);
        let best = map([]);
        let divergences = freshness_report(&live, &checker, &best);
        assert_eq!(divergences.len(), 1);
        let divergence = &divergences[0];
        assert_eq!(divergence.tab, FreshnessSource::PriceChecker);
        assert_eq!(divergence.newest_source, FreshnessSource::Live);
        assert_eq!(divergence.newest_at, Some(70_000));
        assert_eq!(divergence.tab_at, Some(10_000));
        assert_eq!(divergence.lag_ms, 60_000);
        assert_eq!(divergence.scope.location, "Thetford");
    }

    #[test]
    fn report_uses_the_newest_across_all_three_tabs() {
        let live = map([(scope("T4_SOUL", "0007", Side::Sell), Some(10_000))]);
        let checker = map([(scope("T4_SOUL", "0007", Side::Sell), Some(20_000))]);
        let best = map([(scope("T4_SOUL", "Thetford", Side::Sell), Some(30_000))]);
        let divergences = freshness_report(&live, &checker, &best);
        assert_eq!(divergences.len(), 1, "both lagging tabs reported once");
        let divergence = &divergences[0];
        assert_eq!(divergence.tab, FreshnessSource::PriceChecker);
        assert_eq!(divergence.newest_source, FreshnessSource::BestBoard);
        assert_eq!(divergence.newest_at, Some(30_000));
        assert_eq!(divergence.lag_ms, 10_000);
    }

    #[test]
    fn report_ignores_scopes_a_tab_does_not_know() {
        let live = map([(scope("T4_SOUL", "0007", Side::Sell), Some(10_000))]);
        let checker = map([]);
        let best = map([]);
        assert!(freshness_report(&live, &checker, &best).is_empty());
    }

    #[test]
    fn report_ignores_a_tab_with_no_timestamp() {
        let live = map([(scope("T4_SOUL", "0007", Side::Sell), Some(10_000))]);
        let checker = map([(scope("T4_SOUL", "0007", Side::Sell), None)]);
        let best = map([]);
        assert!(freshness_report(&live, &checker, &best).is_empty());
    }

    #[test]
    fn latest_by_scope_keeps_the_newer_timestamp_for_one_scope() {
        let map = latest_by_scope([
            (scope("T4_SOUL", "0007", Side::Sell), Some(10_000)),
            (scope("T4_SOUL", "0006", Side::Sell), Some(20_000)),
            (scope("T4_SOUL", "0007", Side::Sell), None),
        ]);
        assert_eq!(map.len(), 1);
        assert_eq!(
            map.get(&scope("T4_SOUL", "0007", Side::Sell)),
            Some(&Some(20_000))
        );
    }

    #[test]
    fn side_maps_auction_types() {
        assert_eq!(Side::from_auction_type("offer"), Some(Side::Sell));
        assert_eq!(Side::from_auction_type("request"), Some(Side::Buy));
        assert_eq!(Side::from_auction_type("other"), None);
    }

    #[test]
    fn summary_names_item_location_side_and_lag() {
        let divergence = FreshnessDivergence {
            scope: scope("T4_SOUL", "0007", Side::Sell),
            newest_at: Some(70_000),
            newest_source: FreshnessSource::Live,
            tab: FreshnessSource::PriceChecker,
            tab_at: Some(10_000),
            lag_ms: 60_000,
        };
        let summary = divergence.summary(70_000);
        assert!(summary.contains("T4_SOUL"), "{summary}");
        assert!(summary.contains("Thetford"), "{summary}");
        assert!(summary.contains("offer"), "{summary}");
        assert!(summary.contains("price_checker"), "{summary}");
        assert!(summary.contains("behind live"), "{summary}");
    }

    #[test]
    fn adopt_raises_lagging_sell_and_buy_timestamps_to_live() {
        use crate::price_check::PriceRow;
        let mut rows = vec![PriceRow {
            item_type_id: "T4_SOUL".to_string(),
            location_id: "0007".to_string(),
            city: "Thetford".to_string(),
            quality_level: 1,
            enchantment_level: 0,
            sell_price: Some(91),
            sell_amount: 5,
            sell_at: Some(10_000),
            buy_price: Some(83),
            buy_amount: 2,
            buy_at: Some(10_000),
        }];
        let divergences = vec![
            FreshnessDivergence {
                scope: scope("T4_SOUL", "0007", Side::Sell),
                newest_at: Some(70_000),
                newest_source: FreshnessSource::Live,
                tab: FreshnessSource::PriceChecker,
                tab_at: Some(10_000),
                lag_ms: 60_000,
            },
            FreshnessDivergence {
                scope: scope("T4_SOUL", "0007", Side::Buy),
                newest_at: Some(50_000),
                newest_source: FreshnessSource::Live,
                tab: FreshnessSource::PriceChecker,
                tab_at: Some(10_000),
                lag_ms: 40_000,
            },
        ];
        assert_eq!(adopt_price_check_freshness(&mut rows, &divergences), 2);
        assert_eq!(rows[0].sell_at, Some(70_000));
        assert_eq!(rows[0].buy_at, Some(50_000));
    }

    #[test]
    fn adopt_never_moves_a_timestamp_backwards() {
        use crate::price_check::PriceRow;
        let mut rows = vec![PriceRow {
            item_type_id: "T4_SOUL".to_string(),
            location_id: "0007".to_string(),
            city: "Thetford".to_string(),
            quality_level: 1,
            enchantment_level: 0,
            sell_price: Some(91),
            sell_amount: 5,
            sell_at: Some(90_000),
            buy_price: None,
            buy_amount: 0,
            buy_at: None,
        }];
        let divergences = vec![FreshnessDivergence {
            scope: scope("T4_SOUL", "0007", Side::Sell),
            newest_at: Some(70_000),
            newest_source: FreshnessSource::Live,
            tab: FreshnessSource::PriceChecker,
            tab_at: Some(10_000),
            lag_ms: 60_000,
        }];
        assert_eq!(adopt_price_check_freshness(&mut rows, &divergences), 0);
        assert_eq!(rows[0].sell_at, Some(90_000));
    }
}
