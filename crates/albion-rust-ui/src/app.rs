//! egui/eframe desktop shell (feature `ui`).
//!
//! Reads only from the local SQLite store and polls it on an interval, so the
//! view never blocks capture. The one exception is item icons, which are
//! fetched from Albion's render endpoint on a background thread and cached on
//! disk (see [`crate::icons`]); market data itself never touches the network.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

use albion_rust_core::ServerId;
use albion_rust_core::clock::unix_millis;
use albion_rust_core::config::{CloudConfig, Config};
use albion_rust_market::{
    AgeBucket, Board, BoardQuery, FreshnessDivergence, PriceRow, PriceSource, TaxConfig,
    adopt_price_check_freshness, build_board_with_store, city_or_raw, format_share_with, freshness,
    merge_aodp, price_check, quality_name, report_board_against_live,
    report_price_check_against_live, short_age,
};

use albion_rust_store::{Favorite, Store, StoredOrder};
use albion_rust_upload::{Queue, QueueDiagnostics};
use eframe::egui;

#[cfg(feature = "live")]
use crate::capture::{ActionKind, CaptureController, CapturedItem};
use crate::cloud::{CloudController, CloudTone};
use crate::icons::{IconCache, icon_cell};
use crate::media::{MediaReceiver, media_channel};
use crate::names::NameCache;

/// One row shown in the *Action* tab.
#[derive(Debug, Clone)]
struct ActionEntry {
    kind: &'static str,
    at: i64,
    text: String,
}

/// Store fingerprint last seen by the expensive queries. A cheap poll compares
/// against `Store::data_version` and only re-runs the searches / price checks
/// when the store actually changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct DataVersion(Option<i64>);

/// What one store poll observed, so the UI can react to a capture write and a
/// cloud pull differently (and refresh every tab in the same frame).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct StorePoll {
    /// The `Store::data_version` fingerprint (`None` until the first good read).
    version: DataVersion,
    /// The monotonic `orders_revision` counter. It only moves when a local
    /// capture write or a cloud pull inserts orders, and survives a failed read.
    orders_revision: Option<i64>,
    /// The new `orders_revision` minus the previous one when orders moved
    /// (`0` when unchanged or when a read failed). `None` on the very first
    /// poll. A pull that woke the UI signals its own bump, so the poller only
    /// needs this to decide whether a local capture wrote rows.
    revision_delta: i64,
    /// True when the store changed (new fingerprint, revision, or dirty flag).
    changed: bool,
}

impl StorePoll {
    /// True when the poll itself tells us an orders revision landed (for
    /// example a store write that happened before the worker woke the UI).
    fn orders_moved(&self) -> bool {
        self.revision_delta != 0
    }

    /// True when the store changed and nothing else already explained the
    /// change as a cloud pull, i.e. a local capture wrote rows this poll.
    fn local_capture(&self, pipeline_events: bool) -> bool {
        self.changed && self.orders_moved() && !pipeline_events
    }
}

/// Maximum rows fetched per poll.
const SNAPSHOT_LIMIT: i64 = 1000;

/// Upper bound on the repaint interval while the sync worker is attached, so a
/// push/pull outcome shows up within a second instead of the full poll interval.
const CLOUD_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Options for launching the desktop shell.
#[derive(Debug, Clone)]
pub struct UiOptions {
    /// SQLite database to read (observations + upload queue).
    pub db_path: PathBuf,
    /// How often to re-query the store.
    pub poll_interval: Duration,
    /// Capture device for the embedded `live` pipeline (blank = auto-select).
    pub device: String,
    /// BPF capture filter for the embedded `live` pipeline.
    pub filter: String,
    /// Fetch item icons from Albion's render endpoint (off by default).
    pub icons: bool,
    /// Resolve item names from Albion's gameinfo endpoint (off by default).
    pub names: bool,
    /// Active config (all settings, so the UI can persist the cloud toggle and
    /// password back to the config file).
    pub config: Config,
    /// Path the config was loaded from (where a UI change is saved).
    pub config_path: Option<PathBuf>,
}

/// Icon bytes compiled into the binary; shared with the exe resource.
const APP_ICON: &[u8] = include_bytes!("../../albion-rust-app/assets/albion-rust.ico");

fn window_icon() -> Option<egui::IconData> {
    let mut cursor = std::io::Cursor::new(APP_ICON);
    let dir = ico::IconDir::read(&mut cursor).ok()?;
    let entry = dir.entries().iter().max_by_key(|entry| entry.width())?;
    let image = entry.decode().ok()?;
    Some(egui::IconData {
        rgba: image.rgba_data().to_vec(),
        width: image.width(),
        height: image.height(),
    })
}

/// Open the desktop window. Blocks until the window is closed.
pub fn run(options: UiOptions) -> eframe::Result {
    let mut viewport = egui::ViewportBuilder::default()
        .with_inner_size([1120.0, 720.0])
        .with_min_inner_size([760.0, 480.0])
        .with_title("Albion Rust");
    if let Some(icon) = window_icon() {
        viewport = viewport.with_icon(icon);
    }
    let native_options = eframe::NativeOptions {
        viewport,
        ..Default::default()
    };
    eframe::run_native(
        "Albion Rust",
        native_options,
        Box::new(move |cc| Ok(Box::new(App::new(options, cc.egui_ctx.clone())))),
    )
}

#[derive(Debug, Clone, Default)]
struct Session {
    server: String,
    character: Option<String>,
    location: Option<String>,
    valid_location: bool,
    /// Where the shown location came from: `decoded`, `seeded`, `pinned`, or
    /// `unknown`. `meta` only knows whether a city was restored, so the
    /// distinction between decoded and seeded is taken from the live session's
    /// `location_source` when capture is running and from meta otherwise.
    source: &'static str,
}

#[derive(Debug, Clone, Copy, Default)]
struct Counts {
    orders: i64,
    histories: i64,
    gold: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Tab {
    #[default]
    Price,
    Best,
    Live,
    Action,
}

/// Best-price board plus what the UI needs to know about the fetch.
#[derive(Debug, Clone)]
struct BestResult {
    board: Board,
    warning: Option<String>,
    /// Item string the board was built for, so a late result never overwrites a
    /// newer selection.
    item: String,
    /// `data_version` the local store had when the board was built.
    local_version: i64,
    /// Board scopes whose freshness is older than the Live snapshot's.
    freshness: Vec<FreshnessDivergence>,
}

type FetchResult = Result<BestResult, String>;

#[derive(Debug)]
struct BestPanel {
    item: String,
    query: String,
    tier: Option<i64>,
    enchant: Option<i64>,
    quality: i64,
    results: Vec<String>,
    server: ServerId,
    cities: String,
    premium: bool,
    use_buy_order_flip: bool,
    loading: bool,
    error: Option<String>,
    warning: Option<String>,
    board: Option<Board>,
    receiver: Option<Receiver<FetchResult>>,
    /// Explicit AODP toggle. Off (the default) builds the board from local
    /// and cloud-pulled rows only; on merges the live AODP read API.
    source: PriceSource,
    needs_refresh: bool,
    /// Set by *Fetch* so the next AODP-enabled build bypasses the price cache.
    force_refresh: bool,
    signature: String,
    last_auto: Option<Instant>,
    local_version: Option<i64>,
    /// Board scopes whose freshness is older than the Live snapshot's
    /// (persistent banner until the next board build clears it).
    freshness: Vec<FreshnessDivergence>,
}

impl BestPanel {
    fn new() -> Self {
        Self {
            item: "T4_SOUL".to_string(),
            query: String::new(),
            tier: None,
            enchant: None,
            quality: 1,
            results: Vec::new(),
            server: ServerId::Asia,
            cities: String::new(),
            premium: true,
            use_buy_order_flip: false,
            loading: false,
            error: None,
            warning: None,
            board: None,
            receiver: None,
            source: PriceSource::Local,
            needs_refresh: true,
            force_refresh: false,
            signature: String::new(),
            last_auto: None,
            local_version: None,
            freshness: Vec::new(),
        }
    }

    /// Whether the AODP leg is on for this board.
    fn uses_aodp(&self) -> bool {
        self.source != PriceSource::Local
    }

    /// The per-panel toggle: off is `PriceSource::Local`, on is
    /// `PriceSource::Auto` (AODP + local, newer value per side wins).
    fn set_uses_aodp(&mut self, enabled: bool) {
        let source = if enabled {
            PriceSource::Auto
        } else {
            PriceSource::Local
        };
        if self.source != source {
            self.source = source;
            self.needs_refresh = true;
        }
    }

    /// Enchantment used for the board query; "Any" in the search means E0.
    fn enchant_level(&self) -> i64 {
        self.enchant.unwrap_or(0)
    }

    fn tax(&self) -> TaxConfig {
        if self.premium {
            TaxConfig::premium()
        } else {
            TaxConfig::free_to_play()
        }
    }

    /// The share text for the current board and toggles.
    fn share_text(&self) -> String {
        let Some(board) = self.board.as_ref() else {
            return String::new();
        };
        let now = unix_millis(std::time::SystemTime::now());
        format_share_with(board, self.tax(), now, self.use_buy_order_flip)
    }
}

/// Sortable columns for the price-checker city table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum PriceSort {
    #[default]
    Item,
    City,
    Quality,
    Enchant,
    Sell,
    Buy,
    Age,
}

impl PriceSort {
    fn header(self) -> &'static str {
        match self {
            Self::Item => "NAME",
            Self::City => "CITY",
            Self::Quality => "Q",
            Self::Enchant => "EN",
            Self::Sell => "SELL ORDER",
            Self::Buy => "BUY ORDER",
            Self::Age => "AGE",
        }
    }
}

/// A saved item plus its current best cross-city sell/buy, refreshed each poll.
#[derive(Debug, Clone)]
struct FavoriteView {
    favorite: Favorite,
    best_sell: Option<(String, i64, Option<i64>)>,
    best_buy: Option<(String, i64, Option<i64>)>,
    /// Newest freshness timestamp across the favorite's price rows.
    seen_at: Option<i64>,
}

/// Price-checker state: the search filters, the selected item and its per-city
/// best sell/buy rows. Everything is read from the local store (local capture
/// and cloud-pulled rows); the AODP cache is merged only when its toggle is on.
#[derive(Debug)]
struct PricePanel {
    query: String,
    tier: Option<i64>,
    enchant: Option<i64>,
    quality: Option<i64>,
    results: Vec<String>,
    selected: Option<String>,
    rows: Vec<PriceRow>,
    sort: PriceSort,
    descending: bool,
    favorites: Vec<FavoriteView>,
    /// Off by default: local + cloud-pulled rows only.
    uses_aodp: bool,
    /// Scopes where the selected item's Price Checker rows are older than the
    /// Live snapshot (persistent banner until the next refresh clears it).
    freshness: Vec<FreshnessDivergence>,
}

impl PricePanel {
    fn new() -> Self {
        Self {
            query: String::new(),
            tier: None,
            enchant: None,
            quality: None,
            results: Vec::new(),
            selected: None,
            rows: Vec::new(),
            sort: PriceSort::Sell,
            descending: false,
            favorites: Vec::new(),
            uses_aodp: false,
            freshness: Vec::new(),
        }
    }
}

/// A price-checker AODP fetch running in the background: the item identity it
/// was requested for plus the receiver for the result.
#[derive(Debug)]
struct PriceAodpFetch {
    item: String,
    quality: Option<i64>,
    enchant: Option<i64>,
    receiver: Receiver<Result<(), String>>,
}

/// `(value, label)` options for the tier / enchant / quality pickers.
const TIER_OPTIONS: &[(Option<i64>, &str)] = &[
    (None, "Any"),
    (Some(2), "T2"),
    (Some(3), "T3"),
    (Some(4), "T4"),
    (Some(5), "T5"),
    (Some(6), "T6"),
    (Some(7), "T7"),
    (Some(8), "T8"),
];
const ENCHANT_OPTIONS: &[(Option<i64>, &str)] = &[
    (None, "Any"),
    (Some(0), "E0"),
    (Some(1), "E1"),
    (Some(2), "E2"),
    (Some(3), "E3"),
    (Some(4), "E4"),
];
const QUALITY_OPTIONS: &[(Option<i64>, &str)] = &[
    (None, "Any"),
    (Some(1), "Q1 Normal"),
    (Some(2), "Q2 Good"),
    (Some(3), "Q3 Outstanding"),
    (Some(4), "Q4 Excellent"),
    (Some(5), "Q5 Masterpiece"),
];

/// Render an `Option<i64>` picker; returns true when the value changed.
fn option_combo(
    ui: &mut egui::Ui,
    id: &str,
    value: &mut Option<i64>,
    options: &[(Option<i64>, &str)],
) -> bool {
    let selected_text = options
        .iter()
        .find(|(candidate, _)| candidate == value)
        .map_or("Any", |(_, label)| *label);
    let mut changed = false;
    egui::ComboBox::from_id_salt(id)
        .selected_text(selected_text)
        .show_ui(ui, |ui| {
            for (candidate, label) in options {
                if ui.selectable_value(value, *candidate, *label).clicked() {
                    changed = true;
                }
            }
        });
    changed
}

#[derive(Debug)]
struct App {
    store: Option<Store>,
    queue: Option<Queue>,
    db_path: PathBuf,
    poll_interval: Duration,
    last_poll: Instant,
    dirty: bool,
    /// `data_version()` the expensive queries (snapshot, searches, price
    /// checks) were last run against.
    data_version: DataVersion,
    /// `Store::orders_revision()` the expensive queries were last run against.
    /// Tracked separately from `data_version` so a cloud pull (which bumps the
    /// revision too) can be told apart from a local capture write.
    orders_revision: Option<i64>,
    /// Set during a frame that saw a capture generation bump or a pull waker;
    /// read by [`Self::refresh`] to attribute a later `orders_revision` move to
    /// the pipeline that woke us instead of an (also healthy) local capture.
    capture_or_sync_event_this_frame: bool,
    /// Set by the cloud pull / manual-sync waker so the UI poll picks up the
    /// newly pulled rows immediately instead of waiting for the interval.
    cloud_wake: Arc<AtomicBool>,
    /// Set by the capture waker so the poll picks up captured rows immediately.
    capture_wake: Arc<AtomicBool>,
    active_tab: Tab,
    /// Latest Action-tab entries, refreshed only when the capture action log
    /// bumped its generation.
    action_log: Vec<ActionEntry>,
    #[cfg(feature = "live")]
    action_generation: u64,
    item_query: String,
    location_filter: Option<String>,
    orders: Vec<StoredOrder>,
    locations: Vec<String>,
    session: Session,
    counts: Counts,
    gold_latest: Option<i64>,
    queue_diag: Option<QueueDiagnostics>,
    best: BestPanel,
    price: PricePanel,
    icons: IconCache,
    names: NameCache,
    media: MediaReceiver,
    error: Option<String>,
    /// Operator-pinned market location used when a live session has not yet
    /// seen a `Join`/cluster change (e.g. capture started mid-game).
    #[cfg(feature = "live")]
    location_override: String,
    ctx: egui::Context,
    #[cfg(feature = "live")]
    generation: u64,
    #[cfg(feature = "live")]
    live_item: Option<CapturedItem>,
    #[cfg(feature = "live")]
    capture: CaptureController,
    cloud: CloudController,
    cloud_config: CloudConfig,
    config: Config,
    config_path: Option<PathBuf>,
    config_error: Option<String>,
    cloud_password_visible: bool,
    cloud_status: crate::cloud::CloudStatus,
    /// Set by the Price checker's *Fetch* button; consumed by a background AODP
    /// fetch that writes the price cache.
    price_aodp_fetch: bool,
    /// The in-flight Price-checker AODP fetch, if any.
    price_aodp: Option<PriceAodpFetch>,
}

impl App {
    fn new(options: UiOptions, ctx: egui::Context) -> Self {
        #[cfg(feature = "live")]
        let capture =
            CaptureController::new(options.device, options.filter, options.db_path.clone());
        let (sender, receiver) = media_channel();
        let media_config = albion_rust_core::config::UiConfig {
            icons: options.icons,
            names: options.names,
        };
        let cloud_config = options.config.cloud.clone();
        let mut cloud = CloudController::new(options.db_path.clone(), options.config.server);
        cloud.apply_config(&cloud_config);
        let store = match Store::open(&options.db_path) {
            Ok(store) => Some(store),
            Err(error) => {
                tracing::error!(
                    error = %error,
                    path = %options.db_path.display(),
                    "could not open the local store"
                );
                None
            }
        };
        let queue = match Queue::open(&options.db_path) {
            Ok(queue) => Some(queue),
            Err(error) => {
                tracing::error!(
                    error = %error,
                    path = %options.db_path.display(),
                    "could not open the upload queue"
                );
                None
            }
        };
        let mut app = Self {
            store,
            queue,
            db_path: options.db_path,
            poll_interval: options.poll_interval,
            last_poll: Instant::now() - options.poll_interval,
            dirty: false,
            data_version: DataVersion::default(),
            orders_revision: None,
            capture_or_sync_event_this_frame: false,
            cloud_wake: Arc::new(AtomicBool::new(false)),
            capture_wake: Arc::new(AtomicBool::new(false)),
            active_tab: Tab::Price,
            action_log: Vec::new(),
            #[cfg(feature = "live")]
            action_generation: 0,
            item_query: String::new(),
            location_filter: None,
            orders: Vec::new(),
            locations: Vec::new(),
            session: Session::default(),
            counts: Counts::default(),
            gold_latest: None,
            queue_diag: None,
            best: BestPanel::new(),
            price: PricePanel::new(),
            icons: IconCache::new(&media_config, sender.clone()),
            names: NameCache::new(&media_config, sender),
            media: receiver,
            error: None,
            #[cfg(feature = "live")]
            location_override: String::new(),
            ctx,
            #[cfg(feature = "live")]
            generation: 0,
            #[cfg(feature = "live")]
            live_item: None,
            #[cfg(feature = "live")]
            capture,
            cloud,
            cloud_config,
            config: options.config,
            config_path: options.config_path,
            config_error: None,
            cloud_password_visible: false,
            cloud_status: crate::cloud::CloudStatus::default(),
            price_aodp_fetch: false,
            price_aodp: None,
        };
        app.cloud_status = app.cloud.status(&app.cloud_config);
        {
            let ctx = app.ctx.clone();
            let wake = Arc::clone(&app.cloud_wake);
            app.cloud.set_waker(Arc::new(move || {
                wake.store(true, Ordering::SeqCst);
                ctx.request_repaint();
            }));
        }
        #[cfg(feature = "live")]
        {
            let ctx = app.ctx.clone();
            let wake = Arc::clone(&app.capture_wake);
            app.capture.set_waker(Arc::new(move || {
                wake.store(true, Ordering::SeqCst);
                ctx.request_repaint();
            }));
        }
        app.refresh();
        app
    }

    /// Persist the current config (including the `[cloud]` toggle and password)
    /// to `config_path`. A failed save is surfaced in the toolbar instead of
    /// being swallowed: the toggle still takes effect for this session, but the
    /// user should know it was not remembered.
    fn save_config(&mut self) {
        self.config.cloud = self.cloud_config.clone();
        self.config.ui.icons = self.icons.is_enabled();
        self.config.ui.names = self.names.is_enabled();
        let Some(path) = self.config_path.clone() else {
            self.config_error = Some("no config path; cloud settings are session-only".to_string());
            return;
        };
        match self.config.save_to_path(&path) {
            Ok(()) => self.config_error = None,
            Err(error) => {
                tracing::warn!(error = %error, path = %path.display(), "could not save config");
                self.config_error = Some(format!("could not save {}: {error}", path.display()));
            }
        }
    }

    /// Apply a changed `[cloud]` toggle/password: restart the worker when the
    /// gate changes and wake the UI so the status line updates immediately.
    fn cloud_config_changed(&mut self) {
        self.cloud.apply_config(&self.cloud_config);
        self.cloud_status = self.cloud.status(&self.cloud_config);
        self.save_config();
    }

    /// Per-frame cloud poll: collect the manual-sync result and take a cheap
    /// status snapshot.
    fn refresh_cloud(&mut self) {
        self.cloud.poll();
        self.cloud_status = self.cloud.status(&self.cloud_config);
    }

    /// Poll cycle: always read the cheap summary, then re-run the expensive
    /// queries when the store changed (explicit `dirty`, a fresh capture
    /// generation, a new `store.data_version()`, or a moved `orders_revision`).
    fn refresh(&mut self) {
        self.last_poll = Instant::now();
        let pipeline_events = self.capture_or_sync_event_this_frame;
        let poll = self.poll_store();
        if poll.changed {
            self.apply_store_poll(poll, pipeline_events);
        }
        self.capture_or_sync_event_this_frame = false;
    }

    /// Cheap per-poll store read: session meta, counts, queue diagnostics and
    /// the two store fingerprints. Never touches the item queries.
    fn poll_store(&mut self) -> StorePoll {
        let Some(store) = self.store.as_ref() else {
            self.error = Some(format!(
                "could not open database {}",
                self.db_path.display()
            ));
            return StorePoll::default();
        };
        // One meta read for both change counters (EF-7 / 1.9). A failed read
        // (typically SQLITE_BUSY while the sync worker or capture holds the
        // writer lock) must not look like a new version: keep the last good
        // values and let the next poll catch up.
        let (version, orders_revision) = match store.change_versions() {
            Ok((version, revision)) => (DataVersion(Some(version)), revision),
            Err(error) => {
                tracing::warn!(error = %error, "could not read the store change versions");
                (self.data_version, self.orders_revision.unwrap_or(0))
            }
        };
        self.refresh_cheap();

        let revision_delta = match self.orders_revision {
            Some(previous) if Some(orders_revision) != self.orders_revision => {
                orders_revision - previous
            }
            _ => 0,
        };
        StorePoll {
            version,
            orders_revision: Some(orders_revision),
            revision_delta,
            changed: self.dirty
                || version != self.data_version
                || self.orders_revision != Some(orders_revision),
        }
    }

    /// Re-run every tab's expensive queries for one changed store, in the same
    /// frame (no tab-dependent recompute), then wake the sync worker so a local
    /// capture reaches the partner without waiting for the backstop tick.
    fn apply_store_poll(&mut self, poll: StorePoll, pipeline_events: bool) {
        self.dirty = false;
        self.data_version = poll.version;
        self.orders_revision = poll.orders_revision;
        self.refresh_expensive();
        self.cloud.notify_store_written();
        if poll.local_capture(pipeline_events) {
            tracing::debug!(
                revision = poll.orders_revision.unwrap_or(0),
                "local capture wrote new orders; refreshing every tab"
            );
        }
    }

    /// Session meta, counts, queue diagnostics and the latest gold price: cheap
    /// indexed reads done on every poll so the header and side panel stay live.
    fn refresh_cheap(&mut self) {
        let Some(store) = self.store.as_ref() else {
            return;
        };
        let character = match store.get_meta("last_character") {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(error = %error, "could not read last_character");
                None
            }
        };
        let location_meta = match store.get_meta("last_location") {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(error = %error, "could not read last_location");
                None
            }
        };
        let valid_location = location_meta
            .as_deref()
            .is_some_and(albion_rust_albion::is_known_market_location);
        let source_meta = match store.get_meta("last_location_source") {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(error = %error, "could not read last_location_source");
                None
            }
        };
        let source = match source_meta.as_deref() {
            Some("decoded") => "decoded",
            Some("pinned") => "pinned",
            Some("seeded") => "seeded",
            _ if location_meta.is_some() => "seeded",
            _ => "unknown",
        };
        let server = match store.get_meta("last_server") {
            Ok(value) => value.unwrap_or_else(|| "-".to_string()),
            Err(error) => {
                tracing::warn!(error = %error, "could not read last_server");
                "-".to_string()
            }
        };
        self.session = Session {
            server,
            character,
            location: location_meta,
            valid_location,
            source,
        };

        self.counts = Counts {
            orders: store.order_count(),
            histories: store.history_count(),
            gold: store.gold_count(),
        };
        self.gold_latest = match store.gold_prices() {
            Ok(prices) => prices.first().map(|point| point.price),
            Err(error) => {
                tracing::warn!(error = %error, "could not read gold prices");
                None
            }
        };

        if let Some(queue) = self.queue.as_ref() {
            match queue.diagnostics() {
                Ok(diagnostics) => self.queue_diag = Some(diagnostics),
                Err(error) => {
                    tracing::warn!(error = %error, "could not read upload queue diagnostics")
                }
            }
        }
    }

    /// The snapshot table, item searches, selected-item price check and every
    /// favorite's cross-city best: only re-run when data or filters changed.
    fn refresh_expensive(&mut self) {
        let Some(store) = self.store.as_ref() else {
            return;
        };

        let item_query = self.item_query.trim();
        let item = (!item_query.is_empty()).then_some(item_query);
        match self.location_filter.as_deref() {
            Some(city) => match store.latest_orders_for_city(item, city, SNAPSHOT_LIMIT) {
                Ok(rows) => {
                    self.orders = rows;
                    self.error = None;
                }
                Err(error) => {
                    tracing::warn!(error = %error, "could not read the latest orders snapshot");
                    self.error = Some(error.to_string());
                }
            },
            None => match store.latest_orders_filtered(item, None, SNAPSHOT_LIMIT) {
                Ok(rows) => {
                    self.orders = rows;
                    self.error = None;
                }
                Err(error) => {
                    tracing::warn!(error = %error, "could not read the latest orders snapshot");
                    self.error = Some(error.to_string());
                }
            },
        }

        self.locations = match store.distinct_locations() {
            Ok(locations) => {
                let mut cities: Vec<String> = locations
                    .iter()
                    .map(|location| city_or_raw(location))
                    .collect();
                cities.sort();
                cities.dedup();
                if let Some(filter) = self.location_filter.as_deref()
                    && !cities.iter().any(|city| city == filter)
                {
                    tracing::info!(filter, "location_filter_pruned");
                    self.location_filter = None;
                }
                cities
            }
            Err(error) => {
                tracing::warn!(error = %error, "could not list locations");
                Vec::new()
            }
        };

        self.refresh_price();
        self.refresh_best_search();
    }

    /// Re-run the Best-price item search against the local store (same search
    /// behaviour as the price checker: name/id substring, tier and enchant).
    fn refresh_best_search(&mut self) {
        let Some(store) = self.store.as_ref() else {
            return;
        };
        let query = self.best.query.trim();
        let name = (!query.is_empty()).then_some(query);
        self.best.results =
            match store.search_item_ids(name, self.best.tier, self.best.enchant, 200) {
                Ok(results) => results,
                Err(error) => {
                    tracing::warn!(error = %error, "could not search best-price items");
                    Vec::new()
                }
            };
        if self.best.item.trim().is_empty() {
            self.best.item = self.best.results.first().cloned().unwrap_or_default();
        }
    }

    /// Re-run the price-checker search + row aggregation from the local store.
    /// Called from [`Self::refresh_expensive`], so it only runs when the store
    /// or the filters changed.
    fn refresh_price(&mut self) {
        let Some(store) = self.store.as_ref() else {
            return;
        };
        let query = self.price.query.trim();
        let name = (!query.is_empty()).then_some(query);
        self.price.results =
            match store.search_item_ids(name, self.price.tier, self.price.enchant, 200) {
                Ok(results) => results,
                Err(error) => {
                    tracing::warn!(error = %error, "could not search price-checker items");
                    Vec::new()
                }
            };

        if self.price.selected.is_none() {
            self.price.selected = self.price.results.first().cloned();
        }
        self.price.rows = match self.price.selected.as_deref() {
            Some(item) => self.price_rows(store, item, self.price.quality, self.price.enchant),
            None => Vec::new(),
        };
        // Cross-check the Price Checker against the Live snapshot for the same
        // item scope. On divergence, adopt the newest timestamp so the tab
        // never presents a fresh price as day-old, warn once per scope, and
        // keep the list for the persistent banner + diagnostics.
        self.price.freshness = match self.price.selected.as_deref() {
            Some(item) => match report_price_check_against_live(
                store,
                item,
                self.location_filter.as_deref(),
                &self.price.rows,
            ) {
                Ok(divergences) => {
                    adopt_price_check_freshness(&mut self.price.rows, &divergences);
                    for divergence in &divergences {
                        tracing::warn!(
                            item = %divergence.scope.item_type_id,
                            location = %divergence.scope.location,
                            side = divergence.scope.side.auction_type(),
                            live_at = divergence.newest_at.unwrap_or(0),
                            tab_at = divergence.tab_at.unwrap_or(0),
                            lag_ms = divergence.lag_ms,
                            "Price Checker freshness is behind Live; adopting the newest timestamp"
                        );
                    }
                    divergences
                }
                Err(error) => {
                    tracing::warn!(error = %error, "could not compare Price Checker freshness with Live");
                    Vec::new()
                }
            },
            None => Vec::new(),
        };

        let favorites = match store.favorites() {
            Ok(favorites) => favorites,
            Err(error) => {
                tracing::warn!(error = %error, "could not read favorites");
                Vec::new()
            }
        };
        self.price.favorites = favorites
            .into_iter()
            .map(|favorite| {
                let rows = self.price_rows(
                    store,
                    &favorite.item_type_id,
                    Some(favorite.quality_level),
                    Some(favorite.enchantment_level),
                );
                let best_sell = rows
                    .iter()
                    .filter_map(|row| {
                        row.sell_price
                            .map(|price| (row.city.clone(), price, row.sell_at))
                    })
                    .min_by_key(|(_, price, _)| *price);
                let best_buy = rows
                    .iter()
                    .filter_map(|row| {
                        row.buy_price
                            .map(|price| (row.city.clone(), price, row.buy_at))
                    })
                    .max_by_key(|(_, price, _)| *price);
                let seen_at = rows
                    .iter()
                    .flat_map(|row| [row.sell_at, row.buy_at])
                    .flatten()
                    .max();
                FavoriteView {
                    favorite,
                    best_sell,
                    best_buy,
                    seen_at,
                }
            })
            .collect();
    }

    /// Rows for one item identity from the local store, plus the cached AODP
    /// rows when the price-checker AODP toggle is on.
    fn price_rows(
        &self,
        store: &Store,
        item: &str,
        quality: Option<i64>,
        enchant: Option<i64>,
    ) -> Vec<PriceRow> {
        let rows = price_check(store, item, quality, enchant).unwrap_or_else(|error| {
            tracing::warn!(error = %error, item, "price check failed");
            Vec::new()
        });
        if !self.price.uses_aodp {
            return rows;
        }
        let cached = self.cached_aodp_prices(store, item, quality, enchant);
        merge_aodp(rows, &cached)
    }

    /// Cached AODP price rows for one item identity, reading every quality the
    /// query covers.
    fn cached_aodp_prices(
        &self,
        store: &Store,
        item: &str,
        quality: Option<i64>,
        enchant: Option<i64>,
    ) -> Vec<albion_rust_store::AodpPriceRecord> {
        let server = i64::from(
            ServerId::parse_key(&self.session.server)
                .unwrap_or(ServerId::Asia)
                .numeric(),
        );
        let (base, inline) = albion_rust_market::split_enchanted_id(item);
        let enchant_level = enchant.or(inline).unwrap_or(0);
        let aodp_id = albion_rust_market::enchanted_id(base, enchant_level);
        let mut cached = Vec::new();
        for quality_level in aodp_qualities(quality) {
            match store.aodp_prices(server, &aodp_id, quality_level) {
                Ok(mut records) => cached.append(&mut records),
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        item,
                        quality = quality_level,
                        "could not read cached AODP prices for the price checker"
                    );
                }
            }
        }
        cached
    }

    /// Spin up a background AODP fetch for the Price checker's *Fetch* button:
    /// it bypasses the cache window, writes the fresh rows to the store's AODP
    /// cache, and the next poll rebuilds the rows with `merge_aodp`.
    fn start_price_aodp_fetch(&mut self) {
        let Some(item) = self.price.selected.clone() else {
            return;
        };
        if self.price_aodp.is_some() {
            return;
        }
        let server = ServerId::parse_key(&self.session.server).unwrap_or(ServerId::Asia);
        let quality = self.price.quality;
        let enchant = self.price.enchant;
        let (base, inline) = albion_rust_market::split_enchanted_id(&item);
        let enchant_level = enchant.or(inline);
        let aodp_id = albion_rust_market::enchanted_id(base, enchant_level.unwrap_or(0));
        let quality_levels: Vec<i64> = aodp_qualities(quality);
        let db_path = self.db_path.clone();
        let ctx = self.ctx.clone();
        let (tx, rx) = channel();
        self.price_aodp = Some(PriceAodpFetch {
            item: item.clone(),
            quality,
            enchant,
            receiver: rx,
        });
        std::thread::spawn(move || {
            let result = fetch_aodp_into_cache(
                &db_path,
                server,
                &aodp_id,
                &quality_levels,
                unix_millis(std::time::SystemTime::now()),
            );
            let _ = tx.send(result.map(|_| ()));
            ctx.request_repaint();
        });
    }

    /// Collect the background Price-checker AODP fetch (non-blocking).
    fn poll_price_aodp(&mut self) {
        let Some(fetch) = self.price_aodp.as_ref() else {
            return;
        };
        let result = match fetch.receiver.try_recv() {
            Ok(result) => result,
            Err(std::sync::mpsc::TryRecvError::Empty) => return,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                Err("AODP price fetch stopped unexpectedly".to_string())
            }
        };
        let (item, quality, enchant) = (fetch.item.clone(), fetch.quality, fetch.enchant);
        self.price_aodp = None;
        match result {
            Ok(_) => {
                if self.price.selected.as_deref() == Some(item.as_str())
                    && self.price.quality == quality
                    && self.price.enchant == enchant
                {
                    self.dirty = true;
                }
            }
            Err(error) => {
                tracing::warn!(error = %error, item = %item, "AODP price fetch failed");
                self.error = Some(error);
            }
        }
    }

    /// The Best-price board signature: every setting a fetch depends on, so a
    /// change to any of them queues a rebuild.
    fn best_signature(&self) -> String {
        format!(
            "{}|{}|{}|{}|{}|{}",
            self.best.item.trim(),
            self.best.quality,
            self.best.enchant_level(),
            self.best.server.numeric(),
            self.best.cities.trim(),
            self.best.source == PriceSource::Local,
        )
    }

    /// Auto-refresh the Best-price board whenever its signature or the store's
    /// `data_version` changed.
    ///
    /// There is no "live" gate: selecting an item, changing a filter, or new
    /// local/cloud rows all set `needs_refresh` and the board rebuilds on the
    /// next frame. The 1.5 s interval is a rate limit only (with a repaint
    /// scheduled while throttled), and the fetch is keyed on `data_version`,
    /// so a late result can never mark the panel current while newer rows are
    /// already waiting.
    fn maybe_auto_best(&mut self) {
        if self.best.loading || self.best.receiver.is_some() {
            return;
        }
        let signature = self.best_signature();
        if signature != self.best.signature {
            self.best.signature = signature;
            self.best.needs_refresh = true;
        }
        let version = self.data_version.0;
        if version != self.best.local_version {
            self.best.needs_refresh = true;
        }
        if !self.best.needs_refresh || self.best.item.trim().is_empty() {
            return;
        }
        // A board that finished for an older store version (the panel's
        // `local_version` is behind) is a superseded build: bypass the 1.5 s
        // rate limit so the panel converges on the current store instead of
        // staying one generation behind while many rows arrive.
        let superseded = self.best.local_version.is_some() && self.best.local_version != version;
        if !superseded
            && self
                .best
                .last_auto
                .is_some_and(|last| last.elapsed() < Duration::from_millis(1500))
        {
            self.ctx.request_repaint_after(Duration::from_millis(250));
            return;
        }
        self.best.needs_refresh = false;
        self.start_best_fetch(self.ctx.clone(), false);
    }

    /// Pull the Action tab's entry list when the capture log bumped its
    /// generation (or capture is not running, so a stopped/restarted session
    /// clears it).
    #[cfg(feature = "live")]
    fn refresh_action_log(&mut self) {
        let generation = self.capture.status().action_generation();
        if generation != self.action_generation {
            self.action_generation = generation;
            self.action_log = self
                .capture
                .status()
                .action_log()
                .into_iter()
                .map(|entry| ActionEntry {
                    kind: action_kind_label(entry.kind),
                    at: entry.at,
                    text: entry.text,
                })
                .collect();
        }
    }

    /// The Action tab's left column: a short legend describing the four flow
    /// steps, plus capture state and a clear button.
    fn action_form(&mut self, ui: &mut egui::Ui) {
        ui.heading("Action");
        ui.label(
            "Step-by-step trace of the live capture flow. Use this to see where \
             a market read breaks.",
        );
        ui.separator();
        ui.label("1. Your location is ...  — when the market reports your city");
        ui.label("2. Fetching the data  — a market response arrived");
        ui.label("3. Data is fetched  — the rows landed in the local store");
        ui.label("4. You fetched <item>  — an item's orders were stored");
        ui.separator();
        #[cfg(feature = "live")]
        {
            let status = self.capture.status();
            ui.label(format!(
                "capture: {}",
                if self.capture.is_running() {
                    "running"
                } else {
                    "stopped"
                }
            ));
            ui.label(format!(
                "datagrams: {}   frames: {}   records: {}",
                status.datagrams(),
                status.frames(),
                status.records()
            ));
            ui.label(format!(
                "location: {}",
                self.session.location.as_deref().unwrap_or("-")
            ));
            if ui.button("Clear log").clicked() {
                self.action_log.clear();
            }
        }
        #[cfg(not(feature = "live"))]
        {
            ui.label("Live capture is not built into this binary.");
        }
    }

    /// The Action tab's main area: the step log, newest first.
    fn action_view(&mut self, ui: &mut egui::Ui) {
        if self.action_log.is_empty() {
            ui.label("No actions yet. Start capture and open the market in Albion.");
            return;
        }
        let now = unix_millis(std::time::SystemTime::now());
        egui::ScrollArea::vertical().show(ui, |ui| {
            for entry in &self.action_log {
                ui.horizontal_wrapped(|ui| {
                    ui.label(age_label(entry.at, now).0);
                    ui.label(format!("[{}]", entry.kind));
                    ui.label(&entry.text);
                });
            }
        });
    }

    /// The diagnostic bundle copied by the header's *Copy diagnostics* action:
    /// version, db path, capture counters, cloud status, last error, and the
    /// recent log lines. Never includes the cloud password.
    fn diagnostics(&self) -> String {
        let capture: Option<String> = {
            #[cfg(feature = "live")]
            {
                let status = self.capture.status();
                Some(format!(
                    "running={} device={} datagrams={} frames={} records={} failed={} encrypted={} observations={} store_failed={} stalled={} location={} location_source={} session_resets={} resets_reason={}",
                    self.capture.is_running(),
                    self.capture
                        .resolved_device()
                        .unwrap_or_else(|| self.capture.device().to_string()),
                    status.datagrams(),
                    status.frames(),
                    status.records(),
                    status.failed(),
                    status.encrypted_frames(),
                    status.observations(),
                    status.store_failed(),
                    status.is_stalled(),
                    self.session.location.as_deref().unwrap_or("-"),
                    self.session.source,
                    status.resets(),
                    status.last_reset_reason().unwrap_or("-"),
                ))
            }
            #[cfg(not(feature = "live"))]
            {
                None
            }
        };
        let cloud = format!(
            "{} (worker_running={}, passes={}, pending={} (o{} h{} g{}), stalled_passes={}, last_error_kind={}, last_error_step={}, last_success_at={}, last_pushed_at={})\n{}",
            self.cloud_status.line().0,
            self.cloud_status.worker_running,
            self.cloud_status.passes,
            self.cloud_status.pending.total(),
            self.cloud_status.pending.orders,
            self.cloud_status.pending.histories,
            self.cloud_status.pending.gold,
            self.cloud_status.stalled_passes,
            self.cloud_status
                .last_error_kind
                .map_or("none", |kind| kind.label()),
            self.cloud_status
                .last_error_step
                .as_deref()
                .unwrap_or("none"),
            self.cloud_status.last_success_at.unwrap_or(0),
            self.cloud_status.last_pushed_at.unwrap_or(0),
            self.cloud_status.diagnostics_block(
                i64::from(self.config.server.numeric()),
                albion_rust_cloud::builtin::SUPABASE_URL,
            ),
        );
        let last_error = self
            .error
            .clone()
            .or_else(|| self.cloud_status.last_error.clone())
            .or({
                #[cfg(feature = "live")]
                {
                    self.capture.last_error()
                }
                #[cfg(not(feature = "live"))]
                {
                    None
                }
            });
        let freshness = self.freshness_summary();
        let non_market = match self.store.as_ref() {
            Some(store) => match store.non_market_location_rows() {
                Ok(rows) if rows.is_empty() => String::new(),
                Ok(rows) => {
                    let list = rows
                        .iter()
                        .map(|(location, count)| format!("{location}={count}"))
                        .collect::<Vec<_>>()
                        .join(" ");
                    tracing::warn!(rows = %list, "rows_under_non_market_location");
                    format!("\nnon_market_location_rows: {list}")
                }
                Err(error) => {
                    tracing::warn!(error = %error, "could not list non-market location rows");
                    String::new()
                }
            },
            None => String::new(),
        };
        format!(
            "{}{non_market}",
            albion_rust_core::logging::diagnostics(
                env!("CARGO_PKG_VERSION"),
                &self.db_path,
                capture.as_deref(),
                Some(&cloud),
                Some(&freshness),
                last_error.as_deref(),
            )
        )
    }

    /// The cross-tab freshness summary for diagnostics: one line per tab with
    /// the number of scopes that were behind Live (and the first few scopes),
    /// or `all tabs agree` when every tab carries the same newest timestamps.
    fn freshness_summary(&self) -> String {
        let now = unix_millis(std::time::SystemTime::now());
        let price = &self.price.freshness;
        let best = &self.best.freshness;
        if price.is_empty() && best.is_empty() {
            return "all tabs agree".to_string();
        }
        let describe = |tab: &str, divergences: &[FreshnessDivergence]| -> String {
            let mut parts: Vec<String> = divergences
                .iter()
                .map(|divergence| divergence.summary(now))
                .collect();
            parts.sort();
            if parts.len() > 4 {
                parts.truncate(4);
                parts.push(format!("+{} more", divergences.len() - 4));
            }
            format!(
                "{tab}: {} scope(s) behind Live ({})",
                divergences.len(),
                parts.join("; ")
            )
        };
        let mut lines = Vec::new();
        if !price.is_empty() {
            lines.push(describe("price_checker", price));
        }
        if !best.is_empty() {
            lines.push(describe("best_board", best));
        }
        lines.join(" | ")
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        let media_results = self.media.drain();
        if !media_results.is_empty() {
            self.icons.poll(ui.ctx(), &media_results);
            self.names.poll(&media_results);
        }
        let media_busy = self.icons.is_busy() || self.names.is_busy();
        let fetch_was_pending = self.best.loading;
        self.poll_best_fetch();
        self.poll_price_aodp();
        if self.price_aodp_fetch {
            self.price_aodp_fetch = false;
            self.start_price_aodp_fetch();
        }
        self.refresh_cloud();
        let cloud_woke = self.cloud_wake.swap(false, Ordering::SeqCst);
        let capture_woke = self.capture_wake.swap(false, Ordering::SeqCst);
        if cloud_woke {
            self.capture_or_sync_event_this_frame = true;
        }
        if capture_woke {
            self.capture_or_sync_event_this_frame = true;
        }
        #[cfg(feature = "live")]
        {
            self.capture.tick();
            let generation = self.capture.status().generation();
            if generation != self.generation {
                let first = self.generation == 0;
                self.generation = generation;
                if !first {
                    self.dirty = true;
                    self.best.needs_refresh = true;
                    self.capture_or_sync_event_this_frame = true;
                }
                self.live_item = self.capture.status().last_item();
            }
            self.refresh_action_log();
        }
        if cloud_woke || capture_woke {
            self.dirty = true;
        }
        if self.dirty || self.last_poll.elapsed() >= self.poll_interval {
            self.refresh();
        } else {
            self.capture_or_sync_event_this_frame = false;
        }
        self.maybe_auto_best();
        if media_busy || self.best.loading || self.price_aodp.is_some() {
            ui.ctx().request_repaint_after(Duration::from_millis(250));
        } else if self.dirty || self.best.needs_refresh || fetch_was_pending {
            ui.ctx().request_repaint();
        } else if self.cloud_status.worker_active {
            // While the sync worker is attached, poll faster than the idle
            // interval so a push/pull outcome shows up without waiting 5 s.
            ui.ctx()
                .request_repaint_after(self.poll_interval.min(CLOUD_POLL_INTERVAL));
        } else {
            ui.ctx().request_repaint_after(self.poll_interval);
        }

        egui::Panel::top("header").show(ui, |ui| self.header(ui));
        egui::Panel::top("capture_bar").show(ui, |ui| self.capture_bar(ui));
        egui::Panel::left("side")
            .resizable(false)
            .default_size(250.0)
            .show(ui, |ui| match self.active_tab {
                Tab::Live => self.side_panel(ui),
                Tab::Best => self.best_form(ui),
                Tab::Price => self.price_form(ui),
                Tab::Action => self.action_form(ui),
            });
        egui::CentralPanel::default().show(ui, |ui| match self.active_tab {
            Tab::Live => self.snapshot_table(ui),
            Tab::Best => self.best_results(ui),
            Tab::Price => self.price_results(ui),
            Tab::Action => self.action_view(ui),
        });
    }
}

impl App {
    fn header(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("Albion Rust");
            ui.separator();
            ui.selectable_value(&mut self.active_tab, Tab::Price, "Price checker");
            ui.selectable_value(&mut self.active_tab, Tab::Best, "Best price");
            ui.selectable_value(&mut self.active_tab, Tab::Live, "Live");
            ui.selectable_value(&mut self.active_tab, Tab::Action, "Action");
            ui.separator();
            let raw_location = self.session.location.as_deref();
            let location_label = raw_location.map_or_else(|| "-".to_string(), city_or_raw);
            ui.label(format!(
                "server: {}   character: {}   location: {} [{}, {}]",
                self.session.server,
                self.session.character.as_deref().unwrap_or("-"),
                location_label,
                self.session.source,
                if self.session.valid_location {
                    "market"
                } else {
                    "no market"
                }
            ))
            .on_hover_text(format!(
                "raw location id: {} (source: {}, pin it by typing an override in the Live tab)",
                raw_location.unwrap_or("-"),
                self.session.source
            ));
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                if ui
                    .button("Copy diagnostics")
                    .on_hover_text(
                        "Copy version, paths, capture/cloud status, last error, and the last log lines for sharing in chat",
                    )
                    .clicked()
                {
                    ui.ctx().copy_text(self.diagnostics());
                }
                if ui.button("Refresh").clicked() {
                    self.dirty = true;
                }
                let mut icons = self.icons.is_enabled();
                if ui
                    .checkbox(&mut icons, "Icons")
                    .on_hover_text("Fetch item icons from render.albiononline.com")
                    .changed()
                {
                    self.icons.set_enabled(icons);
                    self.save_config();
                    self.dirty = true;
                }
                let mut names = self.names.is_enabled();
                if ui
                    .checkbox(&mut names, "Names")
                    .on_hover_text("Resolve item names from gameinfo.albiononline.com")
                    .changed()
                {
                    self.names.set_enabled(names);
                    self.save_config();
                    self.dirty = true;
                }
            });
        });
        self.cloud_bar(ui);
        if let Some(error) = self.error.as_deref() {
            ui.colored_label(egui::Color32::LIGHT_RED, error);
        }
    }

    /// Shared-cloud controls: master toggle, masked password field, one
    /// status line with the last sync counts, and a manual *Sync now* button.
    /// Everything here only writes the local config and talks to
    /// [`CloudController`]; the network work runs on the sync worker thread.
    fn cloud_bar(&mut self, ui: &mut egui::Ui) {
        ui.horizontal_wrapped(|ui| {
            let mut enabled = self.cloud_config.enabled;
            let toggle = ui
                .checkbox(&mut enabled, "Shared cloud")
                .on_hover_text(
                    "Push new local market rows to the shared project and pull the partner's. Off = nothing leaves this machine.",
                );
            if toggle.changed() {
                self.cloud_config.enabled = enabled;
                self.cloud_config_changed();
            }

            ui.label("Password");
            let password = egui::TextEdit::singleline(&mut self.cloud_config.password)
                .password(!self.cloud_password_visible)
                .hint_text("shared cloud password")
                .desired_width(180.0);
            let response = ui.add(password).on_hover_text(
                "The shared password is the gate; it is stored locally and never logged.",
            );
            if response.changed() {
                self.cloud_config_changed();
            }
            if ui
                .selectable_label(self.cloud_password_visible, "Show")
                .on_hover_text("Temporarily reveal the password field")
                .clicked()
            {
                self.cloud_password_visible = !self.cloud_password_visible;
            }

            let can_sync = self.cloud_config.enabled
                && !self.cloud_config.password.trim().is_empty()
                && !self.cloud_status.manual_in_flight;
            if ui
                .add_enabled(can_sync, egui::Button::new("Sync now"))
                .on_hover_text("One push+pull pass against the shared project")
                .clicked()
            {
                self.cloud.sync_now(&self.cloud_config);
                self.cloud_status = self.cloud.status(&self.cloud_config);
            }
        });
        let (text, tone) = self.cloud_status.line();
        let color = match tone {
            CloudTone::Off => egui::Color32::GRAY,
            CloudTone::Waiting => waiting_color(),
            CloudTone::Neutral => egui::Color32::from_gray(180),
            CloudTone::Ok => egui::Color32::LIGHT_GREEN,
            CloudTone::Warn => egui::Color32::from_rgb(0xE0, 0xC0, 0x40),
            CloudTone::Error => egui::Color32::LIGHT_RED,
        };
        ui.colored_label(color, text);
        let cloud_error = self.cloud_status.last_error.is_some();
        if cloud_error || self.config_error.is_some() {
            ui.horizontal(|ui| {
                if ui
                    .small_button("Copy diagnostics")
                    .on_hover_text(
                        "Copy the cloud status, last five passes, last error and recent log lines for sharing in chat",
                    )
                    .clicked()
                {
                    ui.ctx().copy_text(self.diagnostics());
                }
                if let Some(error) = self.config_error.as_deref() {
                    ui.colored_label(egui::Color32::LIGHT_RED, error);
                }
            });
        }
    }

    /// Prominent, always-visible capture control bar under the header.
    fn capture_bar(&mut self, ui: &mut egui::Ui) {
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label(egui::RichText::new("Live capture").strong());
            ui.separator();
            #[cfg(feature = "live")]
            {
                let stopping = self.capture.is_stopping();
                let running = self.capture.is_running() && !stopping;
                let (text, fill) = if stopping {
                    (
                        "Stopping...",
                        egui::Color32::from_rgb(0x6A, 0x5A, 0x2A),
                    )
                } else if running {
                    (
                        "Stop capture",
                        egui::Color32::from_rgb(0xB0, 0x3A, 0x3A),
                    )
                } else {
                    (
                        "Start capture",
                        egui::Color32::from_rgb(0x35, 0x7A, 0x35),
                    )
                };
                let button = egui::Button::new(
                    egui::RichText::new(text).size(16.0).color(egui::Color32::WHITE),
                )
                .fill(fill)
                .min_size(egui::vec2(170.0, 32.0));
                if ui.add(button).clicked() {
                    if self.capture.is_running() {
                        self.capture.stop();
                    } else {
                        let override_location = (!self.location_override.trim().is_empty())
                            .then(|| self.location_override.trim().to_string());
                        self.capture.set_location_override(override_location);
                        self.capture.start();
                    }
                }
                if self.capture.start_queued() {
                    ui.colored_label(waiting_color(), "start queued — waiting for capture to stop");
                }

                let status = self.capture.status();
                let configured = self.capture.device();
                let device = if configured.is_empty() {
                    match self.capture.resolved_device() {
                        Some(resolved) => format!("{resolved} (auto)"),
                        None => "(auto)".to_string(),
                    }
                } else {
                    configured.to_string()
                };
                let device = device.as_str();
                let datagrams = status.datagrams();
                let observations = status.observations();
                let store_failed = status.store_failed();
                if running {
                    let now = unix_millis(std::time::SystemTime::now());
                    let (state, color) = match status.last_datagram_ms() {
                        Some(last) => {
                            let secs = (now - last).max(0) / 1000;
                            if secs < 5 {
                                (format!("LIVE · last packet {secs}s ago"), egui::Color32::LIGHT_GREEN)
                            } else {
                                (format!("waiting · last packet {}", short_age(secs)), waiting_color())
                            }
                        }
                        None => (
                            "waiting for traffic on UDP 5056 — open a market in Albion".to_string(),
                            waiting_color(),
                        ),
                    };
                    ui.colored_label(
                        color,
                        format!(
                            "{state}  ·  {device}  ·  packets {datagrams}  ·  frames {}  ·  failed {}  ·  encrypted {}  ·  market updates {observations}  ·  store failed {store_failed}",
                            status.frames(),
                            status.failed(),
                            status.encrypted_frames()
                        ),
                    );
                    if store_failed > 0 {
                        ui.colored_label(
                            egui::Color32::LIGHT_RED,
                            format!(
                                "decoding, but {store_failed} store write(s) failed — rows are being dropped"
                            ),
                        );
                    }
                    if status.is_stalled() {
                        ui.colored_label(
                            egui::Color32::from_rgb(0xE0, 0x60, 0x40),
                            format!(
                                "capture stalled — datagrams are arriving but no market rows are stored (frames {}, records {}, store failed {store_failed})",
                                status.frames(),
                                status.records(),
                            ),
                        );
                    }
                    if datagrams > 0 && observations == 0 {
                        if self.session.valid_location {
                            ui.colored_label(
                                waiting_color(),
                                "packets seen but no market data decoded yet — open a market or price history in Albion",
                            );
                        } else {
                            ui.colored_label(
                                waiting_color(),
                                "session location unknown — set your city:",
                            );
                            for (city_id, city_name) in [
                                ("4002", "Fort Sterling"),
                                ("0007", "Thetford"),
                                ("1002", "Lymhurst"),
                                ("2004", "Bridgewatch"),
                                ("3008", "Martlock"),
                                ("3005", "Caerleon"),
                            ] {
                                if ui.button(format!("{city_name} ({city_id})")).clicked() {
                                    self.location_override = city_id.to_string();
                                    self.capture.set_location_override(Some(city_id.to_string()));
                                }
                            }
                        }
                    } else if observations > 0 && store_failed == 0 {
                        ui.colored_label(
                            egui::Color32::LIGHT_GREEN,
                            "working: market data is being captured and stored",
                        );
                    }
                } else {
                    ui.colored_label(
                        egui::Color32::GRAY,
                        format!("idle on {device} — press Start capture with Albion running"),
                    );
                }
            }
            #[cfg(not(feature = "live"))]
            {
                ui.colored_label(
                    egui::Color32::from_rgb(0xE0, 0xC0, 0x40),
                    "capture not built — rebuild with --features desktop",
                );
            }
        });
        #[cfg(feature = "live")]
        if let Some(error) = self.capture.last_error() {
            ui.colored_label(egui::Color32::LIGHT_RED, error);
        }
        ui.add_space(4.0);
    }

    fn poll_best_fetch(&mut self) {
        let Some(receiver) = self.best.receiver.as_ref() else {
            return;
        };
        let Ok(result) = receiver.try_recv() else {
            return;
        };
        self.best.receiver = None;
        self.best.loading = false;
        match result {
            Ok(built) => {
                self.best.warning = built.warning;
                // A board that finished after the store moved on is stale: do
                // not stamp the panel with the version it was built from (that
                // would hide the mismatch and let the next build race the next
                // write), and queue a rebuild immediately. This is the "Best
                // price does not update after fetching many items" bug: many
                // store writes per second outpace the board build, and the
                // panel keeps showing one generation behind Live.
                let current_version = self.data_version.0.unwrap_or(0);
                if built.local_version == current_version {
                    self.best.local_version = Some(built.local_version);
                } else {
                    self.best.needs_refresh = true;
                    tracing::debug!(
                        built_for = built.local_version,
                        current = current_version,
                        "best board finished for an older store version; rebuilding"
                    );
                }
                for divergence in &built.freshness {
                    tracing::warn!(
                        item = %divergence.scope.item_type_id,
                        location = %divergence.scope.location,
                        side = divergence.scope.side.auction_type(),
                        live_at = divergence.newest_at.unwrap_or(0),
                        tab_at = divergence.tab_at.unwrap_or(0),
                        lag_ms = divergence.lag_ms,
                        "Best Price freshness is behind Live"
                    );
                }
                self.best.freshness = built.freshness;
                self.best.board = Some(built.board);
                self.best.error = None;
                let current = self.best_signature();
                if built.item != self.best.item.trim() || current != self.best.signature {
                    self.best.needs_refresh = true;
                } else {
                    self.best.signature = current;
                }
            }
            Err(error) => self.best.error = Some(error),
        }
    }

    /// Start the background board build. `force` bypasses the AODP price cache
    /// (the *Fetch* button); auto refreshes reuse it.
    fn start_best_fetch(&mut self, ctx: egui::Context, force: bool) {
        let raw = self.best.cities.trim();
        let cities: Vec<String> = if raw.is_empty() {
            Vec::new()
        } else {
            raw.split(',')
                .map(str::trim)
                .filter(|part| !part.is_empty())
                .map(str::to_string)
                .collect()
        };
        let source = self.best.source;
        let query = BoardQuery {
            server: self.best.server,
            item_type_id: self.best.item.trim().to_string(),
            quality_level: self.best.quality,
            enchantment_level: self.best.enchant_level(),
            cities,
            source,
            endpoint: None,
            max_age: Duration::from_secs(600),
            max_local_age: Duration::ZERO,
            no_cache: force && source != PriceSource::Local,
            timeout: Duration::from_secs(15),
        };
        let item = self.best.item.trim().to_string();
        let local_version = self.data_version.0.unwrap_or(0);
        let db_path = self.db_path.clone();
        let (tx, rx) = channel();
        self.best.receiver = Some(rx);
        self.best.loading = true;
        self.best.error = None;
        self.best.last_auto = Some(Instant::now());

        // The worker opens its own read connection to the same WAL database and
        // builds the board through `build_board_with_store`, so the local leg
        // reads exactly what the price checker and Live table read.
        std::thread::spawn(move || {
            let now = unix_millis(std::time::SystemTime::now());
            let result = Store::open(&db_path)
                .map_err(|error| error.to_string())
                .and_then(|store| {
                    let built = build_board_with_store(&store, &query, now)
                        .map_err(|error| error.to_string())?;
                    let freshness = report_board_against_live(&store, &built.board);
                    Ok(BestResult {
                        board: built.board,
                        warning: built.warning,
                        item,
                        local_version,
                        freshness,
                    })
                });
            let _ = tx.send(result);
            ctx.request_repaint();
        });
    }

    fn best_form(&mut self, ui: &mut egui::Ui) {
        ui.heading("Best price");
        ui.label("Item name or id contains");
        if ui.text_edit_singleline(&mut self.best.query).changed() {
            self.dirty = true;
        }
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label("Tier");
            if option_combo(ui, "best_tier", &mut self.best.tier, TIER_OPTIONS) {
                self.dirty = true;
            }
            ui.label("Enchant");
            if option_combo(ui, "best_enchant", &mut self.best.enchant, ENCHANT_OPTIONS) {
                self.dirty = true;
            }
        });
        ui.horizontal(|ui| {
            ui.label("Quality");
            let mut quality = Some(self.best.quality);
            if option_combo(ui, "best_quality", &mut quality, QUALITY_OPTIONS)
                && let Some(selected) = quality
            {
                self.best.quality = selected;
                self.best.needs_refresh = true;
            }
        });
        ui.add_space(4.0);
        ui.label(format!("{} matching item(s)", self.best.results.len()));
        let mut clicked = None;
        egui::ScrollArea::vertical()
            .id_salt("best_results_items")
            .max_height(160.0)
            .auto_shrink([false, false])
            .show(ui, |ui| {
                for item in self.best.results.clone() {
                    let selected = self.best.item.trim() == item.as_str();
                    ui.horizontal(|ui| {
                        self.item_icon(
                            ui,
                            &item,
                            self.best.quality,
                            self.best.enchant.unwrap_or(0),
                        );
                        let label = self.item_name(&item);
                        if ui
                            .selectable_label(selected, label)
                            .on_hover_text(item.as_str())
                            .clicked()
                        {
                            clicked = Some(item);
                        }
                    });
                }
            });
        if let Some(item) = clicked {
            self.best.item = item;
            self.best.needs_refresh = true;
        }
        ui.add_space(4.0);
        ui.label(
            egui::RichText::new(format!(
                "Selected: {} ({})",
                self.best.item.trim(),
                quality_name(self.best.quality)
            ))
            .weak(),
        );
        ui.add_space(4.0);
        ui.label("Server");
        egui::ComboBox::from_id_salt("best_server")
            .selected_text(self.best.server.name())
            .show_ui(ui, |ui| {
                for server in ServerId::ALL {
                    ui.selectable_value(&mut self.best.server, server, server.name());
                }
            });
        ui.add_space(4.0);
        ui.label("Cities (comma-separated; blank = all locations)");
        ui.text_edit_singleline(&mut self.best.cities);
        ui.add_space(4.0);
        ui.checkbox(&mut self.best.premium, "Premium (4% sales tax)");
        ui.checkbox(
            &mut self.best.use_buy_order_flip,
            "Use buy order price for Best flip",
        )
        .on_hover_text(
            "Best flip = buy the cheapest sell order, sell straight into the highest buy order",
        );
        let mut aodp = self.best.uses_aodp();
        if ui
            .checkbox(&mut aodp, "Use AODP (live prices)")
            .on_hover_text(
                "Also merge the AODP read API on top of your local and cloud-captured rows",
            )
            .changed()
        {
            self.best.set_uses_aodp(aodp);
        }
        #[cfg(feature = "live")]
        if let Some(item) = self.live_item.clone() {
            if item.item_type_id != self.best.item.trim() {
                let label = format!("Use captured: {}", item.item_type_id);
                if ui.button(label).clicked() {
                    self.best.item = item.item_type_id;
                    self.best.needs_refresh = true;
                }
            }
        }
        ui.add_space(6.0);

        let can_fetch =
            self.best.uses_aodp() && !self.best.loading && !self.best.item.trim().is_empty();
        let label = if self.best.loading {
            "Fetching..."
        } else {
            "Fetch"
        };
        if ui
            .add_enabled(can_fetch, egui::Button::new(label))
            .on_hover_text("Force a refresh from AODP (local rows refresh automatically)")
            .clicked()
        {
            self.best.force_refresh = true;
            self.start_best_fetch(ui.ctx().clone(), true);
        }
        if !self.best.uses_aodp() {
            ui.label(egui::RichText::new("auto").weak());
        }
        let share = self.best.share_text();
        if !share.is_empty() && ui.button("Copy for chat").clicked() {
            ui.ctx().copy_text(share);
        }

        if let Some(error) = self.best.error.as_deref() {
            ui.colored_label(egui::Color32::LIGHT_RED, error);
        }
        if let Some(warning) = self.best.warning.as_deref() {
            ui.colored_label(egui::Color32::from_rgb(0xE0, 0xC0, 0x40), warning);
        }
        ui.label(
            egui::RichText::new(
                "reads local + cloud rows; enable AODP to include the live read API",
            )
            .weak(),
        );
    }

    fn best_results(&mut self, ui: &mut egui::Ui) {
        if self.best.loading {
            ui.horizontal(|ui| {
                ui.spinner();
                ui.label(if self.best.uses_aodp() {
                    "fetching from AODP + local store..."
                } else {
                    "reading local + cloud rows..."
                });
            });
        }
        if self.best.local_version != self.data_version.0 {
            ui.label(
                egui::RichText::new("local data changed since this board was built")
                    .color(egui::Color32::from_rgb(0xE0, 0xC0, 0x40)),
            );
        }
        freshness_banner(ui, &self.best.freshness, "Best Price");
        if self.best.board.is_none() {
            if !self.best.loading {
                ui.label(if self.best.item.trim().is_empty() {
                    "search for an item to compare its best price across cities"
                } else {
                    "waiting for local data..."
                });
            }
            return;
        }
        ui.horizontal(|ui| {
            let item = self.best.item.trim().to_string();
            self.item_icon(ui, &item, self.best.quality, self.best.enchant_level());
            let name = self.item_name(&item);
            let heading = if name.is_empty() {
                "Best price".to_string()
            } else {
                name
            };
            let heading = format!("{heading} — {}", quality_name(self.best.quality));
            ui.label(egui::RichText::new(heading).strong())
                .on_hover_text(item.as_str());
            let share = self.best.share_text();
            if !share.is_empty() && ui.button("Copy for chat").clicked() {
                ui.ctx().copy_text(share);
            }
        });
        ui.separator();
        let now = unix_millis(std::time::SystemTime::now());
        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                let share = self.best.share_text();
                ui.add(egui::Label::new(egui::RichText::new(&share).monospace()).selectable(true));
            });
        let Some(board) = self.best.board.as_ref() else {
            return;
        };
        ui.separator();
        ui.label(egui::RichText::new("Per-city freshness").strong());
        egui::Grid::new("best_freshness")
            .striped(true)
            .num_columns(3)
            .spacing([14.0, 4.0])
            .min_col_width(60.0)
            .show(ui, |ui| {
                for header in ["CITY", "SELL AGE", "BUY AGE"] {
                    ui.label(egui::RichText::new(header).strong());
                }
                ui.end_row();
                for city in &board.quotes {
                    ui.label(city.city.as_str());
                    let sell = freshness(city.quote.cheapest_ask_at, now);
                    ui.colored_label(age_color(sell.bucket), sell.label);
                    let buy = freshness(city.quote.best_bid_at, now);
                    ui.colored_label(age_color(buy.bucket), buy.label);
                    ui.end_row();
                }
            });
    }

    fn price_form(&mut self, ui: &mut egui::Ui) {
        ui.heading("Price checker");
        ui.label("Item name or id contains");
        if ui.text_edit_singleline(&mut self.price.query).changed() {
            self.price.selected = None;
            self.dirty = true;
        }
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label("Tier");
            if option_combo(ui, "price_tier", &mut self.price.tier, TIER_OPTIONS) {
                self.price.selected = None;
                self.dirty = true;
            }
            ui.label("Enchant");
            if option_combo(
                ui,
                "price_enchant",
                &mut self.price.enchant,
                ENCHANT_OPTIONS,
            ) {
                self.price.selected = None;
                self.dirty = true;
            }
        });
        ui.horizontal(|ui| {
            ui.label("Quality");
            if option_combo(
                ui,
                "price_quality",
                &mut self.price.quality,
                QUALITY_OPTIONS,
            ) {
                self.dirty = true;
            }
        });
        ui.add_space(4.0);
        let mut aodp = self.price.uses_aodp;
        if ui
            .checkbox(&mut aodp, "Use AODP (live prices)")
            .on_hover_text("Merge the cached AODP read API into the local and cloud-captured rows")
            .changed()
        {
            self.price.uses_aodp = aodp;
            self.dirty = true;
        }
        ui.add_space(4.0);
        let can_fetch = self.price.uses_aodp && self.price.selected.is_some();
        if ui
            .add_enabled(can_fetch, egui::Button::new("Fetch"))
            .on_hover_text("Refresh AODP prices for the selected item (bypasses the cache)")
            .clicked()
        {
            self.price_aodp_fetch = true;
        }
        if !self.price.uses_aodp {
            ui.label(egui::RichText::new("auto").weak());
        }
        ui.add_space(6.0);
        if let Some(item) = self.price.selected.clone() {
            let key = (
                self.server_numeric(),
                item.clone(),
                self.price.quality.unwrap_or(-1),
                self.price.enchant.unwrap_or(-1),
            );
            let is_favorite = self
                .store
                .as_ref()
                .and_then(|store| store.is_favorite(key.0, &key.1, key.2, key.3).ok())
                .unwrap_or(false);
            let label = if is_favorite {
                "\u{2605} Saved — click to remove"
            } else {
                "\u{2606} Save to favorites"
            };
            if ui.button(label).clicked()
                && let Some(store) = self.store.as_ref()
            {
                if is_favorite {
                    let _ = store.remove_favorite(key.0, &key.1, key.2, key.3);
                } else {
                    let now = unix_millis(std::time::SystemTime::now());
                    let _ = store.add_favorite(key.0, &key.1, key.2, key.3, now);
                }
                self.dirty = true;
            }
        }

        ui.separator();
        ui.label(format!("{} matching item(s)", self.price.results.len()));
        let mut clicked = None;
        egui::ScrollArea::vertical()
            .id_salt("price_results")
            .max_height(160.0)
            .auto_shrink([false, false])
            .show(ui, |ui| {
                for item in self.price.results.clone() {
                    let selected = self.price.selected.as_deref() == Some(item.as_str());
                    ui.horizontal(|ui| {
                        self.item_icon(
                            ui,
                            &item,
                            self.price.quality.unwrap_or(1),
                            self.price.enchant.unwrap_or(0),
                        );
                        let label = self.item_name(&item);
                        if ui
                            .selectable_label(selected, label)
                            .on_hover_text(item.as_str())
                            .clicked()
                        {
                            clicked = Some(item);
                        }
                    });
                }
            });
        if clicked.is_some() {
            self.price.selected = clicked;
            self.dirty = true;
        }

        ui.separator();
        ui.heading("Favorites");
        if self.price.favorites.is_empty() {
            ui.label(egui::RichText::new("none yet — search an item and Save").weak());
        }
        let mut remove = None;
        let mut select = None;
        for view in self.price.favorites.clone() {
            let favorite = view.favorite;
            ui.horizontal(|ui| {
                if ui.small_button("\u{2715}").clicked() {
                    remove = Some(favorite.clone());
                }
                if ui
                    .selectable_label(
                        self.price.selected.as_deref() == Some(favorite.item_type_id.as_str()),
                        self.item_name(&favorite.item_type_id),
                    )
                    .on_hover_text(favorite.item_type_id.as_str())
                    .clicked()
                {
                    select = Some(favorite.clone());
                }
            });
            let sell = view.best_sell.as_ref().map_or_else(
                || "-".to_string(),
                |(city, price, _)| format!("{city} {}", silver_text(*price)),
            );
            let buy = view.best_buy.as_ref().map_or_else(
                || "-".to_string(),
                |(city, price, _)| format!("{city} {}", silver_text(*price)),
            );
            let now = unix_millis(std::time::SystemTime::now());
            let age = freshness(view.seen_at, now);
            ui.horizontal(|ui| {
                ui.label(
                    egui::RichText::new(format!(
                        "  sell {sell} \u{00b7} buy {buy} \u{00b7} {}",
                        favorite_label(&favorite)
                    ))
                    .weak(),
                );
                ui.colored_label(age_color(age.bucket), format!("AGE {}", age.label));
            });
        }
        if let Some(favorite) = remove
            && let Some(store) = self.store.as_ref()
        {
            let _ = store.remove_favorite(
                favorite.server_id,
                &favorite.item_type_id,
                favorite.quality_level,
                favorite.enchantment_level,
            );
            self.dirty = true;
        }
        if let Some(favorite) = select {
            self.price.selected = Some(favorite.item_type_id.clone());
            self.price.quality = (favorite.quality_level >= 0).then_some(favorite.quality_level);
            self.price.enchant =
                (favorite.enchantment_level >= 0).then_some(favorite.enchantment_level);
            self.dirty = true;
        }
    }

    /// Draw an item icon into a fixed-size cell using the background cache.
    ///
    /// Always allocates the cell so a grid row keeps the same column count
    /// whether or not icons are enabled (`icon_cell` draws an empty placeholder
    /// when there is no texture).
    fn item_icon(&mut self, ui: &mut egui::Ui, item: &str, quality: i64, enchant: i64) {
        let texture = if self.icons.is_enabled() {
            self.icons.texture(item, quality, enchant)
        } else {
            None
        };
        match texture {
            Some(texture) => icon_cell(ui, Some(&texture)),
            None => icon_cell(ui, None),
        }
    }

    /// Human-readable name for an item id, falling back to the id until it
    /// resolves (see [`crate::names`]).
    fn item_name(&mut self, item: &str) -> String {
        self.names.name(item)
    }

    fn price_results(&mut self, ui: &mut egui::Ui) {
        let Some(item) = self.price.selected.clone() else {
            ui.label("Search an item on the left to see its per-city sell and buy orders.");
            return;
        };
        ui.horizontal(|ui| {
            ui.label(egui::RichText::new(format!("{item} — city coverage")).strong());
            ui.label(egui::RichText::new(format!("{} row(s)", self.price.rows.len())).weak());
        });
        freshness_banner(ui, &self.price.freshness, "Price Checker");
        ui.separator();

        let rows = self.sorted_price_rows();
        let now = unix_millis(std::time::SystemTime::now());
        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                egui::Grid::new("price_rows")
                    .striped(true)
                    .num_columns(10)
                    .spacing([14.0, 4.0])
                    .min_col_width(60.0)
                    .show(ui, |ui| {
                        ui.label("");
                        sort_header(
                            ui,
                            PriceSort::Item,
                            &mut self.price.sort,
                            &mut self.price.descending,
                        );
                        sort_header(
                            ui,
                            PriceSort::City,
                            &mut self.price.sort,
                            &mut self.price.descending,
                        );
                        sort_header(
                            ui,
                            PriceSort::Quality,
                            &mut self.price.sort,
                            &mut self.price.descending,
                        );
                        sort_header(
                            ui,
                            PriceSort::Enchant,
                            &mut self.price.sort,
                            &mut self.price.descending,
                        );
                        sort_header(
                            ui,
                            PriceSort::Sell,
                            &mut self.price.sort,
                            &mut self.price.descending,
                        );
                        ui.label(egui::RichText::new("AMOUNT").strong());
                        sort_header(
                            ui,
                            PriceSort::Buy,
                            &mut self.price.sort,
                            &mut self.price.descending,
                        );
                        ui.label(egui::RichText::new("AMOUNT").strong());
                        sort_header(
                            ui,
                            PriceSort::Age,
                            &mut self.price.sort,
                            &mut self.price.descending,
                        );
                        ui.end_row();

                        for row in &rows {
                            self.item_icon(
                                ui,
                                &row.item_type_id,
                                row.quality_level,
                                row.enchantment_level,
                            );
                            let name = self.item_name(&row.item_type_id);
                            ui.label(name).on_hover_text(row.item_type_id.as_str());
                            ui.label(row.city.as_str())
                                .on_hover_text(format!("id {}", row.location_id));
                            ui.label(row.quality_level.to_string());
                            ui.label(row.enchantment_level.to_string());
                            ui.label(silver_opt(row.sell_price));
                            ui.label(row.sell_amount.to_string());
                            ui.label(silver_opt(row.buy_price));
                            ui.label(row.buy_amount.to_string());
                            let seen_at = row.sell_at.or(row.buy_at);
                            let age = freshness(seen_at, now);
                            ui.colored_label(age_color(age.bucket), age.label)
                                .on_hover_text(match seen_at {
                                    Some(at) => format!(
                                        "newest observation: {}",
                                        short_age((now - at).max(0) / 1000)
                                    ),
                                    None => "no observation timestamp".to_string(),
                                });
                            ui.end_row();
                        }
                    });
            });
    }

    /// Rows for the selected item, ordered by the active sort column.
    fn sorted_price_rows(&self) -> Vec<PriceRow> {
        let mut rows = self.price.rows.clone();
        let descending = self.price.descending;
        rows.sort_by(|a, b| {
            let ordering = match self.price.sort {
                PriceSort::Item => a.item_type_id.cmp(&b.item_type_id),
                PriceSort::City => a.city.cmp(&b.city),
                PriceSort::Quality => a.quality_level.cmp(&b.quality_level),
                PriceSort::Enchant => a.enchantment_level.cmp(&b.enchantment_level),
                PriceSort::Sell => a
                    .sell_price
                    .unwrap_or(i64::MAX)
                    .cmp(&b.sell_price.unwrap_or(i64::MAX)),
                PriceSort::Buy => a
                    .buy_price
                    .unwrap_or(i64::MIN)
                    .cmp(&b.buy_price.unwrap_or(i64::MIN)),
                PriceSort::Age => a
                    .sell_at
                    .into_iter()
                    .chain(a.buy_at)
                    .max()
                    .cmp(&b.sell_at.into_iter().chain(b.buy_at).max()),
            };
            if descending {
                ordering.reverse()
            } else {
                ordering
            }
        });
        rows
    }

    /// Numeric server id for the current session (0 when unknown).
    fn server_numeric(&self) -> i64 {
        ServerId::parse_key(&self.session.server).map_or(0, |server| i64::from(server.numeric()))
    }

    fn side_panel(&mut self, ui: &mut egui::Ui) {
        ui.heading("Filters");
        ui.label("Item id contains");
        if ui.text_edit_singleline(&mut self.item_query).changed() {
            self.dirty = true;
        }
        ui.add_space(4.0);
        ui.label("Location");
        let selected = self
            .location_filter
            .as_deref()
            .map_or_else(|| "All".to_string(), city_or_raw);
        let session_city = self.session.location.as_deref().map(city_or_raw);
        egui::ComboBox::from_id_salt("location")
            .selected_text(selected)
            .show_ui(ui, |ui| {
                if ui
                    .selectable_label(self.location_filter.is_none(), "All")
                    .clicked()
                {
                    self.location_filter = None;
                    self.dirty = true;
                }
                let mut listed: Vec<String> = self.locations.clone();
                if let Some(city) = session_city.as_ref()
                    && !listed.iter().any(|entry| entry == city)
                {
                    listed.insert(0, city.clone());
                }
                listed.sort_by_key(|city| Some(city.clone()) != session_city);
                for city in &listed {
                    let is_selected = self.location_filter.as_deref() == Some(city.as_str());
                    let label = if Some(city) == session_city.as_ref() {
                        format!("{city} (here)")
                    } else {
                        city.clone()
                    };
                    if ui
                        .selectable_label(is_selected, label)
                        .on_hover_text(format!("canonical city {city}"))
                        .clicked()
                    {
                        self.location_filter = Some(city.clone());
                        self.dirty = true;
                    }
                }
            });

        ui.separator();
        ui.heading("Session");
        ui.label(format!("server: {}", self.session.server));
        ui.label(format!(
            "character: {}",
            self.session.character.as_deref().unwrap_or("-")
        ));
        let raw_location = self.session.location.as_deref();
        let location_label = raw_location.map_or_else(|| "-".to_string(), city_or_raw);
        ui.label(format!(
            "location: {location_label} ({} · {})",
            self.session.source,
            if self.session.valid_location {
                "market"
            } else {
                "no market"
            }
        ))
        .on_hover_text(format!("raw location id: {}", raw_location.unwrap_or("-")));
        ui.label(format!("valid market: {}", self.session.valid_location));

        ui.separator();
        ui.heading("Local store");
        ui.label(format!("orders: {}", self.counts.orders));
        ui.label(format!("histories: {}", self.counts.histories));
        ui.label(format!("gold points: {}", self.counts.gold));
        if let Some(price) = self.gold_latest {
            ui.label(format!("gold: {}", format_silver(price)));
        }

        #[cfg(feature = "live")]
        {
            ui.separator();
            ui.heading("Live capture");
            let configured = self.capture.device();
            let device = if configured.is_empty() {
                match self.capture.resolved_device() {
                    Some(resolved) => format!("{resolved} (auto)"),
                    None => "(auto)".to_string(),
                }
            } else {
                configured.to_string()
            };
            ui.label(format!("device: {device}"));
            ui.label(format!(
                "state: {}",
                if self.capture.is_running() {
                    "capturing"
                } else {
                    "idle"
                }
            ));
            let status = self.capture.status();
            ui.label(format!("datagrams: {}", status.datagrams()));
            ui.label(format!("frames: {}", status.frames()));
            ui.label(format!("failed: {}", status.failed()));
            ui.label(format!("encrypted: {}", status.encrypted_frames()));
            ui.label(format!("observations: {}", status.observations()));
            ui.label(format!("store failed: {}", status.store_failed()));
            ui.add_space(4.0);
            let pinned = self.capture.override_is_user_set();
            ui.label(if pinned {
                "Location override (pinned)"
            } else {
                "Location override"
            });
            if ui
                .add(
                    egui::TextEdit::singleline(&mut self.location_override)
                        .hint_text("leave empty to follow the game zone (e.g. 4002)"),
                )
                .changed()
            {
                let value = self.location_override.trim().to_string();
                self.capture
                    .set_location_override((!value.is_empty()).then_some(value));
            }
            ui.label(
                egui::RichText::new(
                    "pins the market city only when you type one; leave empty to follow the zone decoded from the game",
                )
                .weak(),
            );
            if let Some(error) = self.capture.last_error() {
                ui.colored_label(egui::Color32::LIGHT_RED, error);
            }
        }

        ui.separator();
        ui.heading("Upload queue");
        match self.queue_diag.as_ref() {
            Some(diag) => {
                ui.label(format!("pending: {}", diag.pending));
                ui.label(format!("inflight: {}", diag.inflight));
                ui.label(format!("done: {}", diag.done));
                ui.label(format!("failed: {}", diag.failed));
                if let Some(error) = diag.last_error.as_deref() {
                    ui.colored_label(egui::Color32::LIGHT_RED, error);
                }
            }
            None => {
                ui.label("queue unavailable");
            }
        }
        ui.label(egui::RichText::new("uploads are off by default").weak());
    }

    fn snapshot_table(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.label(egui::RichText::new(format!("{} latest orders", self.orders.len())).strong());
            ui.label(egui::RichText::new("(local captures, cloud rows dimmed)").weak());
        });
        ui.separator();
        let now = unix_millis(std::time::SystemTime::now());
        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                egui::Grid::new("orders")
                    .striped(true)
                    .num_columns(8)
                    .spacing([14.0, 4.0])
                    .min_col_width(48.0)
                    .show(ui, |ui| {
                        for header in [
                            "ITEM", "LOCATION", "QL", "EN", "PRICE", "AMOUNT", "TYPE", "AGE",
                        ] {
                            ui.label(egui::RichText::new(header).strong());
                        }
                        ui.end_row();
                        for order in &self.orders {
                            let cloud = order.source.starts_with("cloud");
                            let text = |value: String| {
                                if cloud {
                                    egui::RichText::new(value).weak()
                                } else {
                                    egui::RichText::new(value)
                                }
                            };
                            ui.label(text(order.item_type_id.clone()));
                            ui.label(text(city_or_raw(&order.location_id)))
                                .on_hover_text(format!("raw location id: {}", order.location_id));
                            ui.label(text(order.quality_level.to_string()));
                            ui.label(text(order.enchantment_level.to_string()));
                            let price = ui
                                .label(text(format_silver(order.unit_price_silver)))
                                .on_hover_text(format!("raw: {}", order.unit_price_silver));
                            if cloud {
                                price.on_hover_text("pulled from the shared cloud");
                            }
                            ui.label(text(order.amount.to_string()));
                            ui.label(text(order.auction_type.clone()));
                            let (age, color) = age_label(order.last_seen_at, now);
                            ui.colored_label(
                                if cloud {
                                    color.gamma_multiply(0.6)
                                } else {
                                    color
                                },
                                age,
                            );
                            ui.end_row();
                        }
                    });
            });
    }
}

/// Fetch fresh AODP prices for one item (bypassing the cache window) and write
/// them into the store's `aodp_prices` cache. Runs on a background thread so
/// the UI never blocks on the network.
fn fetch_aodp_into_cache(
    db_path: &std::path::Path,
    server: ServerId,
    aodp_id: &str,
    qualities: &[i64],
    now: i64,
) -> Result<Vec<albion_rust_store::AodpPriceRecord>, String> {
    let query = BoardQuery {
        server,
        item_type_id: aodp_id.to_string(),
        quality_level: qualities.first().copied().unwrap_or(1),
        enchantment_level: 0,
        cities: Vec::new(),
        source: PriceSource::Aodp,
        endpoint: None,
        max_age: Duration::ZERO,
        max_local_age: Duration::ZERO,
        no_cache: true,
        timeout: Duration::from_secs(15),
    };
    let store = Store::open(db_path).map_err(|error| error.to_string())?;
    let mut records = Vec::new();
    for quality_level in qualities {
        let mut query = query.clone();
        query.quality_level = *quality_level;
        let built = build_board_with_store(&store, &query, now)
            .map_err(|error| format!("AODP fetch failed: {error}"))?;
        if let Some(warning) = built.warning {
            return Err(warning);
        }
        records.extend(
            store
                .aodp_prices(i64::from(server.numeric()), aodp_id, *quality_level)
                .map_err(|error| error.to_string())?,
        );
    }
    Ok(records)
}

/// Quality levels to read from the AODP cache for a price-checker query: the
/// selected quality only, or every quality (`1..=5`) when the picker is "Any".
fn aodp_qualities(selected: Option<i64>) -> Vec<i64> {
    match selected {
        Some(quality) => vec![quality],
        None => (1..=5).collect(),
    }
}

/// Format a raw wire price (`silver * 10000`) as silver.
fn format_silver(raw: i64) -> String {
    if raw % 10_000 == 0 {
        format!("{}", raw / 10_000)
    } else {
        format!("{:.2}", raw as f64 / 10_000.0)
    }
}

/// Group an already-in-silver value with thousands separators.
fn silver_text(value: i64) -> String {
    let digits = value.unsigned_abs().to_string();
    let mut grouped = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index) % 3 == 0 {
            grouped.push(',');
        }
        grouped.push(ch);
    }
    if value < 0 {
        format!("-{grouped}")
    } else {
        grouped
    }
}

/// A silver price or `-` when the side has no orders.
fn silver_opt(value: Option<i64>) -> String {
    value.map_or_else(|| "-".to_string(), silver_text)
}

/// Compact `Q.. E..` label for a saved favorite (sentinels mean "any").
fn favorite_label(favorite: &Favorite) -> String {
    let quality = if favorite.quality_level >= 0 {
        format!("Q{}", favorite.quality_level)
    } else {
        "Q*".to_string()
    };
    let enchant = if favorite.enchantment_level >= 0 {
        format!("E{}", favorite.enchantment_level)
    } else {
        "E*".to_string()
    };
    format!("{quality} {enchant}")
}

/// A clickable, sort-aware grid header.
fn sort_header(ui: &mut egui::Ui, sort: PriceSort, active: &mut PriceSort, descending: &mut bool) {
    let marker = if *active == sort {
        if *descending {
            " \u{25bc}"
        } else {
            " \u{25b2}"
        }
    } else {
        ""
    };
    let text = egui::RichText::new(format!("{}{marker}", sort.header())).strong();
    if ui.selectable_label(*active == sort, text).clicked() {
        if *active == sort {
            *descending = !*descending;
        } else {
            *active = sort;
            *descending = false;
        }
    }
}

/// Amber used for "running but no data yet" states.
fn waiting_color() -> egui::Color32 {
    egui::Color32::from_rgb(0xE0, 0xC0, 0x40)
}

/// Persistent freshness banner for a tab whose data is older than the Live
/// snapshot for the active scope. Renders nothing when every tab agrees.
///
/// The banner names a real lag only: a scope the tab shows with an older
/// timestamp than Live's. A scope the tab does not show at all is never listed
/// (nothing was hidden or dropped — see the freshness rule in
/// `docs/PROTOCOL.md`).
fn freshness_banner(ui: &mut egui::Ui, divergences: &[FreshnessDivergence], tab: &str) {
    if divergences.is_empty() {
        return;
    }
    let now = unix_millis(std::time::SystemTime::now());
    let summary = divergences
        .iter()
        .map(|divergence| divergence.summary(now))
        .collect::<Vec<_>>()
        .join("; ");
    ui.horizontal_wrapped(|ui| {
        ui.colored_label(
            waiting_color(),
            format!(
                "{tab} has an older row than Live for {} scope(s); the newest timestamp is \
                 shown: {summary}",
                divergences.len()
            ),
        );
    });
}

/// Colour for a freshness bucket: the same three tiers everywhere (Live's AGE
/// column, Price Checker rows and the Best board).
fn age_color(bucket: AgeBucket) -> egui::Color32 {
    match bucket {
        AgeBucket::Fresh => egui::Color32::LIGHT_GREEN,
        AgeBucket::Recent => waiting_color(),
        AgeBucket::Stale | AgeBucket::Unknown => egui::Color32::GRAY,
    }
}

/// Human-readable age plus a freshness color for a freshness timestamp
/// (`last_seen_at` or an AODP date). Delegates to the shared
/// [`albion_rust_market::freshness`] helper so every tab prints the same label
/// and colour for the same timestamp.
fn age_label(at: i64, now: i64) -> (String, egui::Color32) {
    let age = freshness(Some(at), now);
    (age.label, age_color(age.bucket))
}

/// Static label for an Action tab step.
#[cfg(feature = "live")]
fn action_kind_label(kind: ActionKind) -> &'static str {
    kind.label()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored_bag(order_id: i64, location: &str, wire: i64) -> albion_rust_albion::MarketOrder {
        albion_rust_albion::MarketOrder {
            id: order_id,
            item_type_id: "T4_BAG".to_string(),
            location_id: Some(location.to_string()),
            quality_level: Some(1),
            enchantment_level: Some(0),
            unit_price_silver: wire,
            amount: 1,
            auction_type: "offer".to_string(),
            ..Default::default()
        }
    }

    fn insert_bag(store: &mut Store, hash: &str, order: albion_rust_albion::MarketOrder, at: i64) {
        store
            .insert_observations(
                &[albion_rust_albion::Observation::MarketOrders(
                    albion_rust_albion::MarketOrdersObservation {
                        source: albion_rust_albion::AuctionSource::Offers,
                        server_id: Some(ServerId::Asia),
                        location_id: order.location_id().to_string(),
                        context: None,
                        snapshot_hash: hash.to_string(),
                        orders: vec![order],
                    },
                )],
                at,
            )
            .expect("insert");
    }

    /// Phase 0 (L4.1/L4.2/L4.3): rows filed under Brecilien's hub (`5000`), bank
    /// (`5002`) and market (`5003`) zones fold to one city: the Live filter
    /// lists `Brecilien` once with no raw id, and the Best board shows one
    /// Brecilien row and no `5000`.
    #[test]
    fn best_board_shows_one_brecilien_row_after_a_5000_capture() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        let store = app.store.as_mut().expect("store");
        let now = unix_millis(std::time::SystemTime::now());
        insert_bag(store, "h-5000", stored_bag(1, "5000", 910_000), now);
        insert_bag(store, "h-5002", stored_bag(2, "5002", 920_000), now);
        insert_bag(store, "h-5003", stored_bag(3, "5003", 900_000), now);

        app.dirty = true;
        app.refresh();
        assert_eq!(
            app.locations,
            vec!["Brecilien".to_string()],
            "the filter lists one canonical city and no raw zone id"
        );

        let board = build_board_with_store(
            app.store.as_ref().expect("store"),
            &BoardQuery {
                server: ServerId::Asia,
                item_type_id: "T4_BAG".to_string(),
                quality_level: 1,
                enchantment_level: 0,
                cities: Vec::new(),
                source: PriceSource::Local,
                endpoint: None,
                max_age: Duration::from_secs(600),
                max_local_age: Duration::ZERO,
                no_cache: true,
                timeout: Duration::from_secs(1),
            },
            now,
        )
        .expect("board");
        assert_eq!(
            board.board.quotes.len(),
            1,
            "one Brecilien row, no 5000/5002 duplicates: {:?}",
            board.board.quotes
        );
        assert_eq!(board.board.quotes[0].city, "Brecilien");
        assert_eq!(
            board.board.quotes[0].quote.cheapest_ask,
            Some(90),
            "the market zone's cheaper price wins"
        );
    }

    /// Phase 0 (L4.2): the Price checker for one item with rows in Thetford and
    /// Brecilien shows exactly those two cities, never `5000`.
    #[test]
    fn price_checker_shows_thetford_and_brecilien_only() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        let store = app.store.as_mut().expect("store");
        insert_bag(store, "h-0007", stored_bag(1, "0007", 810_000), 1_000);
        insert_bag(store, "h-5000", stored_bag(2, "5000", 910_000), 1_000);

        app.price.selected = Some("T4_BAG".to_string());
        app.dirty = true;
        app.refresh();
        let cities: Vec<&str> = app.price.rows.iter().map(|row| row.city.as_str()).collect();
        assert!(cities.contains(&"Thetford"), "{cities:?}");
        assert!(cities.contains(&"Brecilien"), "{cities:?}");
        assert!(
            !cities.iter().any(|city| city.parse::<i64>().is_ok()),
            "no raw zone id is rendered as a city: {cities:?}"
        );
    }

    #[test]
    fn silver_formatting_divides_by_ten_thousand() {
        assert_eq!(format_silver(910_000), "91");
        assert_eq!(format_silver(50_000), "5");
        assert_eq!(format_silver(12_340), "1.23");
        assert_eq!(format_silver(0), "0");
    }

    #[test]
    fn age_buckets_and_freshness_color() {
        let now = 1_000_000i64;
        let (text, color) = age_label(now - 5_000, now);
        assert_eq!(text, "5s");
        assert_eq!(color, egui::Color32::LIGHT_GREEN);

        assert_eq!(age_label(now - 120_000, now).0, "2m");
        assert_eq!(age_label(now - 7_200_000, now).0, "2h");
        assert_eq!(age_label(now - 172_800_000, now).0, "2d");

        // Every stale row is grey, matching the shared freshness bucket.
        assert_eq!(
            age_label(now - 172_800_000, now).1,
            age_color(AgeBucket::Stale)
        );
    }

    /// Price Checker rows and Live both report freshness from `last_seen_at`,
    /// so a row re-observed a minute ago reads `1m` on every tab instead of a
    /// day old because its first capture was yesterday.
    #[test]
    fn price_checker_age_matches_live_age_for_the_same_scope() {
        let now = 10_000_000i64;
        let mut store = Store::open_in_memory().expect("open");
        let snapshot = |hash: &str| {
            albion_rust_albion::Observation::MarketOrders(
                albion_rust_albion::MarketOrdersObservation {
                    source: albion_rust_albion::AuctionSource::Offers,
                    server_id: None,
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: hash.to_string(),
                    orders: vec![albion_rust_albion::MarketOrder {
                        id: 1,
                        item_type_id: "T4_SOUL".to_string(),
                        location_id: Some("0007".to_string()),
                        quality_level: Some(1),
                        enchantment_level: Some(0),
                        unit_price_silver: 910_000,
                        amount: 5,
                        auction_type: "offer".to_string(),
                        ..Default::default()
                    }],
                },
            )
        };
        // Captured two days ago, re-observed one minute ago.
        store
            .insert_observations(&[snapshot("old")], now - 2 * 86_400_000)
            .unwrap();
        store
            .insert_observations(&[snapshot("old")], now - 60_000)
            .unwrap();

        let live_age = age_label(
            store.latest_orders("T4_SOUL", None).unwrap()[0].last_seen_at,
            now,
        );
        let rows = price_check(&store, "T4_SOUL", Some(1), Some(0)).unwrap();
        assert_eq!(rows.len(), 1);
        let checker_age = freshness(rows[0].sell_at, now);
        assert_eq!(
            checker_age.label, live_age.0,
            "Price Checker must show the same age as Live"
        );
        assert_eq!(checker_age.label, "1m");
        assert_eq!(age_color(checker_age.bucket), live_age.1);
    }

    fn test_app(store: Store, ctx: &egui::Context) -> App {
        let mut app = {
            let (sender, receiver) = media_channel();
            let media_config = albion_rust_core::config::UiConfig::default();
            App {
                store: Some(store),
                queue: None,
                db_path: PathBuf::new(),
                poll_interval: Duration::from_secs(5),
                last_poll: Instant::now(),
                dirty: false,
                data_version: DataVersion::default(),
                orders_revision: None,
                capture_or_sync_event_this_frame: false,
                cloud_wake: Arc::new(AtomicBool::new(false)),
                capture_wake: Arc::new(AtomicBool::new(false)),
                active_tab: Tab::Price,
                action_log: Vec::new(),
                #[cfg(feature = "live")]
                action_generation: 0,
                item_query: String::new(),
                location_filter: None,
                orders: Vec::new(),
                locations: Vec::new(),
                session: Session::default(),
                counts: Counts::default(),
                gold_latest: None,
                queue_diag: None,
                best: BestPanel::new(),
                price: PricePanel::new(),
                icons: IconCache::new(&media_config, sender.clone()),
                names: NameCache::new(&media_config, sender),
                media: receiver,
                error: None,
                #[cfg(feature = "live")]
                location_override: String::new(),
                ctx: ctx.clone(),
                #[cfg(feature = "live")]
                generation: 0,
                #[cfg(feature = "live")]
                live_item: None,
                #[cfg(feature = "live")]
                capture: CaptureController::new("", "", PathBuf::new()),
                cloud: CloudController::new(PathBuf::new(), ServerId::Asia),
                cloud_config: CloudConfig::default(),
                config: Config::default(),
                config_path: None,
                config_error: None,
                cloud_password_visible: false,
                cloud_status: crate::cloud::CloudStatus::default(),
                price_aodp_fetch: false,
                price_aodp: None,
            }
        };
        app.refresh();
        app
    }

    #[test]
    fn cloud_toggle_and_password_drive_the_status_line() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        assert_eq!(app.cloud_status.line().1, CloudTone::Off);

        app.cloud_config.enabled = true;
        app.cloud_config.password.clear();
        app.config_path = None;
        app.cloud_config_changed();
        assert_eq!(app.cloud_status.line().1, CloudTone::Warn);
        assert!(
            app.config_error
                .as_deref()
                .is_some_and(|error| error.contains("no config path")),
            "saving without a path is reported instead of silently dropped"
        );
        assert!(
            app.cloud.is_worker_stopped(),
            "a blank password must not spawn a sync worker"
        );
    }

    #[test]
    fn expensive_queries_run_only_when_the_store_changes() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        assert_eq!(app.counts.orders, 0);
        let version = app.data_version;
        assert!(version.0.is_some());

        app.refresh();
        assert_eq!(app.data_version, version);

        app.store
            .as_ref()
            .expect("store")
            .set_meta("last_character", "Tester")
            .expect("meta");
        app.refresh();
        assert_eq!(app.session.character.as_deref(), Some("Tester"));
        assert_eq!(app.data_version, version, "meta writes are cheap-only");
        assert_eq!(
            app.orders_revision,
            Some(0),
            "the orders revision is tracked separately from data_version"
        );

        app.dirty = true;
        app.refresh();
        assert!(!app.dirty);
        assert_eq!(app.data_version, version);
    }

    #[test]
    fn new_observations_refresh_the_expensive_queries() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        let version = app.data_version;

        let observation = albion_rust_albion::Observation::MarketOrders(
            albion_rust_albion::MarketOrdersObservation {
                source: albion_rust_albion::AuctionSource::Offers,
                server_id: Some(ServerId::Asia),
                location_id: "4002".to_string(),
                context: None,
                snapshot_hash: "hash-1".to_string(),
                orders: vec![albion_rust_albion::MarketOrder {
                    id: 1,
                    item_type_id: "T4_BAG".to_string(),
                    item_group_type_id: None,
                    location_id: Some("4002".to_string()),
                    quality_level: Some(1),
                    enchantment_level: Some(0),
                    unit_price_silver: 100_000,
                    amount: 3,
                    auction_type: "offer".to_string(),
                    expires: None,
                    distance_fee: None,
                    total_price_silver: None,
                    tier: None,
                    is_finished: None,
                    seller_character_id: None,
                    seller_name: None,
                }],
            },
        );
        let stored = app
            .store
            .as_mut()
            .expect("store")
            .insert_observations(&[observation], 1_700_000_000_000)
            .expect("insert");
        assert_eq!(stored, 1);

        app.refresh();
        assert_ne!(app.data_version, version);
        assert_eq!(app.counts.orders, 1);
        assert_eq!(app.orders.len(), 1);
        assert_eq!(app.orders[0].item_type_id, "T4_BAG");
    }

    /// Phase 4 / bug 4: regardless of which tab is active, a store change
    /// (new `data_version`) re-runs the Live snapshot, the Price checker rows
    /// and the Best-price search in the same poll, and queues the Best-price
    /// board rebuild.
    #[test]
    fn a_store_change_refreshes_every_tab_in_the_same_poll() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        app.price.query = "T4_BAG".to_string();
        app.dirty = true;
        app.refresh();
        assert!(app.price.results.is_empty(), "no rows yet");
        assert_eq!(app.best.results.len(), 0);
        let version = app.data_version;

        let observation = albion_rust_albion::Observation::MarketOrders(
            albion_rust_albion::MarketOrdersObservation {
                source: albion_rust_albion::AuctionSource::Offers,
                server_id: Some(ServerId::Asia),
                location_id: "4002".to_string(),
                context: None,
                snapshot_hash: "hash-1".to_string(),
                orders: vec![albion_rust_albion::MarketOrder {
                    id: 1,
                    item_type_id: "T4_BAG".to_string(),
                    location_id: Some("4002".to_string()),
                    quality_level: Some(1),
                    enchantment_level: Some(0),
                    unit_price_silver: 100_000,
                    amount: 3,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                }],
            },
        );
        app.store
            .as_mut()
            .expect("store")
            .insert_observations(&[observation], 1_700_000_000_000)
            .expect("insert");

        // The Live tab is the active one; the other tabs must still update.
        app.active_tab = Tab::Live;
        app.refresh();
        assert_ne!(
            app.data_version, version,
            "a new store version is picked up"
        );
        assert_eq!(app.orders.len(), 1, "Live snapshot refreshed");
        assert!(
            app.price.results.contains(&"T4_BAG".to_string()),
            "Price checker search refreshed while another tab is active"
        );
        assert!(
            app.best.results.contains(&"T4_BAG".to_string()),
            "Best-price search refreshed while another tab is active"
        );
        assert!(
            app.best.needs_refresh,
            "the Best-price board is queued for the same-frame rebuild"
        );
    }

    /// Phase 4: a cloud pull bumps `orders_revision` inside `insert_cloud_rows`
    /// and wakes the UI; the next poll sees the revision (and data version)
    /// move and rebuilds every tab.
    #[test]
    fn a_cloud_pull_moves_the_revision_and_refreshes_the_tabs() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        app.price.query = "T4_BAG".to_string();
        app.dirty = true;
        app.refresh();
        let version = app.data_version;
        let revision = app.orders_revision;

        let pulled = albion_rust_store::CloudPushOrder {
            server_id: i64::from(ServerId::Asia.numeric()),
            order_id: 7,
            item_type_id: "T4_BAG".to_string(),
            item_group_type_id: None,
            location_id: "4002".to_string(),
            quality_level: 1,
            enchantment_level: 0,
            unit_price_silver: 99_000,
            amount: 2,
            auction_type: "offer".to_string(),
            expires: None,
            source: "cloud:partner:offers".to_string(),
            observed_at: 1_700_000_000_000,
            snapshot_hash: "cloud-hash".to_string(),
        };
        app.store
            .as_mut()
            .expect("store")
            .insert_cloud_rows(&[pulled], &[], &[])
            .expect("pull");

        app.refresh();
        assert_ne!(app.orders_revision, revision, "pull bumps the revision");
        assert_ne!(app.data_version, version);
        assert_eq!(app.orders.len(), 1);
        assert!(app.price.results.contains(&"T4_BAG".to_string()));
        assert!(app.best.results.contains(&"T4_BAG".to_string()));
        assert!(app.best.needs_refresh);
    }

    /// Phase 4: the poll's own classification tells a local capture write from
    /// a cloud pull (which wakes the UI before the poll runs).
    #[test]
    fn store_poll_tells_a_capture_write_from_a_cloud_pull() {
        let empty = StorePoll::default();
        assert!(!empty.changed && !empty.orders_moved());
        assert!(!empty.local_capture(false));

        let capture = StorePoll {
            version: DataVersion(Some(2)),
            orders_revision: Some(1),
            revision_delta: 1,
            changed: true,
        };
        assert!(capture.orders_moved());
        assert!(
            capture.local_capture(false),
            "a move with no pull wake is a local capture write"
        );
        assert!(
            !capture.local_capture(true),
            "a move already explained by a pull wake is not a capture"
        );

        let pull = StorePoll {
            version: DataVersion(Some(3)),
            orders_revision: Some(2),
            revision_delta: 1,
            changed: true,
        };
        assert!(
            !pull.local_capture(true),
            "the pull waker owns its revision bump"
        );
        assert!(
            pull.local_capture(false),
            "without a pull wake the same move would read as a capture"
        );

        let fingerprint_only = StorePoll {
            version: DataVersion(Some(4)),
            orders_revision: Some(2),
            revision_delta: 0,
            changed: true,
        };
        assert!(!fingerprint_only.orders_moved());
        assert!(!fingerprint_only.local_capture(false));
    }

    /// Bugs 6 and 7: AODP is off by default in both panels; the toggle is the
    /// only way to include the live read API.
    #[test]
    fn aodp_toggle_defaults_off_in_both_panels() {
        let best = BestPanel::new();
        assert_eq!(
            best.source,
            PriceSource::Local,
            "Best price must default to local, not AODP"
        );
        assert!(!best.uses_aodp());

        let price = PricePanel::new();
        assert!(!price.uses_aodp, "Price checker must default to local");

        let mut best = BestPanel::new();
        best.set_uses_aodp(true);
        assert_eq!(best.source, PriceSource::Auto);
        assert!(best.needs_refresh, "toggling AODP queues a rebuild");
        best.set_uses_aodp(false);
        assert_eq!(best.source, PriceSource::Local);
    }

    /// Bug 8: Best price auto-refreshes without a *Fetch* click when the
    /// selected item, quality or AODP toggle changes, and *Fetch* is only a
    /// force-refresh for the AODP leg.
    #[test]
    fn selecting_an_item_starts_a_best_fetch_without_fetch_click() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        // The initial default item fetch runs once; drain it by pointing the
        // receiver at nothing so the next call is deterministic.
        app.best.receiver = None;
        app.best.loading = false;
        app.best.needs_refresh = true;
        app.best.item = "T4_BAG".to_string();
        app.best.last_auto = None;

        app.maybe_auto_best();
        assert!(
            app.best.loading,
            "a changed selection must start a fetch without a Fetch click"
        );
        assert!(app.best.receiver.is_some());
        assert!(!app.best.needs_refresh, "the refresh was consumed");
        assert!(app.best.last_auto.is_some());
    }

    /// Bug 8: while AODP is off the board rebuilds from local + cloud rows
    /// without a network leg, and *Fetch* stays disabled (the `can_fetch` UI
    /// condition only enables it when `uses_aodp()` is true).
    #[test]
    fn best_fetch_is_disabled_unless_aodp_is_on() {
        let best = BestPanel::new();
        assert!(!best.uses_aodp());

        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        let enabled = app.best.uses_aodp() && !app.best.loading;
        assert!(!enabled, "Fetch is disabled while AODP is off");
        app.best.set_uses_aodp(true);
        app.best.loading = false;
        assert!(app.best.uses_aodp() && !app.best.loading);
    }

    /// An empty Best-price selection is filled from the first search result so
    /// a search never leaves the board showing "no data yet".
    #[test]
    fn best_price_auto_selects_the_first_search_result() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        let observation = albion_rust_albion::Observation::MarketOrders(
            albion_rust_albion::MarketOrdersObservation {
                source: albion_rust_albion::AuctionSource::Offers,
                server_id: Some(ServerId::Asia),
                location_id: "4002".to_string(),
                context: None,
                snapshot_hash: "hash-1".to_string(),
                orders: vec![albion_rust_albion::MarketOrder {
                    id: 1,
                    item_type_id: "T4_BAG".to_string(),
                    location_id: Some("4002".to_string()),
                    quality_level: Some(1),
                    enchantment_level: Some(0),
                    unit_price_silver: 100_000,
                    amount: 3,
                    auction_type: "offer".to_string(),
                    ..Default::default()
                }],
            },
        );
        app.store
            .as_mut()
            .expect("store")
            .insert_observations(&[observation], 1_700_000_000_000)
            .expect("insert");
        app.best.item = String::new();
        app.best.query = "T4_BAG".to_string();
        app.dirty = true;
        app.refresh();
        assert_eq!(app.best.results.len(), 1);
        assert_eq!(app.best.item, "T4_BAG");
    }

    /// The Price checker merges the cached AODP rows only when its toggle is
    /// on, and uses the store cache rather than the network.
    #[test]
    fn price_checker_merges_cached_aodp_only_when_toggle_is_on() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        app.store
            .as_ref()
            .expect("store")
            .upsert_aodp_prices(&[albion_rust_store::AodpPriceRecord {
                server_id: i64::from(ServerId::Asia.numeric()),
                item_type_id: "T4_SOUL".to_string(),
                quality_level: 1,
                location_id: "Thetford".to_string(),
                sell_price_min: 77,
                sell_price_min_date: Some("2026-12-25T10:00:00".to_string()),
                buy_price_max: 70,
                buy_price_max_date: Some("2026-12-25T10:00:00".to_string()),
                fetched_at: 1_000,
            }])
            .expect("cache aodp");

        app.price.selected = Some("T4_SOUL".to_string());
        app.refresh();
        assert!(
            app.price.rows.is_empty(),
            "local rows only while AODP is off"
        );

        app.price.uses_aodp = true;
        app.dirty = true;
        app.refresh();
        let thetford = app
            .price
            .rows
            .iter()
            .find(|row| row.city == "Thetford")
            .expect("AODP Thetford row is merged when the toggle is on");
        assert_eq!(thetford.sell_price, Some(77));
        assert_eq!(thetford.buy_price, Some(70));
        assert_eq!(thetford.sell_amount, 0);
    }

    /// `aodp_qualities` reads the selected quality only, or every quality when
    /// the picker is "Any".
    #[test]
    fn aodp_quality_fan_out_matches_the_picker() {
        assert_eq!(aodp_qualities(Some(3)), vec![3]);
        assert_eq!(aodp_qualities(None), vec![1, 2, 3, 4, 5]);
    }

    /// Phase 2: with two identical snapshots (the second fresh), Live, Price
    /// Checker and the Best board all report the same newest timestamp, so no
    /// divergence is flagged and the diagnostics bundle says so.
    #[test]
    fn cross_tab_freshness_agrees_after_an_identical_refresh() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        let now = 1_700_000_000_000i64;
        let snapshot = |hash: &str| {
            albion_rust_albion::Observation::MarketOrders(
                albion_rust_albion::MarketOrdersObservation {
                    source: albion_rust_albion::AuctionSource::Offers,
                    server_id: Some(ServerId::Asia),
                    location_id: "0007".to_string(),
                    context: None,
                    snapshot_hash: hash.to_string(),
                    orders: vec![albion_rust_albion::MarketOrder {
                        id: 1,
                        item_type_id: "T4_SOUL".to_string(),
                        location_id: Some("0007".to_string()),
                        quality_level: Some(1),
                        enchantment_level: Some(0),
                        unit_price_silver: 910_000,
                        amount: 5,
                        auction_type: "offer".to_string(),
                        ..Default::default()
                    }],
                },
            )
        };
        let store = app.store.as_mut().expect("store");
        store
            .insert_observations(&[snapshot("old")], now - 86_400_000)
            .expect("old snapshot");
        store
            .insert_observations(&[snapshot("old")], now - 60_000)
            .expect("fresh identical snapshot");

        app.price.selected = Some("T4_SOUL".to_string());
        app.dirty = true;
        app.refresh();
        assert!(
            app.price.freshness.is_empty(),
            "Price Checker reads the same newest slice as Live: {:?}",
            app.price.freshness
        );
        let live_at = app.orders[0].last_seen_at;
        assert_eq!(app.price.rows[0].sell_at, Some(live_at));

        let diagnostics = app.diagnostics();
        assert!(
            diagnostics.contains("freshness: all tabs agree"),
            "diagnostics carries the freshness summary: {diagnostics}"
        );
    }

    /// Phase 2: a stale Price Checker row (say a cloud pull that never got the
    /// newer local capture) is flagged against Live and adopted to the newest
    /// timestamp on the next refresh.
    #[test]
    fn divergent_price_checker_row_is_flagged_and_adopted() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        let observed_at = 1_700_000_000_000i64;
        app.store
            .as_mut()
            .expect("store")
            .insert_observations(
                &[albion_rust_albion::Observation::MarketOrders(
                    albion_rust_albion::MarketOrdersObservation {
                        source: albion_rust_albion::AuctionSource::Offers,
                        server_id: Some(ServerId::Asia),
                        location_id: "0007".to_string(),
                        context: None,
                        snapshot_hash: "fresh".to_string(),
                        orders: vec![albion_rust_albion::MarketOrder {
                            id: 1,
                            item_type_id: "T4_SOUL".to_string(),
                            location_id: Some("0007".to_string()),
                            quality_level: Some(1),
                            enchantment_level: Some(0),
                            unit_price_silver: 910_000,
                            amount: 5,
                            auction_type: "offer".to_string(),
                            ..Default::default()
                        }],
                    },
                )],
                observed_at,
            )
            .expect("insert");

        // Simulate a tab holding an older timestamp for the same scope.
        let mut stale_rows = vec![PriceRow {
            item_type_id: "T4_SOUL".to_string(),
            location_id: "0007".to_string(),
            city: "Thetford".to_string(),
            quality_level: 1,
            enchantment_level: 0,
            sell_price: Some(91),
            sell_amount: 5,
            sell_at: Some(observed_at - 3_600_000),
            buy_price: None,
            buy_amount: 0,
            buy_at: None,
        }];
        let divergences = albion_rust_market::report_price_check_against_live(
            app.store.as_ref().expect("store"),
            "T4_SOUL",
            None,
            &stale_rows,
        )
        .expect("report");
        assert_eq!(divergences.len(), 1);
        assert!(
            divergences[0].lag_ms >= 3_600_000,
            "an hour-old row must show the lag: {divergences:?}"
        );

        app.price.selected = Some("T4_SOUL".to_string());
        app.price.rows = std::mem::take(&mut stale_rows);
        // Same as the refresh path: adopt newest + keep the divergences for
        // the banner and diagnostics.
        app.store
            .as_ref()
            .expect("store")
            .latest_orders("T4_SOUL", None)
            .expect("live");
        let adopted =
            albion_rust_market::adopt_price_check_freshness(&mut app.price.rows, &divergences);
        assert_eq!(adopted, 1);
        assert_eq!(app.price.rows[0].sell_at, Some(observed_at));
    }

    /// Bug 2: a Best board that finishes after the store moved on must not
    /// stamp the panel with its old version — otherwise the "local data
    /// changed" banner sticks and the panel stays one generation behind Live
    /// while many items are fetched.
    #[test]
    fn a_best_build_that_finishes_after_a_store_write_is_rebuilt() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        app.best.item = "T4_SOUL".to_string();
        app.best.needs_refresh = false;
        app.best.loading = true;
        app.data_version = DataVersion(Some(7));

        let (tx, rx) = channel();
        app.best.receiver = Some(rx);
        let built = BestResult {
            board: Board::from_quotes(
                "T4_SOUL",
                1,
                0,
                ServerId::Asia,
                albion_rust_market::BoardSource::Local,
                9_000,
                Vec::new(),
            ),
            warning: None,
            item: "T4_SOUL".to_string(),
            local_version: 5,
            freshness: Vec::new(),
        };
        tx.send(Ok(built)).unwrap();

        app.poll_best_fetch();
        assert!(
            app.best.needs_refresh,
            "a board built for an older version must be queued for rebuild"
        );
        assert_ne!(
            app.best.local_version,
            Some(5),
            "the stale build version must not be stamped as current"
        );
    }

    #[test]
    fn a_best_build_for_the_current_version_is_not_rebuilt() {
        let ctx = egui::Context::default();
        let store = Store::open_in_memory().expect("open store");
        let mut app = test_app(store, &ctx);
        app.best.item = "T4_SOUL".to_string();
        app.best.signature = app.best_signature();
        app.best.needs_refresh = false;
        app.best.loading = true;
        app.data_version = DataVersion(Some(7));

        let (tx, rx) = channel();
        app.best.receiver = Some(rx);
        let built = BestResult {
            board: Board::from_quotes(
                "T4_SOUL",
                1,
                0,
                ServerId::Asia,
                albion_rust_market::BoardSource::Local,
                9_000,
                Vec::new(),
            ),
            warning: None,
            item: "T4_SOUL".to_string(),
            local_version: 7,
            freshness: Vec::new(),
        };
        tx.send(Ok(built)).unwrap();

        app.poll_best_fetch();
        assert!(!app.best.needs_refresh, "a current board needs no rebuild");
        assert_eq!(app.best.local_version, Some(7));
    }
}
