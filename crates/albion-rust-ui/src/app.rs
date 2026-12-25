//! egui/eframe desktop shell (feature `ui`).
//!
//! Reads only from the local SQLite store and polls it on an interval, so the
//! view never blocks capture. The one exception is item icons, which are
//! fetched from Albion's render endpoint on a background thread and cached on
//! disk (see [`crate::icons`]); market data itself never touches the network.

use std::path::PathBuf;
#[cfg(feature = "live")]
use std::sync::Arc;
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

use albion_rust_core::ServerId;
use albion_rust_core::clock::unix_millis;
use albion_rust_core::config::{CloudConfig, Config};
use albion_rust_market::{
    Board, BoardQuery, PriceRow, PriceSource, TaxConfig, build_board_with_store, format_share_with,
    price_check, quality_name,
};

use albion_rust_store::{Favorite, Store, StoredOrder};
use albion_rust_upload::{Queue, QueueDiagnostics};
use eframe::egui;

#[cfg(feature = "live")]
use crate::capture::{CaptureController, CapturedItem};
use crate::cloud::{CloudController, CloudTone};
use crate::icons::{IconCache, icon_cell};
use crate::media::{MediaReceiver, media_channel};
use crate::names::NameCache;

/// Store fingerprint last seen by the expensive queries. A cheap poll compares
/// against `Store::data_version` and only re-runs the searches / price checks
/// when the store actually changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct DataVersion(Option<i64>);

/// Maximum rows fetched per poll.
const SNAPSHOT_LIMIT: i64 = 1000;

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
    live: bool,
    local_only: bool,
    needs_refresh: bool,
    signature: String,
    last_auto: Option<Instant>,
    local_version: Option<i64>,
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
            live: true,
            local_only: false,
            needs_refresh: true,
            signature: String::new(),
            last_auto: None,
            local_version: None,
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
        }
    }
}

/// A saved item plus its current best cross-city sell/buy, refreshed each poll.
#[derive(Debug, Clone)]
struct FavoriteView {
    favorite: Favorite,
    best_sell: Option<(String, i64)>,
    best_buy: Option<(String, i64)>,
}

/// Price-checker state: the search filters, the selected item and its per-city
/// best sell/buy rows. Everything is read from the local store.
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
        }
    }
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
    active_tab: Tab,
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
        let mut app = Self {
            store: Store::open(&options.db_path).ok(),
            queue: Queue::open(&options.db_path).ok(),
            db_path: options.db_path,
            poll_interval: options.poll_interval,
            last_poll: Instant::now() - options.poll_interval,
            dirty: false,
            data_version: DataVersion::default(),
            active_tab: Tab::Price,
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
        };
        app.cloud_status = app.cloud.status(&app.cloud_config);
        #[cfg(feature = "live")]
        {
            let ctx = app.ctx.clone();
            app.capture
                .set_waker(Arc::new(move || ctx.request_repaint()));
        }
        app.refresh();
        #[cfg(feature = "live")]
        if app.location_override.is_empty() {
            if let Some(location) = app.session.location.clone() {
                app.location_override = location.clone();
                app.capture.set_location_override(Some(location));
            }
        }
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

    /// Poll cycle: always read the cheap summary, and only re-run the expensive
    /// item queries when something changed (explicit `dirty`, a fresh capture
    /// generation, or a new `store.data_version()`).
    fn refresh(&mut self) {
        self.last_poll = Instant::now();
        let Some(store) = self.store.as_ref() else {
            self.error = Some(format!(
                "could not open database {}",
                self.db_path.display()
            ));
            return;
        };
        let version = DataVersion(Some(store.data_version()));
        self.refresh_cheap();

        let changed = self.dirty || version != self.data_version;
        if !changed {
            return;
        }
        self.dirty = false;
        self.data_version = version;
        self.refresh_expensive();
        self.cloud.notify_store_written();
    }

    /// Session meta, counts, queue diagnostics and the latest gold price: cheap
    /// indexed reads done on every poll so the header and side panel stay live.
    fn refresh_cheap(&mut self) {
        let Some(store) = self.store.as_ref() else {
            return;
        };
        let character = store.get_meta("last_character").ok().flatten();
        let location_meta = store.get_meta("last_location").ok().flatten();
        let valid_location = location_meta
            .as_deref()
            .is_some_and(albion_rust_albion::is_valid_location);
        self.session = Session {
            server: store
                .get_meta("last_server")
                .ok()
                .flatten()
                .unwrap_or_else(|| "-".to_string()),
            character,
            location: location_meta,
            valid_location,
        };

        self.counts = Counts {
            orders: store.order_count(),
            histories: store.history_count(),
            gold: store.gold_count(),
        };
        self.gold_latest = store
            .gold_prices()
            .ok()
            .and_then(|prices| prices.first().map(|point| point.price));

        if let Some(queue) = self.queue.as_ref() {
            self.queue_diag = queue.diagnostics().ok();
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
        let location = self.location_filter.as_deref();
        match store.latest_orders_filtered(item, location, SNAPSHOT_LIMIT) {
            Ok(rows) => {
                self.orders = rows;
                self.error = None;
            }
            Err(error) => self.error = Some(error.to_string()),
        }

        self.locations = store.distinct_locations().unwrap_or_default();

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
        self.best.results = store
            .search_item_ids(name, self.best.tier, self.best.enchant, 200)
            .unwrap_or_default();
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
        self.price.results = store
            .search_item_ids(name, self.price.tier, self.price.enchant, 200)
            .unwrap_or_default();

        if self.price.selected.is_none() {
            self.price.selected = self.price.results.first().cloned();
        }
        self.price.rows = match self.price.selected.as_deref() {
            Some(item) => {
                price_check(store, item, self.price.quality, self.price.enchant).unwrap_or_default()
            }
            None => Vec::new(),
        };

        self.price.favorites = store
            .favorites()
            .unwrap_or_default()
            .into_iter()
            .map(|favorite| {
                let rows = price_check(
                    store,
                    &favorite.item_type_id,
                    Some(favorite.quality_level),
                    Some(favorite.enchantment_level),
                )
                .unwrap_or_default();
                let best_sell = rows
                    .iter()
                    .filter_map(|row| row.sell_price.map(|price| (row.city.clone(), price)))
                    .min_by_key(|(_, price)| *price);
                let best_buy = rows
                    .iter()
                    .filter_map(|row| row.buy_price.map(|price| (row.city.clone(), price)))
                    .max_by_key(|(_, price)| *price);
                FavoriteView {
                    favorite,
                    best_sell,
                    best_buy,
                }
            })
            .collect();
    }

    /// Auto-refresh the Best-price board when live mode is on and either the
    /// query changed or fresh local data arrived.
    ///
    /// The fetch is keyed on the store's `data_version`, so a late result can
    /// never mark the panel current while newer capture rows are already
    /// waiting: if the version changed while the fetch was in flight, the
    /// board is re-fetched instead of being silently left behind.
    fn maybe_auto_best(&mut self) {
        if !self.best.live || self.best.loading || self.best.receiver.is_some() {
            return;
        }
        let signature = format!(
            "{}|{}|{}|{}|{}|{}",
            self.best.item.trim(),
            self.best.quality,
            self.best.enchant_level(),
            self.best.server.numeric(),
            self.best.cities.trim(),
            self.best.local_only,
        );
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
        if self
            .best
            .last_auto
            .is_some_and(|last| last.elapsed() < Duration::from_millis(1500))
        {
            self.ctx.request_repaint_after(Duration::from_millis(250));
            return;
        }
        self.best.needs_refresh = false;
        self.best.last_auto = Some(Instant::now());
        self.start_best_fetch(self.ctx.clone());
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
        self.refresh_cloud();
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
                }
                self.live_item = self.capture.status().last_item();
            }
        }
        self.maybe_auto_best();
        if self.dirty || self.last_poll.elapsed() >= self.poll_interval {
            self.refresh();
        }
        if media_busy || self.best.loading {
            ui.ctx().request_repaint_after(Duration::from_millis(250));
        } else if self.dirty || self.best.needs_refresh || fetch_was_pending {
            ui.ctx().request_repaint();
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
            });
        egui::CentralPanel::default().show(ui, |ui| match self.active_tab {
            Tab::Live => self.snapshot_table(ui),
            Tab::Best => self.best_results(ui),
            Tab::Price => self.price_results(ui),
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
            ui.separator();
            ui.label(format!(
                "server: {}   character: {}   location: {} {}",
                self.session.server,
                self.session.character.as_deref().unwrap_or("-"),
                self.session.location.as_deref().unwrap_or("-"),
                if self.session.valid_location {
                    "(market)"
                } else {
                    "(no market)"
                }
            ));
            ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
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
            CloudTone::Ok => egui::Color32::LIGHT_GREEN,
            CloudTone::Warn => egui::Color32::from_rgb(0xE0, 0xC0, 0x40),
            CloudTone::Error => egui::Color32::LIGHT_RED,
        };
        ui.colored_label(color, text);
        if let Some(error) = self.config_error.as_deref() {
            ui.colored_label(egui::Color32::LIGHT_RED, error);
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
                let running = self.capture.is_running();
                let (text, fill) = if running {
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
                    if running {
                        self.capture.stop();
                    } else {
                        let override_location = (!self.location_override.trim().is_empty())
                            .then(|| self.location_override.trim().to_string());
                        self.capture.set_location_override(override_location);
                        self.capture.start();
                    }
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
                            "{state}  ·  {device}  ·  packets {datagrams}  ·  frames {}  ·  failed {}  ·  encrypted {}  ·  market updates {observations}",
                            status.frames(),
                            status.failed(),
                            status.encrypted_frames()
                        ),
                    );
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
                    } else if observations > 0 {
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
                self.best.local_version = Some(built.local_version);
                self.best.board = Some(built.board);
                self.best.error = None;
                let current = format!(
                    "{}|{}|{}|{}|{}|{}",
                    self.best.item.trim(),
                    self.best.quality,
                    self.best.enchant_level(),
                    self.best.server.numeric(),
                    self.best.cities.trim(),
                    self.best.local_only,
                );
                if built.item != self.best.item.trim() || current != self.best.signature {
                    self.best.needs_refresh = true;
                }
            }
            Err(error) => self.best.error = Some(error),
        }
    }

    fn start_best_fetch(&mut self, ctx: egui::Context) {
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
        let query = BoardQuery {
            server: self.best.server,
            item_type_id: self.best.item.trim().to_string(),
            quality_level: self.best.quality,
            enchantment_level: self.best.enchant_level(),
            cities,
            source: if self.best.local_only {
                PriceSource::Local
            } else {
                PriceSource::Auto
            },
            endpoint: None,
            max_age: Duration::from_secs(600),
            max_local_age: albion_rust_market::DEFAULT_MAX_LOCAL_AGE,
            no_cache: false,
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
                    build_board_with_store(&store, &query, now).map_err(|error| error.to_string())
                })
                .map(|built| BestResult {
                    board: built.board,
                    warning: built.warning,
                    item,
                    local_version,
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
        if ui
            .checkbox(
                &mut self.best.local_only,
                "Local captures only (ignore AODP)",
            )
            .changed()
        {
            self.best.needs_refresh = true;
        }
        ui.add_space(4.0);
        if ui
            .checkbox(&mut self.best.live, "Live (auto-refresh from capture)")
            .changed()
            && self.best.live
        {
            self.best.needs_refresh = true;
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

        let can_fetch = !self.best.loading && !self.best.item.trim().is_empty();
        let label = if self.best.loading {
            "Fetching..."
        } else {
            "Fetch"
        };
        if ui
            .add_enabled(can_fetch, egui::Button::new(label))
            .clicked()
        {
            self.start_best_fetch(ui.ctx().clone());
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
                "reads AODP + local store; live mode re-reads local captures as they arrive",
            )
            .weak(),
        );
    }

    fn best_results(&mut self, ui: &mut egui::Ui) {
        if self.best.loading {
            ui.horizontal(|ui| {
                ui.spinner();
                ui.label("fetching from AODP + local store...");
            });
        }
        if self.best.live && self.best.local_version != self.data_version.0 {
            ui.label(
                egui::RichText::new("local capture changed since this board was built")
                    .color(egui::Color32::from_rgb(0xE0, 0xC0, 0x40)),
            );
        }
        if self.best.board.is_none() {
            if !self.best.loading {
                ui.label("no data yet; set an item and press Fetch");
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
        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                let share = self.best.share_text();
                ui.add(egui::Label::new(egui::RichText::new(&share).monospace()).selectable(true));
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
                |(city, price)| format!("{city} {}", silver_text(*price)),
            );
            let buy = view.best_buy.as_ref().map_or_else(
                || "-".to_string(),
                |(city, price)| format!("{city} {}", silver_text(*price)),
            );
            ui.label(
                egui::RichText::new(format!(
                    "  sell {sell} \u{00b7} buy {buy} \u{00b7} {}",
                    favorite_label(&favorite)
                ))
                .weak(),
            );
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
        ui.separator();

        let rows = self.sorted_price_rows();
        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                egui::Grid::new("price_rows")
                    .striped(true)
                    .num_columns(9)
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
            .clone()
            .unwrap_or_else(|| "All".to_string());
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
                for location in &self.locations {
                    let is_selected = self.location_filter.as_deref() == Some(location.as_str());
                    if ui
                        .selectable_label(is_selected, location.as_str())
                        .clicked()
                    {
                        self.location_filter = Some(location.clone());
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
        ui.label(format!(
            "location: {}",
            self.session.location.as_deref().unwrap_or("-")
        ));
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
            ui.add_space(4.0);
            ui.label("Location override");
            if ui
                .add(
                    egui::TextEdit::singleline(&mut self.location_override)
                        .hint_text("e.g. 4002 (Fort Sterling)"),
                )
                .changed()
            {
                let value = self.location_override.trim().to_string();
                self.capture
                    .set_location_override((!value.is_empty()).then_some(value));
            }
            ui.label(
                egui::RichText::new(
                    "pins the market city for live capture; applies immediately (no need to restart) and is remembered",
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
            ui.label(egui::RichText::new("(local captures only)").weak());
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
                            ui.label(order.item_type_id.as_str());
                            ui.label(order.location_id.as_str());
                            ui.label(order.quality_level.to_string());
                            ui.label(order.enchantment_level.to_string());
                            ui.label(format_silver(order.unit_price_silver))
                                .on_hover_text(format!("raw: {}", order.unit_price_silver));
                            ui.label(order.amount.to_string());
                            ui.label(order.auction_type.as_str());
                            let (text, color) = age_label(order.observed_at, now);
                            ui.colored_label(color, text);
                            ui.end_row();
                        }
                    });
            });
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

/// Compact duration for an already-elapsed number of seconds (`5s`, `2m`, `3h`, `4d`).
fn short_age(seconds: i64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else if seconds < 86_400 {
        format!("{}h", seconds / 3600)
    } else {
        format!("{}d", seconds / 86_400)
    }
}

/// Amber used for "running but no data yet" states.
fn waiting_color() -> egui::Color32 {
    egui::Color32::from_rgb(0xE0, 0xC0, 0x40)
}

/// Human-readable age plus a freshness color for an `observed_at` timestamp.
fn age_label(observed_at: i64, now: i64) -> (String, egui::Color32) {
    let seconds = (now - observed_at).max(0) / 1000;
    let text = short_age(seconds);
    let color = if seconds < 60 {
        egui::Color32::LIGHT_GREEN
    } else if seconds < 3600 {
        waiting_color()
    } else {
        egui::Color32::GRAY
    };
    (text, color)
}

#[cfg(test)]
mod tests {
    use super::*;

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
                active_tab: Tab::Price,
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
}
