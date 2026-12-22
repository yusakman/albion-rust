//! egui/eframe desktop shell (feature `ui`).
//!
//! Reads only from the local SQLite store and polls it on an interval, so the
//! view never touches the network and never blocks capture.

use std::path::PathBuf;
#[cfg(feature = "live")]
use std::sync::Arc;
use std::sync::mpsc::{Receiver, channel};
use std::time::{Duration, Instant};

use albion_rust_core::ServerId;
use albion_rust_core::clock::unix_millis;
use albion_rust_market::{
    Board, BoardQuery, DEFAULT_CITIES, PriceSource, TaxConfig, build_board, format_share,
};
use albion_rust_store::{Store, StoredOrder};
use albion_rust_upload::{Queue, QueueDiagnostics};
use eframe::egui;

#[cfg(feature = "live")]
use crate::capture::{CaptureController, CapturedItem};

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
}

/// Open the desktop window. Blocks until the window is closed.
pub fn run(options: UiOptions) -> eframe::Result {
    let native_options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1120.0, 720.0])
            .with_min_inner_size([760.0, 480.0])
            .with_title("Albion Rust"),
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
    Live,
    Best,
}

type FetchResult = Result<(Board, Option<String>), String>;

#[derive(Debug)]
struct BestPanel {
    item: String,
    quality: i64,
    enchant: i64,
    server: ServerId,
    cities: String,
    premium: bool,
    loading: bool,
    error: Option<String>,
    warning: Option<String>,
    board: Option<Board>,
    share: String,
    receiver: Option<Receiver<FetchResult>>,
    live: bool,
    needs_refresh: bool,
    signature: String,
    last_auto: Option<Instant>,
}

impl BestPanel {
    fn new() -> Self {
        Self {
            item: "T4_SOUL".to_string(),
            quality: 1,
            enchant: 0,
            server: ServerId::Asia,
            cities: String::new(),
            premium: true,
            loading: false,
            error: None,
            warning: None,
            board: None,
            share: String::new(),
            receiver: None,
            live: true,
            needs_refresh: true,
            signature: String::new(),
            last_auto: None,
        }
    }

    fn tax(&self) -> TaxConfig {
        if self.premium {
            TaxConfig::premium()
        } else {
            TaxConfig::free_to_play()
        }
    }
}

#[derive(Debug)]
struct App {
    store: Option<Store>,
    queue: Option<Queue>,
    db_path: PathBuf,
    poll_interval: Duration,
    last_poll: Instant,
    dirty: bool,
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
}

impl App {
    fn new(options: UiOptions, ctx: egui::Context) -> Self {
        #[cfg(feature = "live")]
        let capture =
            CaptureController::new(options.device, options.filter, options.db_path.clone());
        let mut app = Self {
            store: Store::open(&options.db_path).ok(),
            queue: Queue::open(&options.db_path).ok(),
            db_path: options.db_path,
            poll_interval: options.poll_interval,
            last_poll: Instant::now() - options.poll_interval,
            dirty: false,
            active_tab: Tab::Live,
            item_query: String::new(),
            location_filter: None,
            orders: Vec::new(),
            locations: Vec::new(),
            session: Session::default(),
            counts: Counts::default(),
            gold_latest: None,
            queue_diag: None,
            best: BestPanel::new(),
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
        };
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

    /// Re-query the store for the current filters and session/queue summary.
    fn refresh(&mut self) {
        self.last_poll = Instant::now();
        let Some(store) = self.store.as_ref() else {
            self.error = Some(format!(
                "could not open database {}",
                self.db_path.display()
            ));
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

    /// Auto-refresh the Best-price board when live mode is on and either the
    /// query changed or fresh local data arrived. Debounced, and the AODP leg
    /// reuses its cache, so this does not hammer the network.
    fn maybe_auto_best(&mut self) {
        if !self.best.live || self.best.loading || self.best.receiver.is_some() {
            return;
        }
        let signature = format!(
            "{}|{}|{}|{}|{}",
            self.best.item.trim(),
            self.best.quality,
            self.best.enchant,
            self.best.server.numeric(),
            self.best.cities.trim(),
        );
        if signature != self.best.signature {
            self.best.signature = signature;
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
            return;
        }
        self.best.needs_refresh = false;
        self.best.last_auto = Some(Instant::now());
        self.start_best_fetch(self.ctx.clone());
    }
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.poll_best_fetch();
        #[cfg(feature = "live")]
        {
            self.capture.tick();
            let generation = self.capture.status().generation();
            if generation != self.generation {
                self.generation = generation;
                self.dirty = true;
                self.best.needs_refresh = true;
                self.live_item = self.capture.status().last_item();
            }
        }
        self.maybe_auto_best();
        if self.dirty || self.last_poll.elapsed() >= self.poll_interval {
            self.dirty = false;
            self.refresh();
        }
        ui.ctx().request_repaint_after(self.poll_interval);

        egui::Panel::top("header").show(ui, |ui| self.header(ui));
        egui::Panel::top("capture_bar").show(ui, |ui| self.capture_bar(ui));
        egui::Panel::left("side")
            .resizable(false)
            .default_size(250.0)
            .show(ui, |ui| match self.active_tab {
                Tab::Live => self.side_panel(ui),
                Tab::Best => self.best_form(ui),
            });
        egui::CentralPanel::default().show(ui, |ui| match self.active_tab {
            Tab::Live => self.snapshot_table(ui),
            Tab::Best => self.best_results(ui),
        });
    }
}

impl App {
    fn header(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("Albion Rust");
            ui.separator();
            ui.selectable_value(&mut self.active_tab, Tab::Live, "Live");
            ui.selectable_value(&mut self.active_tab, Tab::Best, "Best price");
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
                if self.active_tab == Tab::Live && ui.button("Refresh").clicked() {
                    self.dirty = true;
                }
            });
        });
        if let Some(error) = self.error.as_deref() {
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
                let device = self.capture.device();
                let device = if device.is_empty() { "(auto)" } else { device };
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
            Ok((board, warning)) => {
                let now = unix_millis(std::time::SystemTime::now());
                self.best.share = format_share(&board, self.best.tax(), now);
                self.best.warning = warning;
                self.best.board = Some(board);
                self.best.error = None;
            }
            Err(error) => self.best.error = Some(error),
        }
    }

    fn start_best_fetch(&mut self, ctx: egui::Context) {
        let raw = self.best.cities.trim();
        let cities: Vec<String> = if raw.is_empty() {
            DEFAULT_CITIES
                .iter()
                .map(|city| (*city).to_string())
                .collect()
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
            enchantment_level: self.best.enchant,
            cities,
            source: PriceSource::Auto,
            endpoint: None,
            max_age: Duration::from_secs(600),
            no_cache: false,
            timeout: Duration::from_secs(15),
        };
        let db_path = self.db_path.clone();
        let (tx, rx) = channel();
        self.best.receiver = Some(rx);
        self.best.loading = true;
        self.best.error = None;
        self.best.last_auto = Some(Instant::now());
        std::thread::spawn(move || {
            let now = unix_millis(std::time::SystemTime::now());
            let result = build_board(&db_path, &query, now)
                .map(|built| (built.board, built.warning))
                .map_err(|error| error.to_string());
            let _ = tx.send(result);
            ctx.request_repaint();
        });
    }

    fn best_form(&mut self, ui: &mut egui::Ui) {
        ui.heading("Best price");
        ui.label("Item id (e.g. T4_SOUL)");
        ui.text_edit_singleline(&mut self.best.item);
        ui.add_space(4.0);
        ui.horizontal(|ui| {
            ui.label("Quality");
            ui.add(egui::DragValue::new(&mut self.best.quality).range(1..=5));
            ui.label("Enchant");
            ui.add(egui::DragValue::new(&mut self.best.enchant).range(0..=4));
        });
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
        ui.label("Cities (comma-separated; blank = royals + Brecilien)");
        ui.text_edit_singleline(&mut self.best.cities);
        ui.add_space(4.0);
        ui.checkbox(&mut self.best.premium, "Premium (4% sales tax)");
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
        if !self.best.share.is_empty() && ui.button("Copy for chat").clicked() {
            ui.ctx().copy_text(self.best.share.clone());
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
        if self.best.board.is_none() {
            if !self.best.loading {
                ui.label("no data yet; set an item and press Fetch");
            }
            return;
        }
        ui.horizontal(|ui| {
            ui.label(egui::RichText::new("Best price").strong());
            if !self.best.share.is_empty() && ui.button("Copy for chat").clicked() {
                ui.ctx().copy_text(self.best.share.clone());
            }
        });
        ui.separator();
        egui::ScrollArea::both()
            .auto_shrink([false, false])
            .show(ui, |ui| {
                ui.add(
                    egui::Label::new(egui::RichText::new(&self.best.share).monospace())
                        .selectable(true),
                );
            });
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
            let device = self.capture.device();
            ui.label(format!(
                "device: {}",
                if device.is_empty() { "(auto)" } else { device }
            ));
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
}
