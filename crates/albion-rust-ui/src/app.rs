//! egui/eframe desktop shell (feature `ui`).
//!
//! Reads only from the local SQLite store and polls it on an interval, so the
//! view never touches the network and never blocks capture.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use albion_rust_core::clock::unix_millis;
use albion_rust_store::{Store, StoredOrder};
use albion_rust_upload::{Queue, QueueDiagnostics};
use eframe::egui;

/// Maximum rows fetched per poll.
const SNAPSHOT_LIMIT: i64 = 1000;

/// Options for launching the desktop shell.
#[derive(Debug, Clone)]
pub struct UiOptions {
    /// SQLite database to read (observations + upload queue).
    pub db_path: PathBuf,
    /// How often to re-query the store.
    pub poll_interval: Duration,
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
        Box::new(move |_cc| Ok(Box::new(App::new(options)))),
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

#[derive(Debug)]
struct App {
    store: Option<Store>,
    queue: Option<Queue>,
    db_path: PathBuf,
    poll_interval: Duration,
    last_poll: Instant,
    dirty: bool,
    item_query: String,
    location_filter: Option<String>,
    orders: Vec<StoredOrder>,
    locations: Vec<String>,
    session: Session,
    counts: Counts,
    gold_latest: Option<i64>,
    queue_diag: Option<QueueDiagnostics>,
    error: Option<String>,
}

impl App {
    fn new(options: UiOptions) -> Self {
        let mut app = Self {
            store: Store::open(&options.db_path).ok(),
            queue: Queue::open(&options.db_path).ok(),
            db_path: options.db_path,
            poll_interval: options.poll_interval,
            last_poll: Instant::now() - options.poll_interval,
            dirty: false,
            item_query: String::new(),
            location_filter: None,
            orders: Vec::new(),
            locations: Vec::new(),
            session: Session::default(),
            counts: Counts::default(),
            gold_latest: None,
            queue_diag: None,
            error: None,
        };
        app.refresh();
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
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        if self.dirty || self.last_poll.elapsed() >= self.poll_interval {
            self.dirty = false;
            self.refresh();
        }
        ui.ctx().request_repaint_after(self.poll_interval);

        egui::Panel::top("header").show(ui, |ui| self.header(ui));
        egui::Panel::left("side")
            .resizable(false)
            .default_size(250.0)
            .show(ui, |ui| self.side_panel(ui));
        egui::CentralPanel::default().show(ui, |ui| self.snapshot_table(ui));
    }
}

impl App {
    fn header(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("Albion Rust");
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
            });
        });
        if let Some(error) = self.error.as_deref() {
            ui.colored_label(egui::Color32::LIGHT_RED, error);
        }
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

/// Human-readable age plus a freshness color for an `observed_at` timestamp.
fn age_label(observed_at: i64, now: i64) -> (String, egui::Color32) {
    let seconds = (now - observed_at).max(0) / 1000;
    let text = if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else if seconds < 86_400 {
        format!("{}h", seconds / 3600)
    } else {
        format!("{}d", seconds / 86_400)
    };
    let color = if seconds < 60 {
        egui::Color32::LIGHT_GREEN
    } else if seconds < 3600 {
        egui::Color32::from_rgb(0xE0, 0xC0, 0x40)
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
