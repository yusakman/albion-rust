//! Human-readable item name resolver for the desktop view.
//!
//! Names come from Albion's public gameinfo endpoint
//! (`gameinfo.albiononline.com/api/gameinfo/items/{id}/data`), taking the
//! `EN-US` entry of `localizedNames`. The id -> name map is cached as JSON under
//! the app data dir, so names resolve offline after the first lookup. Fetches
//! happen on a background thread and never block the UI; until a name is known
//! the raw item id is shown.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use eframe::egui;

pub struct NameCache {
    names: HashMap<String, String>,
    pending: HashSet<String>,
    failed: HashSet<String>,
    tx: Sender<(String, Option<String>)>,
    rx: Receiver<(String, Option<String>)>,
    cache_path: Option<PathBuf>,
    dirty: bool,
}

impl std::fmt::Debug for NameCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NameCache")
            .field("names", &self.names.len())
            .field("pending", &self.pending.len())
            .field("failed", &self.failed.len())
            .field("cache_path", &self.cache_path)
            .finish()
    }
}

impl Default for NameCache {
    fn default() -> Self {
        Self::new()
    }
}

impl NameCache {
    pub fn new() -> Self {
        let (tx, rx) = channel();
        let cache_path = albion_rust_core::paths::data_dir().map(|dir| dir.join("item-names.json"));
        let names = cache_path
            .as_ref()
            .and_then(|path| std::fs::read_to_string(path).ok())
            .and_then(|json| serde_json::from_str::<HashMap<String, String>>(&json).ok())
            .unwrap_or_default();
        Self {
            names,
            pending: HashSet::new(),
            failed: HashSet::new(),
            tx,
            rx,
            cache_path,
            dirty: false,
        }
    }

    /// Human-readable name for an item id, or the id itself until it resolves.
    /// Schedules a background lookup the first time an unknown id is seen.
    pub fn name(&mut self, ctx: &egui::Context, item_id: &str) -> String {
        if item_id.is_empty() {
            return String::new();
        }
        if let Some(name) = self.names.get(item_id) {
            return name.clone();
        }
        if !self.pending.contains(item_id) && !self.failed.contains(item_id) {
            self.pending.insert(item_id.to_string());
            let tx = self.tx.clone();
            let ctx = ctx.clone();
            let id = item_id.to_string();
            std::thread::spawn(move || {
                let name = fetch_name(&id);
                let _ = tx.send((id, name));
                ctx.request_repaint();
            });
        }
        item_id.to_string()
    }

    /// Records any names fetched since the last call; invoke once per frame.
    pub fn poll(&mut self, _ctx: &egui::Context) {
        while let Ok((id, name)) = self.rx.try_recv() {
            self.pending.remove(&id);
            match name {
                Some(name) => {
                    self.names.insert(id, name);
                    self.dirty = true;
                }
                None => {
                    self.failed.insert(id);
                }
            }
        }
        if self.dirty {
            self.dirty = false;
            self.save();
        }
    }

    fn save(&self) {
        let Some(path) = self.cache_path.as_ref() else {
            return;
        };
        if let Ok(json) = serde_json::to_string(&self.names) {
            let _ = std::fs::write(path, json);
        }
    }
}

/// Item ids in older captures may carry an `@<enchant>` suffix that the lookup
/// endpoint rejects; the base id is what resolves.
fn base_id(item_id: &str) -> &str {
    item_id.split('@').next().unwrap_or(item_id)
}

fn fetch_name(item_id: &str) -> Option<String> {
    let url = format!(
        "https://gameinfo.albiononline.com/api/gameinfo/items/{}/data",
        base_id(item_id)
    );
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .ok()?;
    let response = client.get(&url).send().ok()?;
    if !response.status().is_success() {
        return None;
    }
    let value: serde_json::Value = response.json().ok()?;
    let name = value
        .get("localizedNames")
        .and_then(|names| names.get("EN-US"))
        .and_then(|name| name.as_str())?;
    (!name.is_empty()).then(|| name.to_string())
}
