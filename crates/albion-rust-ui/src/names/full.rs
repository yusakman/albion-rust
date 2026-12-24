//! Human-readable item name resolver for the desktop view.
//!
//! Names come from Albion's public gameinfo endpoint
//! (`gameinfo.albiononline.com/api/gameinfo/items/{id}/data`), taking the
//! `EN-US` entry of `localizedNames`. The id -> name map is cached as JSON under
//! the app data dir, so names resolve offline after the first lookup. Fetches
//! run on the shared media worker (see [`crate::media`]) and never block the
//! UI; until a name is known the raw item id is shown. Off by default
//! (`[ui] names = false`) so a lightweight build makes no lookups.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use albion_rust_core::config::UiConfig;

use crate::media::MediaResult;
use crate::media::{MediaSender, shared_client};

pub struct NameCache {
    enabled: bool,
    fresh: bool,
    names: HashMap<String, String>,
    pending: HashSet<String>,
    failed: HashSet<String>,
    sender: MediaSender,
    cache_path: Option<PathBuf>,
}

impl std::fmt::Debug for NameCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NameCache")
            .field("enabled", &self.enabled)
            .field("names", &self.names.len())
            .field("pending", &self.pending.len())
            .field("failed", &self.failed.len())
            .field("cache_path", &self.cache_path)
            .finish()
    }
}

impl NameCache {
    pub fn new(config: &UiConfig, sender: MediaSender) -> Self {
        let cache_path = albion_rust_core::paths::data_dir().map(|dir| dir.join("item-names.json"));
        let names = if config.names {
            cache_path
                .as_ref()
                .and_then(|path| std::fs::read_to_string(path).ok())
                .and_then(|json| serde_json::from_str::<HashMap<String, String>>(&json).ok())
                .unwrap_or_default()
        } else {
            HashMap::new()
        };
        Self {
            enabled: config.names,
            fresh: false,
            names,
            pending: HashSet::new(),
            failed: HashSet::new(),
            sender,
            cache_path,
        }
    }

    /// Enable or disable name lookups at runtime (toolbar toggle).
    pub fn set_enabled(&mut self, enabled: bool) {
        if enabled == self.enabled {
            return;
        }
        self.enabled = enabled;
        for id in self.pending.drain() {
            self.sender.forget(&format!("name:{id}"));
        }
        if !enabled {
            self.failed.clear();
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// True while any name lookup is queued or running.
    pub fn is_busy(&self) -> bool {
        !self.pending.is_empty()
    }

    /// Human-readable name for an item id, or the id itself until it resolves.
    /// Schedules a background lookup the first time an unknown id is seen.
    pub fn name(&mut self, item_id: &str) -> String {
        if item_id.is_empty() {
            return String::new();
        }
        if !self.enabled {
            return item_id.to_string();
        }
        if let Some(name) = self.names.get(item_id) {
            return name.clone();
        }
        if !self.pending.contains(item_id) && !self.failed.contains(item_id) {
            self.pending.insert(item_id.to_string());
            let id = item_id.to_string();
            let fetch_id = id.clone();
            self.sender.request(
                format!("name:{id}"),
                Box::new(move || MediaResult::Name {
                    id: fetch_id.clone(),
                    name: fetch_name(&fetch_id),
                }),
            );
        }
        item_id.to_string()
    }

    /// Records any names fetched since the last call; invoke once per frame.
    pub fn poll(&mut self, results: &[MediaResult]) {
        for result in results {
            let MediaResult::Name { id, name } = result else {
                continue;
            };
            if !self.pending.remove(id) {
                continue;
            }
            match name {
                Some(name) => {
                    self.names.insert(id.clone(), name.clone());
                    self.fresh = true;
                }
                None => {
                    self.failed.insert(id.clone());
                }
            }
        }
        if self.fresh {
            self.fresh = false;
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
    let client = shared_client()?;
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
