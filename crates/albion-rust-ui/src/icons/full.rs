//! Item icon loader for the desktop view.
//!
//! Icons come from Albion's public render endpoint
//! (`render.albiononline.com/v1/item/{id}.png`), the same artwork the game
//! client shows. Fetched PNGs are cached on disk under the app data dir so the
//! view stays offline-friendly after the first hit. Fetches and PNG decoding
//! run on the shared media worker (see [`crate::media`]) and never block the
//! UI. Off by default (`[ui] icons = false`): with icons off no thread, no
//! network, and no texture memory are used.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use albion_rust_core::config::UiConfig;
use eframe::egui;

use crate::media::MediaSender;
use crate::media::shared_client;

/// Rendered size of an item icon in the UI, in points.
const ICON_PX: f32 = 26.0;
/// Source resolution requested from the render service.
const SOURCE_SIZE: u32 = 64;
/// Maximum live textures kept before the oldest are dropped.
const MAX_TEXTURES: usize = 512;

/// Process-wide cache of item icon textures keyed by id/quality/enchant.
pub struct IconCache {
    enabled: bool,
    textures: HashMap<String, egui::TextureHandle>,
    order: Vec<String>,
    in_flight: HashSet<String>,
    failed: HashSet<String>,
    sender: MediaSender,
    cache_dir: Option<PathBuf>,
}

impl std::fmt::Debug for IconCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IconCache")
            .field("enabled", &self.enabled)
            .field("textures", &self.textures.len())
            .field("in_flight", &self.in_flight.len())
            .field("failed", &self.failed.len())
            .field("cache_dir", &self.cache_dir)
            .finish()
    }
}

impl IconCache {
    pub fn new(config: &UiConfig, sender: MediaSender) -> Self {
        let cache_dir = albion_rust_core::paths::data_dir().map(|dir| dir.join("icons"));
        if config.icons
            && let Some(dir) = cache_dir.as_ref()
        {
            let _ = std::fs::create_dir_all(dir);
        }
        Self {
            enabled: config.icons,
            textures: HashMap::new(),
            order: Vec::new(),
            in_flight: HashSet::new(),
            failed: HashSet::new(),
            sender,
            cache_dir,
        }
    }

    /// Enable or disable icon fetching at runtime (toolbar toggle).
    /// Disabling drops loaded textures and forgets pending/failed keys.
    pub fn set_enabled(&mut self, enabled: bool) {
        if enabled == self.enabled {
            return;
        }
        self.enabled = enabled;
        for key in self.in_flight.drain() {
            self.sender.forget(&format!("icon:{key}"));
        }
        self.textures.clear();
        self.order.clear();
        self.failed.clear();
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// True while any icon fetch is queued or running.
    pub fn is_busy(&self) -> bool {
        !self.in_flight.is_empty()
    }

    fn key(item: &str, quality: i64, enchant: i64) -> String {
        format!("{item}|{quality}|{enchant}")
    }

    /// Returns the icon texture if it is loaded, otherwise schedules a
    /// background fetch and returns `None` for this frame.
    pub fn texture(
        &mut self,
        item: &str,
        quality: i64,
        enchant: i64,
    ) -> Option<egui::TextureHandle> {
        if !self.enabled || item.is_empty() {
            return None;
        }
        let key = Self::key(item, quality, enchant);
        if let Some(texture) = self.textures.get(&key).cloned() {
            self.touch(&key);
            return Some(texture);
        }
        if self.in_flight.contains(&key) || self.failed.contains(&key) {
            return None;
        }
        self.in_flight.insert(key.clone());
        let cache_dir = self.cache_dir.clone();
        let fetch_key = key.clone();
        let fetch_item = item.to_string();
        self.sender.request(
            format!("icon:{key}"),
            Box::new(move || crate::media::MediaResult::Icon {
                key: fetch_key,
                image: load_bytes(cache_dir.as_ref(), &fetch_item, quality, enchant)
                    .and_then(|bytes| decode(&bytes)),
            }),
        );
        None
    }

    fn touch(&mut self, key: &str) {
        if let Some(index) = self.order.iter().position(|candidate| candidate == key) {
            if index + 1 != self.order.len() {
                let key = self.order.remove(index);
                self.order.push(key);
            }
            return;
        }
        self.order.push(key.to_string());
        while self.order.len() > MAX_TEXTURES {
            let evicted = self.order.remove(0);
            self.textures.remove(&evicted);
        }
    }

    /// Applies icons fetched since the last call; invoke once per frame.
    pub fn poll(&mut self, ctx: &egui::Context, results: &[crate::media::MediaResult]) {
        for result in results {
            let crate::media::MediaResult::Icon { key, image } = result else {
                continue;
            };
            if !self.in_flight.remove(key) {
                continue;
            }
            match image {
                Some(image) => {
                    let texture =
                        ctx.load_texture(key.clone(), image.clone(), egui::TextureOptions::LINEAR);
                    self.textures.insert(key.clone(), texture);
                    self.touch(key);
                }
                None => {
                    self.failed.insert(key.clone());
                }
            }
        }
    }
}

fn file_name(item: &str, quality: i64, enchant: i64) -> String {
    let safe: String = item
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("{safe}_{quality}_{enchant}.png")
}

fn load_bytes(
    cache_dir: Option<&PathBuf>,
    item: &str,
    quality: i64,
    enchant: i64,
) -> Option<Vec<u8>> {
    let file = file_name(item, quality, enchant);
    let path = cache_dir.map(|dir| dir.join(file));
    if let Some(path) = path.as_ref()
        && let Ok(bytes) = std::fs::read(path)
        && !bytes.is_empty()
    {
        return Some(bytes);
    }
    let url = format!(
        "https://render.albiononline.com/v1/item/{item}.png?size={SOURCE_SIZE}&quality={quality}&enchantment={enchant}"
    );
    let client = shared_client()?;
    let response = client.get(&url).send().ok()?;
    if !response.status().is_success() {
        return None;
    }
    let bytes = response.bytes().ok()?.to_vec();
    if bytes.is_empty() {
        return None;
    }
    if let Some(path) = path {
        let _ = std::fs::write(path, &bytes);
    }
    Some(bytes)
}

fn decode(bytes: &[u8]) -> Option<egui::ColorImage> {
    let image = image::load_from_memory(bytes).ok()?.to_rgba8();
    let size = [image.width() as usize, image.height() as usize];
    Some(egui::ColorImage::from_rgba_unmultiplied(
        size,
        image.as_raw(),
    ))
}

/// Draws an item icon inside a fixed-size cell, keeping grid alignment even
/// while the texture is still loading or unavailable.
pub fn icon_cell(ui: &mut egui::Ui, texture: Option<&egui::TextureHandle>) {
    ui.allocate_ui(egui::Vec2::splat(ICON_PX), |ui| {
        if let Some(texture) = texture {
            ui.add(egui::Image::from_texture(egui::load::SizedTexture::new(
                texture.id(),
                egui::Vec2::splat(ICON_PX),
            )));
        }
    });
}
