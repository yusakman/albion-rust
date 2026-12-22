//! Item icon loader for the desktop view.
//!
//! Icons come from Albion's public render endpoint
//! (`render.albiononline.com/v1/item/{id}.png`), the same artwork the game
//! client shows. Fetched PNGs are cached on disk under the app data dir so the
//! view stays offline-friendly after the first hit. Fetches happen on a
//! background thread and never block the UI.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::time::Duration;

use eframe::egui;

/// Rendered size of an item icon in the UI, in points.
const ICON_PX: f32 = 26.0;
/// Source resolution requested from the render service.
const SOURCE_SIZE: u32 = 64;

/// Process-wide cache of item icon textures keyed by id/quality/enchant.
pub struct IconCache {
    textures: HashMap<String, egui::TextureHandle>,
    in_flight: HashSet<String>,
    failed: HashSet<String>,
    tx: Sender<(String, Option<Vec<u8>>)>,
    rx: Receiver<(String, Option<Vec<u8>>)>,
    cache_dir: Option<PathBuf>,
}

impl std::fmt::Debug for IconCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IconCache")
            .field("textures", &self.textures.len())
            .field("in_flight", &self.in_flight.len())
            .field("failed", &self.failed.len())
            .field("cache_dir", &self.cache_dir)
            .finish()
    }
}

impl Default for IconCache {
    fn default() -> Self {
        Self::new()
    }
}

impl IconCache {
    pub fn new() -> Self {
        let (tx, rx) = channel();
        let cache_dir = albion_rust_core::paths::data_dir().map(|dir| dir.join("icons"));
        if let Some(dir) = cache_dir.as_ref() {
            let _ = std::fs::create_dir_all(dir);
        }
        Self {
            textures: HashMap::new(),
            in_flight: HashSet::new(),
            failed: HashSet::new(),
            tx,
            rx,
            cache_dir,
        }
    }

    fn key(item: &str, quality: i64, enchant: i64) -> String {
        format!("{item}|{quality}|{enchant}")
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

    /// Returns the icon texture if it is loaded, otherwise schedules a
    /// background fetch and returns `None` for this frame.
    pub fn texture(
        &mut self,
        ctx: &egui::Context,
        item: &str,
        quality: i64,
        enchant: i64,
    ) -> Option<egui::TextureHandle> {
        if item.is_empty() {
            return None;
        }
        let key = Self::key(item, quality, enchant);
        if let Some(texture) = self.textures.get(&key) {
            return Some(texture.clone());
        }
        if self.in_flight.contains(&key) || self.failed.contains(&key) {
            return None;
        }
        self.in_flight.insert(key.clone());
        let tx = self.tx.clone();
        let ctx = ctx.clone();
        let cache_dir = self.cache_dir.clone();
        let item = item.to_string();
        let file = Self::file_name(&item, quality, enchant);
        std::thread::spawn(move || {
            let bytes = load_bytes(cache_dir.as_ref(), &file, &item, quality, enchant);
            let _ = tx.send((key, bytes));
            ctx.request_repaint();
        });
        None
    }

    /// Decodes any icons fetched since the last call; invoke once per frame.
    pub fn poll(&mut self, ctx: &egui::Context) {
        while let Ok((key, bytes)) = self.rx.try_recv() {
            self.in_flight.remove(&key);
            match bytes.and_then(|bytes| decode(&bytes)) {
                Some(image) => {
                    let texture =
                        ctx.load_texture(key.clone(), image, egui::TextureOptions::LINEAR);
                    self.textures.insert(key, texture);
                }
                None => {
                    self.failed.insert(key);
                }
            }
        }
    }
}

fn load_bytes(
    cache_dir: Option<&PathBuf>,
    file: &str,
    item: &str,
    quality: i64,
    enchant: i64,
) -> Option<Vec<u8>> {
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
    let client = reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .ok()?;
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
