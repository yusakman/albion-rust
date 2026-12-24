//! Item icons, selected at compile time.
//!
//! Full build (`media`): fetches, decodes, and caches textures. Lightweight
//! build (`desktop-lite`): a no-op cache that draws nothing.

#[cfg(feature = "media")]
mod full;
#[cfg(feature = "media")]
pub use full::{IconCache, icon_cell};

#[cfg(not(feature = "media"))]
#[derive(Debug, Default)]
pub struct IconCache;

#[cfg(not(feature = "media"))]
impl IconCache {
    pub fn new(
        _config: &albion_rust_core::config::UiConfig,
        _sender: crate::media::MediaSender,
    ) -> Self {
        Self
    }

    pub fn set_enabled(&mut self, _enabled: bool) {}

    #[must_use]
    pub fn is_enabled(&self) -> bool {
        false
    }

    #[must_use]
    pub fn is_busy(&self) -> bool {
        false
    }

    pub fn texture(
        &mut self,
        _item: &str,
        _quality: i64,
        _enchant: i64,
    ) -> Option<eframe::egui::TextureHandle> {
        None
    }

    pub fn poll(&mut self, _ctx: &eframe::egui::Context, _results: &[crate::media::MediaResult]) {}
}

/// Draws an item icon inside a fixed-size cell, keeping grid alignment even
/// while the texture is still loading or unavailable.
#[cfg(not(feature = "media"))]
pub fn icon_cell(ui: &mut eframe::egui::Ui, _texture: Option<&eframe::egui::TextureHandle>) {
    ui.allocate_ui(eframe::egui::Vec2::splat(26.0), |_| {});
}
