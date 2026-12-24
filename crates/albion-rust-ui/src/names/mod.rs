//! Item name resolution, selected at compile time.
//!
//! Full build (`media`): fetches and caches real names. Lightweight build
//! (`desktop-lite`): raw item ids, no network, no cache.

#[cfg(feature = "media")]
mod full;
#[cfg(feature = "media")]
pub use full::NameCache;

#[cfg(not(feature = "media"))]
#[derive(Debug, Default)]
pub struct NameCache;

#[cfg(not(feature = "media"))]
impl NameCache {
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

    pub fn name(&mut self, item_id: &str) -> String {
        item_id.to_string()
    }

    pub fn poll(&mut self, _results: &[crate::media::MediaResult]) {}
}
