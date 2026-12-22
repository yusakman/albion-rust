//! Local-first desktop view for Albion Rust.
//!
//! The UI reads **only** from the local SQLite store (never the network) and
//! polls it on an interval, so it can never block capture. All the eframe/egui
//! code lives behind the `ui` feature to keep the default workspace build light.

#[cfg(feature = "ui")]
mod app;

#[cfg(feature = "ui")]
pub use app::{UiOptions, run};

/// Marker used by `albion-rust-app`'s `self-check`.
pub fn self_check() {
    let _ = albion_rust_core::ServerId::Asia;
}
