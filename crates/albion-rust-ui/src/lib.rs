//! Local-first desktop view for Albion Rust.
//!
//! The UI reads **only** from the local SQLite store (never the network) and
//! polls it on an interval, so it can never block capture. Item icons are the
//! one exception: they are fetched from Albion's render endpoint on a
//! background thread and cached on disk. All the eframe/egui code lives behind
//! the `ui` feature to keep the default workspace build light.

#[cfg(feature = "ui")]
mod app;

#[cfg(feature = "ui")]
mod cloud;

#[cfg(feature = "ui")]
mod icons;

#[cfg(feature = "ui")]
mod media;

#[cfg(feature = "ui")]
mod names;

#[cfg(all(feature = "ui", feature = "live"))]
mod capture;

#[cfg(feature = "ui")]
pub use app::{UiOptions, run};

#[cfg(all(feature = "ui", feature = "live"))]
pub use capture::{CaptureController, CaptureStatus, CapturedItem};

/// Marker used by `albion-rust-app`'s `self-check`.
pub fn self_check() {
    let _ = albion_rust_core::ServerId::Asia;
}
