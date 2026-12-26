//! Packet capture sources for Albion Rust.
//!
//! M1 provides device enumeration, BPF filtering, a live pcap source, and an
//! offline pcap replay source. Decoding starts in M2.

pub mod datagram;
pub mod devices;
pub mod error;
pub mod extract;
pub mod live;
pub mod offline;
pub mod supervisor;

pub use datagram::{CaptureStats, CaptureSummary, Datagram};
pub use devices::{
    CaptureDevice, DeviceChange, DeviceMonitor, list_devices, pick_capture_device, resolve_device,
};
pub use error::{CaptureError, Result};
pub use live::{CaptureOptions, LiveSource, LiveSummary, StopFlag};
pub use offline::{OfflineOptions, OfflineReader, OfflineSource, OfflineSummary};
pub use supervisor::{
    Attempt, BACKOFF_SLICE, RestartPolicy, SupervisorStats, supervise, supervise_with_stop,
};

pub type CaptureResult<T> = Result<T, CaptureError>;

pub fn self_check() {}
