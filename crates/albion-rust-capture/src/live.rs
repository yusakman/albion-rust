use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::Sender;

use crate::{CaptureError, CaptureResult, Datagram};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CaptureOptions {
    pub snapshot_len: i32,
    pub timeout_ms: i32,
    pub immediate_mode: bool,
    pub promiscuous: bool,
}

impl CaptureOptions {
    pub const DEFAULT_SNAPSHOT_LEN: i32 = 65_535;
    pub const DEFAULT_TIMEOUT_MS: i32 = 1000;
}

impl Default for CaptureOptions {
    fn default() -> Self {
        Self {
            snapshot_len: Self::DEFAULT_SNAPSHOT_LEN,
            timeout_ms: Self::DEFAULT_TIMEOUT_MS,
            immediate_mode: true,
            promiscuous: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveSummary {
    pub stats: crate::CaptureStats,
    pub elapsed: Duration,
}

#[cfg(feature = "live")]
mod flag {
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Debug, Default)]
    pub struct StopFlag {
        flag: AtomicBool,
    }

    impl StopFlag {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn stop(&self) {
            self.flag.store(true, Ordering::SeqCst);
        }

        pub fn is_stopped(&self) -> bool {
            self.flag.load(Ordering::SeqCst)
        }
    }
}

#[cfg(not(feature = "live"))]
mod flag {
    #[derive(Debug, Default)]
    pub struct StopFlag;

    impl StopFlag {
        pub fn new() -> Self {
            Self
        }

        pub fn stop(&self) {}

        pub fn is_stopped(&self) -> bool {
            true
        }
    }
}

pub use flag::StopFlag;

#[cfg(feature = "live")]
mod backend {
    use std::time::Instant;

    use tracing::{debug, warn};

    use super::{CaptureOptions, LiveSummary, Sender, StopFlag};
    use crate::extract::extract_datagram_with_timestamp;
    use crate::{CaptureError, CaptureResult, Datagram};

    #[derive(Debug, Clone)]
    pub struct LiveSource {
        device: String,
        filter: String,
        options: CaptureOptions,
    }

    impl LiveSource {
        pub fn new(device: impl Into<String>, filter: impl Into<String>) -> Self {
            Self {
                device: device.into(),
                filter: filter.into(),
                options: CaptureOptions::default(),
            }
        }

        pub fn with_options(mut self, options: CaptureOptions) -> Self {
            self.options = options;
            self
        }

        pub fn device(&self) -> &str {
            &self.device
        }

        pub fn filter(&self) -> &str {
            &self.filter
        }

        pub fn options(&self) -> CaptureOptions {
            self.options
        }

        /// The device name that will actually be opened (resolves "(auto)").
        pub fn resolved_device(&self) -> CaptureResult<crate::CaptureDevice> {
            crate::devices::resolve_device(Some(&self.device))
        }

        pub fn open(&self) -> CaptureResult<pcap::Capture<pcap::Active>> {
            let resolved = crate::devices::resolve_device(Some(&self.device))?;
            let mut capture = pcap::Capture::from_device(resolved.name.as_str())
                .map_err(CaptureError::Pcap)?
                .promisc(self.options.promiscuous)
                .snaplen(self.options.snapshot_len)
                .timeout(self.options.timeout_ms)
                .immediate_mode(self.options.immediate_mode)
                .open()
                .map_err(CaptureError::Pcap)?;
            if !self.filter.trim().is_empty() {
                capture
                    .filter(&self.filter, true)
                    .map_err(|e| CaptureError::InvalidFilter(format!("{}: {e}", self.filter)))?;
            }
            Ok(capture)
        }

        pub fn run(
            &self,
            sink: &Sender<Datagram>,
            stop: std::sync::Arc<StopFlag>,
            max_datagrams: Option<u64>,
        ) -> CaptureResult<LiveSummary> {
            let started = Instant::now();
            let mut capture = self.open()?;
            let mut stats = crate::CaptureStats::default();
            while !stop.is_stopped() {
                if let Some(max) = max_datagrams {
                    if stats.datagrams >= max {
                        break;
                    }
                }
                match capture.next_packet() {
                    Ok(packet) => {
                        let captured_at = crate::extract::pcap_time_to_system(
                            packet.header.ts.tv_sec as u32,
                            packet.header.ts.tv_usec as u32,
                        );
                        match extract_datagram_with_timestamp(packet.data, captured_at) {
                            Ok(datagram) => {
                                stats.record(&datagram);
                                if sink.send(datagram).is_err() {
                                    break;
                                }
                            }
                            Err(_) => {
                                stats.skipped_non_udp += 1;
                            }
                        }
                    }
                    Err(pcap::Error::TimeoutExpired) => continue,
                    Err(pcap::Error::NoMorePackets) => break,
                    Err(e) => {
                        if stats.datagrams == 0 {
                            return Err(CaptureError::Pcap(e));
                        }
                        warn!(
                            "capture stopped with error after {} datagrams: {e}",
                            stats.datagrams
                        );
                        break;
                    }
                }
            }
            let elapsed = started.elapsed();
            debug!(
                datagrams = stats.datagrams,
                elapsed_ms = elapsed.as_millis(),
                "live capture stopped"
            );
            Ok(LiveSummary { stats, elapsed })
        }
    }
}

#[cfg(not(feature = "live"))]
mod backend {
    use super::{CaptureOptions, LiveSummary, Sender, StopFlag};
    use crate::{CaptureError, CaptureResult, Datagram};

    #[derive(Debug, Clone)]
    pub struct LiveSource {
        device: String,
        filter: String,
        options: CaptureOptions,
    }

    impl LiveSource {
        pub fn new(device: impl Into<String>, filter: impl Into<String>) -> Self {
            Self {
                device: device.into(),
                filter: filter.into(),
                options: CaptureOptions::default(),
            }
        }

        pub fn with_options(mut self, options: CaptureOptions) -> Self {
            self.options = options;
            self
        }

        pub fn device(&self) -> &str {
            &self.device
        }

        pub fn filter(&self) -> &str {
            &self.filter
        }

        pub fn options(&self) -> CaptureOptions {
            self.options
        }

        pub fn run(
            &self,
            _sink: &Sender<Datagram>,
            _stop: std::sync::Arc<StopFlag>,
            _max_datagrams: Option<u64>,
        ) -> CaptureResult<LiveSummary> {
            Err(CaptureError::LiveUnavailable)
        }

        pub fn resolved_device(&self) -> CaptureResult<crate::CaptureDevice> {
            Err(CaptureError::LiveUnavailable)
        }
    }
}

pub use backend::LiveSource;

pub fn run_channel(
    source: &LiveSource,
    sink: &Sender<Datagram>,
    stop: Arc<StopFlag>,
    max_datagrams: Option<u64>,
) -> CaptureResult<LiveSummary> {
    source.run(sink, stop, max_datagrams)
}

pub fn capture_to_channel(
    source: &LiveSource,
    stop: Arc<StopFlag>,
    capacity: usize,
    max_datagrams: Option<u64>,
) -> CaptureResult<(crossbeam_channel::Receiver<Datagram>, LiveSummary)> {
    let (tx, rx) = crossbeam_channel::bounded(capacity);
    let summary = source.run(&tx, stop, max_datagrams)?;
    drop(tx);
    Ok((rx, summary))
}

pub fn _assert_types(_: CaptureError) {}
