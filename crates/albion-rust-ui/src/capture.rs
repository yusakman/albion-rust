//! Embedded live-capture controller for the desktop view (features `ui` + `live`).
//!
//! Runs the same pipeline as `dump-packet` — `LiveSource -> PhotonParser ->
//! Dispatcher -> Store` — but in background threads so the egui shell stays
//! responsive. Capture and decoding never touch the async runtime, and the UI
//! keeps reading the store through its own connection (WAL allows the
//! concurrent reader/writer).

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime};

use albion_rust_capture::{
    Attempt, CaptureError, CaptureOptions, Datagram, DeviceMonitor, LiveSource, RestartPolicy,
    StopFlag, list_devices, supervise,
};
use albion_rust_core::clock::unix_millis;
use albion_rust_store::Store;
use crossbeam_channel::RecvTimeoutError;

/// Live counters shared between the capture threads and the UI thread.
#[derive(Debug, Default)]
pub struct CaptureStatus {
    datagrams: AtomicU64,
    frames: AtomicU64,
    encrypted_frames: AtomicU64,
    observations: AtomicU64,
    records: AtomicU64,
    failed: AtomicU64,
}

impl CaptureStatus {
    fn reset(&self) {
        for counter in [
            &self.datagrams,
            &self.frames,
            &self.encrypted_frames,
            &self.observations,
            &self.records,
            &self.failed,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
    }

    #[must_use]
    pub fn datagrams(&self) -> u64 {
        self.datagrams.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn frames(&self) -> u64 {
        self.frames.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn encrypted_frames(&self) -> u64 {
        self.encrypted_frames.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn observations(&self) -> u64 {
        self.observations.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn records(&self) -> u64 {
        self.records.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn failed(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }
}

/// Owns the background capture threads. Start/stop is driven from the UI; the
/// threads write market observations into the same SQLite store the view reads.
#[derive(Debug)]
pub struct CaptureController {
    device: String,
    filter: String,
    db_path: PathBuf,
    status: Arc<CaptureStatus>,
    last_error: Arc<Mutex<Option<String>>>,
    stop: Option<Arc<StopFlag>>,
    producer: Option<JoinHandle<()>>,
    consumer: Option<JoinHandle<()>>,
}

impl CaptureController {
    #[must_use]
    pub fn new(device: impl Into<String>, filter: impl Into<String>, db_path: PathBuf) -> Self {
        Self {
            device: device.into(),
            filter: filter.into(),
            db_path,
            status: Arc::new(CaptureStatus::default()),
            last_error: Arc::new(Mutex::new(None)),
            stop: None,
            producer: None,
            consumer: None,
        }
    }

    #[must_use]
    pub fn is_running(&self) -> bool {
        self.stop.is_some()
    }

    #[must_use]
    pub fn status(&self) -> &CaptureStatus {
        &self.status
    }

    #[must_use]
    pub fn last_error(&self) -> Option<String> {
        self.last_error
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    #[must_use]
    pub fn device(&self) -> &str {
        &self.device
    }

    /// Launch capture (+ decode) threads. No-op if already running.
    pub fn start(&mut self) {
        if self.stop.is_some() {
            return;
        }
        self.status.reset();
        *self
            .last_error
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = None;

        let stop = Arc::new(StopFlag::new());
        let (tx, rx) = crossbeam_channel::bounded::<Datagram>(4096);
        let source = LiveSource::new(self.device.clone(), self.filter.clone())
            .with_options(CaptureOptions::default());

        let producer = {
            let source = source.clone();
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let policy = RestartPolicy::default();
                let mut monitor = DeviceMonitor::new(Some(source.device().to_string()));
                supervise(
                    &policy,
                    || stop.is_stopped(),
                    |_| {
                        if let Ok(devices) = list_devices() {
                            let _ = monitor.observe(&devices);
                        }
                        match source.run(&tx, Arc::clone(&stop), None) {
                            Ok(_) if stop.is_stopped() => Attempt::Done,
                            Ok(_) => Attempt::Restart,
                            Err(CaptureError::LiveUnavailable) => Attempt::Done,
                            Err(_) => Attempt::Restart,
                        }
                    },
                    std::thread::sleep,
                );
            })
        };

        let consumer = {
            let stop = Arc::clone(&stop);
            let db_path = self.db_path.clone();
            let status = Arc::clone(&self.status);
            let last_error = Arc::clone(&self.last_error);
            std::thread::spawn(move || {
                consume(rx, stop, db_path, status, last_error);
            })
        };

        self.stop = Some(stop);
        self.producer = Some(producer);
        self.consumer = Some(consumer);
    }

    /// Signal the capture threads to stop. Their handles are reaped by [`tick`].
    pub fn stop(&mut self) {
        if let Some(stop) = self.stop.as_ref() {
            stop.stop();
        }
    }

    /// Reap finished threads; call once per UI frame.
    pub fn tick(&mut self) {
        let producer_done = self.producer.as_ref().is_some_and(JoinHandle::is_finished);
        let consumer_done = self.consumer.as_ref().is_some_and(JoinHandle::is_finished);
        if self.stop.is_some() && producer_done && consumer_done {
            if let Some(handle) = self.producer.take() {
                let _ = handle.join();
            }
            if let Some(handle) = self.consumer.take() {
                let _ = handle.join();
            }
            self.stop = None;
        }
    }
}

fn consume(
    rx: crossbeam_channel::Receiver<Datagram>,
    stop: Arc<StopFlag>,
    db_path: PathBuf,
    status: Arc<CaptureStatus>,
    last_error: Arc<Mutex<Option<String>>>,
) {
    let mut parser = albion_rust_photon::PhotonParser::new();
    let mut dispatcher = albion_rust_albion::Dispatcher::new();
    let mut store = match Store::open(&db_path) {
        Ok(store) => Some(store),
        Err(error) => {
            *last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(format!(
                "could not open database {}: {error}",
                db_path.display()
            ));
            None
        }
    };
    let mut last_meta = Instant::now();

    loop {
        match rx.recv_timeout(Duration::from_millis(250)) {
            Ok(datagram) => {
                status.datagrams.fetch_add(1, Ordering::Relaxed);
                let report = match parser.receive_packet(&datagram.payload) {
                    Ok(report) => report,
                    Err(_) => {
                        status.failed.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                };
                status
                    .encrypted_frames
                    .fetch_add(report.encrypted_frames as u64, Ordering::Relaxed);
                for message in report.messages {
                    status.frames.fetch_add(1, Ordering::Relaxed);
                    let produced = dispatcher.handle(&message);
                    if produced.is_empty() {
                        continue;
                    }
                    status
                        .observations
                        .fetch_add(produced.len() as u64, Ordering::Relaxed);
                    if let Some(store) = store.as_mut() {
                        let observed_at = unix_millis(SystemTime::now());
                        if let Ok(stored) = store.insert_observations(&produced, observed_at) {
                            status.records.fetch_add(stored as u64, Ordering::Relaxed);
                        }
                    }
                }
                if last_meta.elapsed() >= Duration::from_secs(1) {
                    persist_session(&store, &dispatcher);
                    last_meta = Instant::now();
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                if stop.is_stopped() {
                    break;
                }
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }

    persist_session(&store, &dispatcher);
}

fn persist_session(store: &Option<Store>, dispatcher: &albion_rust_albion::Dispatcher) {
    if let Some(store) = store.as_ref() {
        let state = dispatcher.state();
        let _ = store.set_session_meta(state.server_id, &state.character_name, &state.location_id);
    }
}
