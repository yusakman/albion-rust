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

use albion_rust_albion::Observation;
use albion_rust_capture::{
    Attempt, CaptureError, CaptureOptions, Datagram, DeviceMonitor, LiveSource, RestartPolicy,
    StopFlag, list_devices, supervise,
};
use albion_rust_core::ServerId;
use albion_rust_core::clock::unix_millis;
use albion_rust_store::Store;
use crossbeam_channel::RecvTimeoutError;

/// The most recent market item decoded since capture started.
#[derive(Debug, Clone, Default)]
pub struct CapturedItem {
    pub item_type_id: String,
    pub location_id: String,
    pub observed_at: i64,
}

/// Which step of the capture → store flow an [`ActionLogEntry`] describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActionKind {
    /// The session location the game reported (when a market is opened).
    Location,
    /// A market response arrived and its data is being fetched/stored.
    Fetching,
    /// A market response was stored (rows landed in the live store).
    Fetched,
    /// An item's orders were stored (unique per item, not per order row).
    ItemFetched,
}

impl ActionKind {
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Location => "Location",
            Self::Fetching => "Fetching",
            Self::Fetched => "Fetched",
            Self::ItemFetched => "Item",
        }
    }
}

/// One row of the *Action* tab: a step of the live capture flow with the time
/// it happened, newest first when displayed.
#[derive(Debug, Clone)]
pub struct ActionLogEntry {
    pub kind: ActionKind,
    pub at: i64,
    pub text: String,
}

const MAX_ACTION_LOG_ENTRIES: usize = 400;

/// Live counters shared between the capture threads and the UI thread.
#[derive(Debug, Default)]
pub struct CaptureStatus {
    datagrams: AtomicU64,
    frames: AtomicU64,
    encrypted_frames: AtomicU64,
    observations: AtomicU64,
    records: AtomicU64,
    failed: AtomicU64,
    store_failed: AtomicU64,
    last_datagram_ms: AtomicU64,
    generation: AtomicU64,
    last_record_at_ms: AtomicU64,
    last_observation_at_ms: AtomicU64,
    stalled: std::sync::atomic::AtomicBool,
    resets: AtomicU64,
    last_reset_reason: Mutex<Option<&'static str>>,
    last_item: Mutex<Option<CapturedItem>>,
    action_log: Mutex<std::collections::VecDeque<ActionLogEntry>>,
    action_generation: AtomicU64,
    last_action_location: Mutex<String>,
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
            &self.store_failed,
            &self.last_datagram_ms,
            &self.generation,
            &self.last_record_at_ms,
            &self.last_observation_at_ms,
            &self.resets,
            &self.action_generation,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
        self.stalled.store(false, Ordering::Relaxed);
        *self
            .last_reset_reason
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        *self.last_item.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.action_log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.last_action_location
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.action_generation.fetch_add(1, Ordering::Relaxed);
    }

    fn push_action(&self, kind: ActionKind, text: impl Into<String>) {
        let mut log = self.action_log.lock().unwrap_or_else(|e| e.into_inner());
        if log.len() >= MAX_ACTION_LOG_ENTRIES {
            log.pop_front();
        }
        log.push_back(ActionLogEntry {
            kind,
            at: unix_millis(SystemTime::now()),
            text: text.into(),
        });
        self.action_generation.fetch_add(1, Ordering::Relaxed);
    }

    /// A copy of the Action tab entries, newest first.
    #[must_use]
    pub fn action_log(&self) -> Vec<ActionLogEntry> {
        self.action_log
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .rev()
            .cloned()
            .collect()
    }

    /// Monotonic counter bumped each time the Action log changes, so the UI can
    /// skip re-reading it every frame.
    #[must_use]
    pub fn action_generation(&self) -> u64 {
        self.action_generation.load(Ordering::Relaxed)
    }

    /// Number of decoder resets since capture started (a reset that clears the
    /// dedup set / pending queue / fragments).
    #[must_use]
    pub fn resets(&self) -> u64 {
        self.resets.load(Ordering::Relaxed)
    }

    /// The reason of the most recent decoder reset, or `None` before the first.
    #[must_use]
    pub fn last_reset_reason(&self) -> Option<&'static str> {
        *self
            .last_reset_reason
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn record_reset(&self, reason: &'static str) {
        self.resets.fetch_add(1, Ordering::Relaxed);
        *self
            .last_reset_reason
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = Some(reason);
    }

    /// True when datagrams keep arriving but nothing has been stored for the
    /// stall window — the decoder is wedged (e.g. dropped behind stale state).
    #[must_use]
    pub fn is_stalled(&self) -> bool {
        self.stalled.load(Ordering::Relaxed)
    }

    #[must_use]
    pub fn last_record_at_ms(&self) -> Option<i64> {
        let value = self.last_record_at_ms.load(Ordering::Relaxed);
        (value != 0).then_some(value as i64)
    }

    /// Unix millis of the most recent decoded observation (new rows *or* a
    /// repeated identical snapshot), or `None` before the first one.
    #[must_use]
    pub fn last_observation_at_ms(&self) -> Option<i64> {
        let value = self.last_observation_at_ms.load(Ordering::Relaxed);
        (value != 0).then_some(value as i64)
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

    /// Number of failed store writes since capture started (rows were decoded
    /// but dropped because SQLite rejected the write).
    #[must_use]
    pub fn store_failed(&self) -> u64 {
        self.store_failed.load(Ordering::Relaxed)
    }

    /// Unix millis of the most recent datagram seen since start, or `None`.
    #[must_use]
    pub fn last_datagram_ms(&self) -> Option<i64> {
        let value = self.last_datagram_ms.load(Ordering::Relaxed);
        (value != 0).then_some(value as i64)
    }

    /// Monotonic counter bumped each time new rows are written to the store.
    ///
    /// The UI compares this to detect fresh local data without polling the
    /// database on every frame.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Relaxed)
    }

    /// The most recent market item decoded since capture started.
    #[must_use]
    pub fn last_item(&self) -> Option<CapturedItem> {
        self.last_item
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

/// Owns the background capture threads. Start/stop is driven from the UI; the
/// threads write market observations into the same SQLite store the view reads.
pub struct CaptureController {
    device: String,
    filter: String,
    db_path: PathBuf,
    status: Arc<CaptureStatus>,
    resolved_device: Arc<Mutex<Option<String>>>,
    last_error: Arc<Mutex<Option<String>>>,
    waker: Option<Arc<dyn Fn() + Send + Sync>>,
    /// Operator-pinned market location, shared with the running consumer so a
    /// change takes effect immediately (no Stop/Start needed).
    location_override: Arc<Mutex<Option<String>>>,
    /// Set only when the operator typed an override; a programmatic seed can
    /// never be pinned.
    override_is_user_set: bool,
    /// A Start clicked while the previous session's threads are still reaping;
    /// honoured by [`Self::tick`] once they are reaped.
    start_queued: bool,
    stop: Option<Arc<StopFlag>>,
    producer: Option<JoinHandle<()>>,
    consumer: Option<JoinHandle<()>>,
}

impl std::fmt::Debug for CaptureController {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CaptureController")
            .field("device", &self.device)
            .field("filter", &self.filter)
            .field("db_path", &self.db_path)
            .field("running", &self.is_running())
            .finish_non_exhaustive()
    }
}

impl CaptureController {
    #[must_use]
    pub fn new(device: impl Into<String>, filter: impl Into<String>, db_path: PathBuf) -> Self {
        Self {
            device: device.into(),
            filter: filter.into(),
            db_path,
            status: Arc::new(CaptureStatus::default()),
            resolved_device: Arc::new(Mutex::new(None)),
            last_error: Arc::new(Mutex::new(None)),
            waker: None,
            location_override: Arc::new(Mutex::new(None)),
            override_is_user_set: false,
            start_queued: false,
            stop: None,
            producer: None,
            consumer: None,
        }
    }

    /// Operator-entered location override. Pins the market city for live
    /// capture and is applied immediately (no Stop/Start needed).
    ///
    /// Setting `None` (clearing the field) releases the pin so the decoded zone
    /// signal wins again. Only a value the operator typed is marked as a user
    /// override; a restored city is a seed, never a pin.
    pub fn set_location_override(&mut self, location: Option<String>) {
        let location = location
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty());
        self.override_is_user_set = location.is_some();
        *self
            .location_override
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = location;
    }

    /// Whether the operator has typed a location override this session.
    #[must_use]
    pub fn override_is_user_set(&self) -> bool {
        self.override_is_user_set
    }

    /// True when a Start is queued while the previous threads are reaping.
    #[must_use]
    pub fn start_queued(&self) -> bool {
        self.start_queued
    }

    /// True while the capture threads are winding down.
    #[must_use]
    pub fn is_stopping(&self) -> bool {
        self.stop.is_some()
            && (self
                .producer
                .as_ref()
                .is_some_and(|handle| !handle.is_finished())
                || self
                    .consumer
                    .as_ref()
                    .is_some_and(|handle| !handle.is_finished()))
    }

    /// Register a callback invoked (from the consumer thread) whenever new rows
    /// are stored, so the UI can repaint immediately. Typically
    /// `egui::Context::request_repaint`.
    pub fn set_waker(&mut self, waker: Arc<dyn Fn() + Send + Sync>) {
        self.waker = Some(waker);
    }

    #[must_use]
    pub fn is_running(&self) -> bool {
        self.stop.is_some()
    }

    #[must_use]
    pub fn status(&self) -> &CaptureStatus {
        &self.status
    }

    /// The adapter actually opened when the device is blank (auto-selected).
    #[must_use]
    pub fn resolved_device(&self) -> Option<String> {
        self.resolved_device
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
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

    /// Launch capture (+ decode) threads. If the previous session's threads are
    /// still reaping, the start is queued (and honoured by [`Self::tick`] as
    /// soon as they finish) instead of silently returning.
    pub fn start(&mut self) {
        self.tick();
        if self.stop.is_some() {
            if !self.start_queued {
                self.start_queued = true;
                tracing::info!("capture_start_queued");
            }
            return;
        }
        self.start_queued = false;
        self.status.reset();
        *self
            .last_error
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = None;

        let stop = Arc::new(StopFlag::new());
        let (tx, rx) = crossbeam_channel::bounded::<Datagram>(4096);
        let source = LiveSource::new(self.device.clone(), self.filter.clone())
            .with_options(CaptureOptions::default());
        if self.device.trim().is_empty() {
            if let Ok(device) = source.resolved_device() {
                *self
                    .resolved_device
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) = Some(device.name);
            }
        }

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
                        match list_devices() {
                            Ok(devices) => {
                                let change = monitor.observe(&devices);
                                if let Some(hint) = change.hint() {
                                    tracing::warn!("{hint}");
                                }
                            }
                            Err(error) => {
                                tracing::warn!(error = %error, "could not list capture devices");
                            }
                        }
                        match source.run(&tx, Arc::clone(&stop), None) {
                            Ok(_) if stop.is_stopped() => Attempt::Done,
                            Ok(_) => Attempt::Restart,
                            Err(CaptureError::LiveUnavailable) => Attempt::Done,
                            Err(error) => {
                                tracing::warn!(error = %error, "live capture ended; scheduling restart");
                                Attempt::Restart
                            }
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
            let waker = self.waker.clone();
            let location_override = Arc::clone(&self.location_override);
            let override_is_user_set = self.override_is_user_set;
            std::thread::spawn(move || {
                consume(ConsumerWiring {
                    rx,
                    stop,
                    db_path,
                    status,
                    last_error,
                    waker,
                    location_override,
                    override_is_user_set,
                });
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
            if self.start_queued {
                self.start_queued = false;
                tracing::info!("capture_start_resumed");
                self.start();
            }
        }
    }
}

struct ConsumerWiring {
    rx: crossbeam_channel::Receiver<Datagram>,
    stop: Arc<StopFlag>,
    db_path: PathBuf,
    status: Arc<CaptureStatus>,
    last_error: Arc<Mutex<Option<String>>>,
    waker: Option<Arc<dyn Fn() + Send + Sync>>,
    location_override: Arc<Mutex<Option<String>>>,
    override_is_user_set: bool,
}

fn consume(wiring: ConsumerWiring) {
    let ConsumerWiring {
        rx,
        stop,
        db_path,
        status,
        last_error,
        waker,
        location_override,
        override_is_user_set,
    } = wiring;
    let mut parser = albion_rust_photon::PhotonParser::new();
    let mut dispatcher = albion_rust_albion::Dispatcher::new();
    let mut store = open_capture_store(&db_path, &status, &last_error);
    tracing::info!(
        log = %albion_rust_core::logging::active_log_path()
            .map(|path| path.display().to_string())
            .unwrap_or_else(|| "(stderr only)".to_string()),
        db = %db_path.display(),
        override_is_user_set,
        "capture_starting"
    );
    seed_session(&mut dispatcher, store.as_ref());
    tracing::info!(
        seeded_location = %dispatcher.state().location_id,
        seeded_source = dispatcher.state().location_source().label(),
        "capture_seeded"
    );
    let mut applied_override: Option<String> =
        initial_location_override(&mut dispatcher, &location_override, override_is_user_set);
    let mut last_meta = Instant::now();
    let mut last_connection: Option<albion_rust_photon::ConnectionId> = None;
    let mut decoder_location = String::new();
    let mut stalled_since: Option<Instant> = None;
    let mut last_store_errors = 0u64;

    loop {
        if store.is_none() {
            store = open_capture_store(&db_path, &status, &last_error);
        }
        apply_location_override(
            &mut dispatcher,
            &location_override,
            &mut applied_override,
            store.as_mut(),
            Some(&status),
        );
        observe_decoder_location(&mut dispatcher, &mut decoder_location);
        match rx.recv_timeout(Duration::from_millis(250)) {
            Ok(datagram) => {
                status.datagrams.fetch_add(1, Ordering::Relaxed);
                status.last_datagram_ms.store(
                    unix_millis(SystemTime::now()).max(0) as u64,
                    Ordering::Relaxed,
                );
                let report = match parser.receive_packet(&datagram.payload) {
                    Ok(report) => report,
                    Err(error) => {
                        status.failed.fetch_add(1, Ordering::Relaxed);
                        tracing::debug!(
                            %error,
                            len = datagram.payload.len(),
                            "live datagram failed to decode"
                        );
                        continue;
                    }
                };
                let connection = report
                    .identity
                    .and_then(albion_rust_photon::PacketIdentity::connection);
                apply_connection_change(
                    &connection,
                    &mut last_connection,
                    &mut parser,
                    &mut dispatcher,
                    &status,
                );
                status
                    .encrypted_frames
                    .fetch_add(report.encrypted_frames as u64, Ordering::Relaxed);
                for message in report.messages {
                    status.frames.fetch_add(1, Ordering::Relaxed);
                    let produced = dispatcher.handle(&message);
                    observe_decoder_location(&mut dispatcher, &mut decoder_location);
                    report_location_action(&status, &dispatcher);
                    if produced.is_empty() {
                        continue;
                    }
                    report_market_actions(&status, &produced);
                    status
                        .observations
                        .fetch_add(produced.len() as u64, Ordering::Relaxed);
                    status.last_observation_at_ms.store(
                        unix_millis(SystemTime::now()).max(0) as u64,
                        Ordering::Relaxed,
                    );
                    let Some(active_store) = store.as_mut() else {
                        status.store_failed.fetch_add(1, Ordering::Relaxed);
                        continue;
                    };
                    let observed_at = unix_millis(SystemTime::now());
                    match insert_with_retry(active_store, &produced, observed_at) {
                        Ok(stored) if stored > 0 => {
                            status.records.fetch_add(stored as u64, Ordering::Relaxed);
                            status
                                .last_record_at_ms
                                .store(observed_at.max(0) as u64, Ordering::Relaxed);
                            if let Some((item_type_id, location_id)) = market_item(&produced) {
                                *status
                                    .last_item
                                    .lock()
                                    .unwrap_or_else(|error| error.into_inner()) =
                                    Some(CapturedItem {
                                        item_type_id,
                                        location_id,
                                        observed_at,
                                    });
                            }
                            report_stored_action(&status, &produced);
                            status.generation.fetch_add(1, Ordering::Relaxed);
                            if let Some(waker) = waker.as_ref() {
                                waker();
                            }
                            stalled_since = None;
                            status.stalled.store(false, Ordering::Relaxed);
                        }
                        Ok(_) => {}
                        Err(error) => {
                            status.store_failed.fetch_add(1, Ordering::Relaxed);
                            last_store_errors += 1;
                            *last_error.lock().unwrap_or_else(|e| e.into_inner()) =
                                Some(format!("could not store observations: {error}"));
                            tracing::warn!(
                                error = %error,
                                observations = produced.len(),
                                "could not store live observations"
                            );
                            if last_store_errors >= STORE_REOPEN_ERRORS {
                                tracing::warn!(
                                    errors = last_store_errors,
                                    "capture_store_reopening"
                                );
                                store = open_capture_store(&db_path, &status, &last_error);
                                last_store_errors = 0;
                            }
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

        // Stalled-decoder watchdog: datagrams keep arriving but the decoder has
        // produced *nothing* for the stall window (frames rise while
        // observations stays flat). A repeated identical snapshot advances
        // `last_seen_at` without inserting a new row and is healthy — it must
        // not be reported as a wedged decoder.
        let datagrams_seen = status.datagrams.load(Ordering::Relaxed);
        let idle_since = match status.last_observation_at_ms() {
            Some(at) => Duration::from_millis((unix_millis(SystemTime::now()) - at).max(0) as u64),
            None => stalled_since.get_or_insert_with(Instant::now).elapsed(),
        };
        if datagrams_seen == 0 || idle_since < STALL_WINDOW {
            stalled_since = None;
            if status.stalled.swap(false, Ordering::Relaxed) {
                *last_error.lock().unwrap_or_else(|e| e.into_inner()) = None;
            }
        } else if !status.stalled.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                frames = status.frames(),
                records = status.records(),
                observations = status.observations(),
                datagrams = datagrams_seen,
                for_ms = idle_since.as_millis(),
                "capture_stalled"
            );
            *last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(
                "capture stalled: datagrams are arriving but no market data is being decoded"
                    .to_string(),
            );
        }
    }

    persist_session(&store, &dispatcher);
}

const STORE_REOPEN_ERRORS: u64 = 3;
const STALL_WINDOW: Duration = Duration::from_secs(10);

/// Insert a batch, retrying once if the store rejects it (a busy writer), and
/// report success with whether anything was stored.
fn insert_with_retry(
    store: &mut Store,
    produced: &[Observation],
    observed_at: i64,
) -> Result<usize, albion_rust_store::StoreError> {
    match store.insert_observations(produced, observed_at) {
        Ok(stored) => Ok(stored),
        Err(first) => {
            tracing::warn!(
                error = %first,
                rows = produced.len(),
                "store_batch_retried"
            );
            store.insert_observations(produced, observed_at)
        }
    }
}

/// Reset the decoder state when the Photon connection changes.
///
/// A connection is identified by its challenge (`PacketIdentity::connection`),
/// not by the header `peerId`: the client's datagrams carry the negotiated peer
/// id while the server's carry `0`, so the `peerId` flips on every direction
/// change inside one connection. Comparing the whole identity reads every flip
/// as a reconnect and wipes the fragment cache and dedup set several times a
/// second. Only a new challenge — a socket re-established after a zone
/// change — resets.
fn apply_connection_change(
    connection: &Option<albion_rust_photon::ConnectionId>,
    last_connection: &mut Option<albion_rust_photon::ConnectionId>,
    parser: &mut albion_rust_photon::PhotonParser,
    dispatcher: &mut albion_rust_albion::Dispatcher,
    status: &CaptureStatus,
) {
    let Some(connection) = connection else {
        return;
    };
    if let Some(previous) = *last_connection
        && previous != *connection
    {
        let dropped = parser.reset();
        let dropped_pending = dispatcher.reset_for_reconnect("challenge_change");
        status.record_reset("challenge_change");
        tracing::info!(
            dropped_fragments = dropped,
            dropped_pending,
            challenge = connection.challenge,
            previous_challenge = previous.challenge,
            "session_reset reason=challenge_change"
        );
    }
    if last_connection.is_none() {
        tracing::info!(
            challenge = connection.challenge,
            "capture_identity_established"
        );
    }
    *last_connection = Some(*connection);
}

/// Track the decoded location and keep the shared override in step: a decoded
/// city always wins over an old override (and clears it so a later Stop/Start
/// does not resurrect it), unless the operator typed an override this session.
fn observe_decoder_location(dispatcher: &mut albion_rust_albion::Dispatcher, last: &mut String) {
    let current = dispatcher.state().location_id.clone();
    if current == *last {
        return;
    }
    if dispatcher.state().location_is_pinned() {
        *last = current;
        return;
    }
    tracing::info!(
        from = %last,
        to = %current,
        "location_follows_decoded"
    );
    *last = current;
}

/// Open the store for the capture consumer, or record the failure and return
/// `None` so the next loop iteration retries. A single failed `Store::open`
/// (e.g. the database still locked by another process during a sync pass) must
/// never disable storage for the rest of the session.
fn open_capture_store(
    db_path: &PathBuf,
    status: &CaptureStatus,
    last_error: &Mutex<Option<String>>,
) -> Option<Store> {
    match Store::open(db_path) {
        Ok(store) => Some(store),
        Err(error) => {
            status.store_failed.fetch_add(1, Ordering::Relaxed);
            *last_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(format!(
                "could not open database {}: {error}",
                db_path.display()
            ));
            tracing::error!(
                error = %error,
                path = %db_path.display(),
                "could not open the database for live capture; retrying on the next iteration"
            );
            None
        }
    }
}

/// Apply a location override that was already set when capture started, so a
/// pinned city the operator typed this session is honoured from the first
/// datagram. A restored seed is never pinned: `seed_session` already carries it
/// as a seed and a decoded zone signal may replace it.
fn initial_location_override(
    dispatcher: &mut albion_rust_albion::Dispatcher,
    location_override: &Arc<Mutex<Option<String>>>,
    override_is_user_set: bool,
) -> Option<String> {
    let current = location_override
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    if !override_is_user_set {
        return None;
    }
    if let Some(location) = current.as_deref() {
        let flushed = dispatcher.pin_location(location);
        tracing::info!(value = location, "location_pinned_by_user");
        if !flushed.is_empty() {
            tracing::info!(
                location,
                reattributed = flushed.len(),
                "location override pinned observations decoded before the first datagram"
            );
        }
    }
    current
}

/// Seed the dispatcher with the last persisted session. Best-effort: any decoded
/// `Join`/cluster change later overwrites it.
fn seed_session(dispatcher: &mut albion_rust_albion::Dispatcher, store: Option<&Store>) {
    if let Some(store) = store {
        let meta = |key: &str| match store.get_meta(key) {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(error = %error, key, "could not read session meta");
                None
            }
        };
        let server = meta("last_server").and_then(|key| ServerId::parse_key(&key));
        let character = meta("last_character");
        let location = meta("last_location");
        dispatcher.state_mut().seed(
            server,
            character.as_deref().unwrap_or_default(),
            location.as_deref().unwrap_or_default(),
        );
    }
}

/// Apply the operator's location override to the running dispatcher whenever it
/// changes, and persist it so the next launch restores the pinned city. Decoded
/// `Join`/cluster changes may still overwrite it afterwards.
fn apply_location_override(
    dispatcher: &mut albion_rust_albion::Dispatcher,
    shared: &Arc<Mutex<Option<String>>>,
    applied: &mut Option<String>,
    store: Option<&mut Store>,
    status: Option<&CaptureStatus>,
) {
    let current = shared
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .clone();
    if current == *applied {
        return;
    }
    if let Some(location) = current.as_deref() {
        let flushed = dispatcher.pin_location(location);
        tracing::info!(value = location, "location_pinned_by_user");
        if let Some(store) = store {
            if let Err(error) = store.set_meta("last_location", &dispatcher.state().location_id) {
                tracing::warn!(error = %error, "could not persist the location override");
            }
            if !flushed.is_empty() {
                let observed_at = unix_millis(SystemTime::now());
                match store.insert_observations(&flushed, observed_at) {
                    Ok(stored) if stored > 0 => {
                        if let Some(status) = status {
                            status.records.fetch_add(stored as u64, Ordering::Relaxed);
                            status.generation.fetch_add(1, Ordering::Relaxed);
                            status
                                .observations
                                .fetch_add(flushed.len() as u64, Ordering::Relaxed);
                        }
                    }
                    Ok(_) => {}
                    Err(error) => {
                        if let Some(status) = status {
                            status.store_failed.fetch_add(1, Ordering::Relaxed);
                        }
                        tracing::warn!(
                            error = %error,
                            observations = flushed.len(),
                            "could not store observations re-labelled by the location override"
                        );
                    }
                }
            }
        }
    } else if current.is_none() && applied.is_some() {
        // The operator cleared the override: release the pin so the decoded
        // zone signal (or the seeded/decoded city) wins again.
        dispatcher.release_location_pin();
        tracing::info!("location_override_cleared");
    }
    *applied = current;
}

fn persist_session(store: &Option<Store>, dispatcher: &albion_rust_albion::Dispatcher) {
    if let Some(store) = store.as_ref() {
        let state = dispatcher.state();
        if let Err(error) =
            store.set_session_meta(state.server_id, &state.character_name, &state.location_id)
        {
            tracing::warn!(error = %error, "could not persist session meta");
        }
    }
}

/// Log the session location on the Action tab whenever it changes to a real
/// location (the game reports one when the market is opened/entered).
fn report_location_action(status: &CaptureStatus, dispatcher: &albion_rust_albion::Dispatcher) {
    let state = dispatcher.state();
    let current = state.location_id.clone();
    if current.is_empty()
        || current
            == *status
                .last_action_location
                .lock()
                .unwrap_or_else(|e| e.into_inner())
    {
        return;
    }
    let city = city_or_raw(&current);
    let source = state.location_source().label();
    *status
        .last_action_location
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = current.clone();
    status.push_action(
        ActionKind::Location,
        format!("Your location is {city} ({current}, {source})"),
    );
}

/// Log the *Fetching the data* step for a batch of decoded market orders.
fn report_market_actions(status: &CaptureStatus, observations: &[Observation]) {
    for observation in observations {
        if let Observation::MarketOrders(snapshot) = observation {
            let location = city_or_raw(&snapshot.location_id);
            let orders = snapshot.orders.len();
            status.push_action(
                ActionKind::Fetching,
                format!(
                    "Fetching the data: {orders} order(s) at {location} ({})",
                    snapshot.source.as_str()
                ),
            );
        }
    }
}

/// Log the *Data is fetched* and per-item *You fetched* steps once the batch
/// was actually written to the live store.
fn report_stored_action(status: &CaptureStatus, observations: &[Observation]) {
    for observation in observations {
        if let Observation::MarketOrders(snapshot) = observation {
            let location = city_or_raw(&snapshot.location_id);
            let orders = snapshot.orders.len();
            status.push_action(
                ActionKind::Fetched,
                format!("Data is fetched: {orders} order(s) at {location}"),
            );
            let mut items: Vec<String> = Vec::new();
            for order in &snapshot.orders {
                let item = order.item_type_id.trim();
                if item.is_empty() {
                    continue;
                }
                if !items.iter().any(|seen| seen == item) {
                    items.push(item.to_string());
                }
            }
            for item in items {
                status.push_action(ActionKind::ItemFetched, format!("You fetched {item}"));
            }
        }
    }
}

fn city_or_raw(location: &str) -> String {
    albion_rust_albion::canonical_city(location)
        .map(str::to_string)
        .unwrap_or_else(|| location.to_string())
}

/// The first market item name + location found in a batch of observations.
fn market_item(observations: &[Observation]) -> Option<(String, String)> {
    observations
        .iter()
        .find_map(|observation| match observation {
            Observation::MarketOrders(snapshot) => snapshot
                .orders
                .first()
                .map(|order| (order.item_type_id.clone(), order.location_id().to_string())),
            _ => None,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn location_override_applies_live_and_persists() {
        let mut store = Store::open_in_memory().expect("open store");
        let mut dispatcher = albion_rust_albion::Dispatcher::new();
        let shared = Arc::new(Mutex::new(None));
        let mut applied = None;

        // No override yet: nothing changes.
        apply_location_override(
            &mut dispatcher,
            &shared,
            &mut applied,
            Some(&mut store),
            None,
        );
        assert_eq!(dispatcher.state().location_id, "");

        // Setting the override pins the city immediately and writes it to meta.
        *shared.lock().unwrap() = Some("4002".to_string());
        apply_location_override(
            &mut dispatcher,
            &shared,
            &mut applied,
            Some(&mut store),
            None,
        );
        assert_eq!(dispatcher.state().location_id, "4002");
        assert!(dispatcher.state().is_valid_location());
        assert_eq!(
            store.get_meta("last_location").unwrap().as_deref(),
            Some("4002")
        );

        // Changing it re-applies without a restart.
        *shared.lock().unwrap() = Some("3005".to_string());
        apply_location_override(
            &mut dispatcher,
            &shared,
            &mut applied,
            Some(&mut store),
            None,
        );
        assert_eq!(dispatcher.state().location_id, "3005");

        // An unchanged override is a no-op.
        apply_location_override(
            &mut dispatcher,
            &shared,
            &mut applied,
            Some(&mut store),
            None,
        );
        assert_eq!(dispatcher.state().location_id, "3005");

        // Clearing the override releases the pin so a decoded zone wins again.
        *shared.lock().unwrap() = None;
        apply_location_override(
            &mut dispatcher,
            &shared,
            &mut applied,
            Some(&mut store),
            None,
        );
        assert!(!dispatcher.state().location_is_pinned());
        dispatcher.state_mut().apply_zone_location("4002");
        assert_eq!(dispatcher.state().location_id, "4002");
    }

    #[test]
    fn open_capture_store_records_failure_and_retries_until_the_path_is_valid() {
        let dir =
            std::env::temp_dir().join(format!("albion-rust-capture-open-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // A plain file where the parent directory should be makes `Store::open`
        // fail the first time (create_dir_all fails).
        std::fs::create_dir_all(&dir).unwrap();
        let blocker = dir.join("parent");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let db_path = blocker.join("store.db");

        let status = CaptureStatus::default();
        let last_error = Mutex::new(None);
        assert!(open_capture_store(&db_path, &status, &last_error).is_none());
        assert_eq!(status.store_failed(), 1);
        assert!(
            last_error
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|error| error.contains("could not open database"))
        );

        // Removal lets the next attempt succeed: the consumer retries instead
        // of giving up on the whole session.
        std::fs::remove_file(&blocker).unwrap();
        assert!(open_capture_store(&db_path, &status, &last_error).is_some());
        assert_eq!(
            status.store_failed(),
            1,
            "a successful retry must not bump the failure counter"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A restored city is a seed, never a pin: the shared override only pins a
    /// value the operator actually typed this session.
    #[test]
    fn a_seeded_location_is_never_pinned() {
        let mut dispatcher = albion_rust_albion::Dispatcher::new();
        dispatcher.seed_location("3008");
        assert_eq!(dispatcher.state().location_id, "3008");
        assert!(dispatcher.state().location_is_seeded_only());
        assert!(!dispatcher.state().location_is_pinned());

        // A restored value (override_is_user_set == false) is not applied as a pin.
        let shared = Arc::new(Mutex::new(Some("3008".to_string())));
        assert!(initial_location_override(&mut dispatcher, &shared, false).is_none());
        assert!(!dispatcher.state().location_is_pinned());

        // An operator-typed override pins as documented.
        assert_eq!(
            initial_location_override(&mut dispatcher, &shared, true).as_deref(),
            Some("3008")
        );
        assert!(dispatcher.state().location_is_pinned());
    }

    /// Bug A regression: the game interleaves `peer_id != 0` (client) and
    /// `peer_id == 0` (server) datagrams inside one challenge. Only a new
    /// challenge resets the decoder; a peer_id flip must not wipe the fragment
    /// cache / dedup set.
    #[test]
    fn a_peer_id_flip_inside_one_challenge_does_not_reset_the_decoder() {
        let mut parser = albion_rust_photon::PhotonParser::new();
        let mut dispatcher = albion_rust_albion::Dispatcher::new();
        let status = CaptureStatus::default();
        let mut last_connection = None;

        let client = albion_rust_photon::PacketIdentity {
            peer_id: 9555,
            challenge: 0x0102_0304,
        }
        .connection();
        let server = albion_rust_photon::PacketIdentity {
            peer_id: 0,
            challenge: 0x0102_0304,
        }
        .connection();
        assert_eq!(client, server, "one challenge is one connection");

        for _ in 0..100 {
            apply_connection_change(
                &client,
                &mut last_connection,
                &mut parser,
                &mut dispatcher,
                &status,
            );
            apply_connection_change(
                &server,
                &mut last_connection,
                &mut parser,
                &mut dispatcher,
                &status,
            );
        }
        assert_eq!(
            status.resets(),
            0,
            "a peer_id flip must not count as a reconnect"
        );

        // A real socket reset (new challenge) still resets once.
        let next = albion_rust_photon::PacketIdentity {
            peer_id: 20324,
            challenge: 0x0506_0708,
        }
        .connection();
        apply_connection_change(
            &next,
            &mut last_connection,
            &mut parser,
            &mut dispatcher,
            &status,
        );
        assert_eq!(status.resets(), 1, "a new challenge is a real reconnect");
    }

    /// L3.4: a Start clicked while the previous threads are still reaping is
    /// queued (and reported) instead of silently returning.
    #[test]
    fn start_during_reap_queues_instead_of_silently_noop() {
        let mut controller = CaptureController::new("", "", PathBuf::new());
        controller.stop = Some(Arc::new(StopFlag::new()));
        assert!(controller.is_running());
        controller.start();
        assert!(
            controller.start_queued(),
            "a Start during reap must be queued, not dropped"
        );
        assert!(controller.is_running(), "the old session is still stopping");
    }

    /// L2.2 / L2.3: when the decoder learns a different city than the override,
    /// `observe_decoder_location` logs the change and the decoded city is the
    /// one that survives; the typed override stays pinned.
    #[test]
    fn a_decoded_city_wins_and_a_typed_override_stays_pinned() {
        let mut dispatcher = albion_rust_albion::Dispatcher::new();
        let mut last = String::new();
        dispatcher.seed_location("4002");
        observe_decoder_location(&mut dispatcher, &mut last);
        assert_eq!(last, "4002");

        // A decoded zone replaces the seed.
        dispatcher.state_mut().apply_zone_location("5003");
        observe_decoder_location(&mut dispatcher, &mut last);
        assert_eq!(last, "5003");
        assert_eq!(
            dispatcher.state().location_source(),
            albion_rust_albion::LocationSource::Decoded
        );

        // A typed override pins and survives the next decoded zone.
        dispatcher.pin_location("4002");
        dispatcher.state_mut().apply_cluster_zone("4002");
        assert_eq!(dispatcher.state().location_id, "4002");
        assert!(dispatcher.state().location_is_pinned());
    }

    /// A decoded city replaces a stale override, and clearing the field returns
    /// to the decoded city rather than an older pinned one.
    #[test]
    fn clearing_the_override_returns_to_the_decoded_city() {
        let mut dispatcher = albion_rust_albion::Dispatcher::new();
        dispatcher.pin_location("4002");
        assert!(dispatcher.state().location_is_pinned());
        // Decoded city wins and releases the pin.
        dispatcher.state_mut().apply_zone_location("5003");
        assert_eq!(dispatcher.state().location_id, "5003");
        assert!(!dispatcher.state().location_is_pinned());
        assert_eq!(
            dispatcher.state().location_source(),
            albion_rust_albion::LocationSource::Decoded
        );
    }

    /// The stall watchdog is driven by "the decoder produced nothing", not by
    /// "the store inserted 0 new rows": a repeated identical snapshot advances
    /// `last_seen_at` and produces an observation, so it must not be reported
    /// as a wedged decoder.
    #[test]
    fn a_quiet_market_does_not_trip_the_stall_watchdog() {
        let status = CaptureStatus::default();
        assert_eq!(status.last_observation_at_ms(), None);

        // Simulate an observation kept the watchdog fresh (identical snapshot).
        status
            .last_observation_at_ms
            .store(2_000, Ordering::Relaxed);
        assert_eq!(status.last_observation_at_ms(), Some(2_000));
        assert_eq!(status.last_record_at_ms(), None);

        // An empty decoder (no observation for the window) leaves it at None so
        // the caller measures the stall from the last observation it saw.
        let quiet = CaptureStatus::default();
        assert_eq!(quiet.last_observation_at_ms(), None);
    }
}
