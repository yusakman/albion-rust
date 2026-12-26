//! Bidirectional shared-cloud sync: push new local rows, pull the partner's.
//!
//! Runs on a plain thread (never the capture/decode thread, never the egui
//! thread). The store writer notifies it via [`SyncHandle::notify`] after rows
//! land; a periodic tick also fires so a push retry does not depend on new
//! data arriving.
//!
//! Watermarks live in the store's `meta` table (`cloud_push_watermark` and
//! `cloud_pull_watermark`), so a restart resumes without re-sending or
//! re-pulling. Two independent watermarks matter: the push cursor only ever
//! advances over *our* rows, and the pull cursor only over the *partner's*,
//! so a skewed local clock cannot make one swallow the other.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use albion_rust_core::ServerId;
use albion_rust_core::clock::unix_millis;
use albion_rust_store::{
    CloudPending, CloudPushGold, CloudPushHistory, CloudPushOrder, Store, StoreError,
};

use crate::client::{CloudError, IngestOutcome, SupabaseClient};
use crate::gateway::{
    DEVICE_ID_META_KEY, DEVICE_ID_SEEDED_META_KEY, Gate, GateState, new_device_id,
};
use crate::payload::{CLOUD_PULL_PAGE, CloudPull, CloudRow};

/// Per-server monotonic pull cursor key (Phase 3.2): the `ingest_seq` the
/// server returned in `next_seq`, so the next pull starts after it. A separate
/// key from the legacy `observed_at` pull watermark, which is only used with
/// servers that predate the seq cursor.
fn pull_seq_key(server: ServerId) -> String {
    format!("cloud_pull_seq_watermark:{}", server.numeric())
}

/// Legacy unsuffixed watermark keys, kept as the seed for the current
/// server's per-server keys after upgrade (Phase 0.4).
const PUSH_WATERMARK_KEY_LEGACY: &str = "cloud_push_watermark";
const PULL_WATERMARK_KEY_LEGACY: &str = "cloud_pull_watermark";
/// Push cursor key for a given game server. One watermark per `(server,
/// direction)` so switching servers does not inherit the old cursor (`E1.13`).
fn push_watermark_key(server: ServerId) -> String {
    format!("cloud_push_watermark:{}", server.numeric())
}

fn pull_watermark_key(server: ServerId) -> String {
    format!("cloud_pull_watermark:{}", server.numeric())
}

/// This install's stable device identity (`meta.cloud_device_id`), generated
/// once on first use (Phase 1.1). It is the row `device` identity and the
/// echo filter; the password hash stays the auth key.
fn ensure_device_id(store: &Store) -> Result<String, SyncError> {
    if let Some(id) = store
        .get_meta(DEVICE_ID_META_KEY)
        .map_err(|error| store_step("read device id", error))?
        .filter(|id| !id.trim().is_empty())
    {
        return Ok(id);
    }
    // First run after install/upgrade: generate a random id and mark it seeded
    // so a later pass does not regenerate (E2.2: reinstall = new id).
    let id = new_device_id();
    let _ = store.set_meta(DEVICE_ID_SEEDED_META_KEY, "1");
    store
        .set_meta(DEVICE_ID_META_KEY, &id)
        .map_err(|error| store_step("persist device id", error))?;
    tracing::info!(id = %id, message = "device_id_generated");
    Ok(id)
}
/// Backstop tick when no store write happened (e.g. a push retry is due).
const IDLE_TICK: Duration = Duration::from_secs(60);
/// One process-wide lock serializing sync passes: a manual `Sync now` and the
/// background worker share the same watermarks, so they must never run
/// concurrently (each would otherwise re-ingest the same rows).
static PASS_LOCK: Mutex<()> = Mutex::new(());

/// What woke the worker for a pass, so a pass log says why it ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trigger {
    /// First pass after the worker attached (no store write has happened yet).
    Startup,
    /// A store write (capture or pull) nudged the worker.
    StoreWrite,
    /// The idle backstop tick fired with no nudge.
    IdleTick,
    /// A manual `cloud sync` CLI/`Sync now` pass.
    Manual,
}

impl Trigger {
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Trigger::Startup => "startup",
            Trigger::StoreWrite => "store-write",
            Trigger::IdleTick => "idle-tick",
            Trigger::Manual => "manual",
        }
    }
}

/// Coarse classification of a failed sync step, so the UI and logs name the
/// failure kind instead of a raw transport string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncErrorKind {
    /// DNS/connect/read failure, timeout, or an unreachable endpoint.
    Network,
    /// The password/device key was rejected.
    Auth,
    /// The server answered with a non-2xx status (or a decoded error).
    Server,
    /// The local SQLite store was busy or returned an error.
    StoreBusy,
    /// Anything else (decode failure, panicked pass, runtime setup).
    Other,
}

impl SyncErrorKind {
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            SyncErrorKind::Network => "network",
            SyncErrorKind::Auth => "auth",
            SyncErrorKind::Server => "server",
            SyncErrorKind::StoreBusy => "store-busy",
            SyncErrorKind::Other => "other",
        }
    }
}

/// A failed pass: which step failed, how to classify it, and the message shown
/// in the status line / log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncError {
    pub kind: SyncErrorKind,
    pub step: String,
    pub message: String,
}

impl SyncError {
    #[must_use]
    pub fn new(kind: SyncErrorKind, step: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            kind,
            step: step.into(),
            message: message.into(),
        }
    }
}

/// Callback invoked from the sync thread after a pull writes rows, so the UI
/// can repaint immediately.
pub type Waker = Arc<dyn Fn() + Send + Sync>;

/// The push/pull transport a sync pass drives. Abstracted so tests can inject
/// a fake endpoint without a live Supabase project (the real one is
/// [`SupabaseClient`]). `device` is the per-install identity (`p_device`,
/// Phase 1.1).
pub trait CloudTransport: Send + Sync {
    fn ingest(
        &self,
        key: &str,
        device: &str,
        rows: &[CloudRow],
    ) -> Result<IngestOutcome, CloudError>;
    fn pull(
        &self,
        key: &str,
        device: &str,
        server: ServerId,
        since: i64,
        since_seq: i64,
        limit: usize,
    ) -> Result<CloudPull, CloudError>;
}

/// The real transport: a [`SupabaseClient`] driven on one tokio runtime owned
/// by the sync pass/thread.
#[derive(Debug)]
pub struct SupabaseTransport {
    client: SupabaseClient,
    runtime: tokio::runtime::Runtime,
}

impl SupabaseTransport {
    pub fn new(client: SupabaseClient) -> Result<Self, CloudError> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| CloudError::Decode(format!("start sync runtime: {error}")))?;
        Ok(Self { client, runtime })
    }
}

impl CloudTransport for SupabaseTransport {
    fn ingest(
        &self,
        key: &str,
        device: &str,
        rows: &[CloudRow],
    ) -> Result<IngestOutcome, CloudError> {
        self.runtime.block_on(self.client.ingest(key, device, rows))
    }

    fn pull(
        &self,
        key: &str,
        device: &str,
        server: ServerId,
        since: i64,
        since_seq: i64,
        limit: usize,
    ) -> Result<CloudPull, CloudError> {
        self.runtime.block_on(
            self.client
                .pull(key, device, server, since, since_seq, limit),
        )
    }
}

/// Clock used by a sync pass for the timestamps it writes (`PassRecord.finished_at`,
/// the `pull_empty` age, a recorded error). Injected so tests are not
/// wall-clock dependent (Phase 5.2 / `AGENTS.md`); production uses the system
/// clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PassClock {
    System,
    Fixed(i64),
}

impl PassClock {
    #[must_use]
    pub fn now_millis(self) -> i64 {
        match self {
            PassClock::System => now_millis(),
            PassClock::Fixed(value) => value,
        }
    }
}

/// Tunables for one sync worker.
#[derive(Debug, Clone)]
pub struct SyncConfig {
    /// Game server whose rows sync.
    pub server: ServerId,
    /// Request timeout.
    pub timeout: Duration,
    /// Backstop tick; a store write wakes the worker immediately regardless.
    pub idle_tick: Duration,
    /// Clock for pass timestamps (Phase 5.2). Tests pin it; the worker uses
    /// the system clock.
    pub clock: PassClock,
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            server: ServerId::Asia,
            timeout: Duration::from_secs(30),
            idle_tick: IDLE_TICK,
            clock: PassClock::System,
        }
    }
}

/// Counts from one sync pass.
///
/// `pushed_*` counts rows the server **acknowledged** (stored); `selected_*`
/// counts rows the push selected to send. On a verified push they are equal;
/// on a partial ack or an old server the goal of Phase 0 is that the
/// difference is visible instead of hidden.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub selected_orders: usize,
    pub selected_histories: usize,
    pub selected_gold: usize,
    pub pushed_orders: usize,
    pub pushed_histories: usize,
    pub pushed_gold: usize,
    /// Pulled rows that were new to the local store.
    pub pulled_orders: usize,
    pub pulled_histories: usize,
    pub pulled_gold: usize,
    /// Pulled rows that already existed locally and whose freshness the pull
    /// advanced (Phase 2: an upsert, not an insert-ignore).
    pub pulled_orders_updated: usize,
    pub pulled_histories_updated: usize,
    pub pulled_gold_updated: usize,
}

impl SyncStats {
    #[must_use]
    pub fn pushed(&self) -> usize {
        self.pushed_orders + self.pushed_histories + self.pushed_gold
    }

    #[must_use]
    pub fn selected(&self) -> usize {
        self.selected_orders + self.selected_histories + self.selected_gold
    }

    #[must_use]
    pub fn pulled(&self) -> usize {
        self.pulled_orders + self.pulled_histories + self.pulled_gold
    }

    #[must_use]
    pub fn pulled_updated(&self) -> usize {
        self.pulled_orders_updated + self.pulled_histories_updated + self.pulled_gold_updated
    }

    /// Rows the pull wrote (inserted + updated). Used to decide whether a
    /// pull "landed" anything for the watermark/status.
    #[must_use]
    pub fn pulled_total(&self) -> usize {
        self.pulled() + self.pulled_updated()
    }
}

/// Outcome of one sync pass: stats plus the gate verdict if it changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyncOutcome {
    pub stats: SyncStats,
    pub state: GateState,
    pub finished_at: i64,
    /// The newest local `observed_at` a push covered, so the UI can tell
    /// "0 pushed" apart from "0 pending" without re-reading the store.
    pub push_watermark_after: i64,
    /// True when this pass moved rows or advanced either watermark.
    pub changed: bool,
}

/// Shared status the UI reads (cheap snapshot; never blocks on the network).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerStatus {
    pub running: bool,
    pub state: Option<GateState>,
    pub last_error: Option<String>,
    /// Classification of the last failed pass, when there was one.
    pub last_error_kind: Option<SyncErrorKind>,
    /// The step that failed (`open local store`, `push batch 2/4`, ...).
    pub last_error_step: Option<String>,
    pub last_outcome: Option<SyncOutcome>,
    pub passes: u64,
    /// Unix millis of the last pass that finished (success or failure), and of
    /// the last pass that succeeded, so the UI can show "last successful sync
    /// 12s ago" and escalate when it goes stale.
    pub last_pass_at: Option<i64>,
    pub last_success_at: Option<i64>,
    /// Unix millis of the last pass that actually pushed rows.
    pub last_pushed_at: Option<i64>,
    /// Unix millis of the last pass that received a *verified* non-zero push
    /// ack (Phase 4.4 / `E5.5`). Distinct from `last_pushed_at`, which also
    /// counts an unverified (old-server) push.
    pub last_ack_at: Option<i64>,
    /// Unix millis of the last pass whose pull inserted or updated a row
    /// (Phase 4.2: "last row received Xs ago").
    pub last_pull_landed_at: Option<i64>,
    /// Last persisted pass summaries, newest last (Phase 4.3/4.8). Read from
    /// `meta.cloud_last_passes` at worker start, then updated per pass.
    pub last_passes: Vec<PassRecord>,
    /// Local rows newer than the push watermark when the last pass finished.
    /// Non-zero after a successful pass means rows are waiting for the next
    /// push (e.g. the server rejected them).
    pub pending: CloudPending,
    /// Consecutive passes that saw pending rows but pushed none.
    pub stalled_passes: u32,
}

impl WorkerStatus {
    /// Fold one finished pass in, preserving the last error across later
    /// successful passes. The UI keeps showing the error until the worker is
    /// restarted, so a single quiet retry cannot hide what broke.
    fn record_pass(&mut self, outcome: SyncOutcome, pending: CloudPending, record: PassRecord) {
        self.state = Some(outcome.state);
        self.last_outcome = Some(outcome);
        self.passes += 1;
        self.last_pass_at = Some(outcome.finished_at);
        if outcome.state == GateState::Open {
            self.last_success_at = Some(outcome.finished_at);
            self.last_error = None;
            self.last_error_kind = None;
            self.last_error_step = None;
        }
        // E5.5: `last_pushed_at` only moves when the server acknowledged at
        // least one row, never on a pass that merely called ingest.
        if outcome.stats.pushed() > 0 {
            self.last_pushed_at = Some(outcome.finished_at);
            if !record.push_unverified {
                self.last_ack_at = Some(outcome.finished_at);
            }
        }
        if outcome.stats.pulled_total() > 0 {
            self.last_pull_landed_at = Some(outcome.finished_at);
        }
        self.pending = pending;
        push_pass_record(&mut self.last_passes, record);
        if outcome.state == GateState::Open && pending.total() > 0 && outcome.stats.pushed() == 0 {
            self.stalled_passes += 1;
        } else {
            self.stalled_passes = 0;
        }
    }

    /// Record a failed pass without discarding the previous counts, so the
    /// status line can show both the last good push/pull and the error.
    fn record_error(
        &mut self,
        error: &SyncError,
        pending: CloudPending,
        record: PassRecord,
        at: i64,
    ) {
        if error.kind == SyncErrorKind::Auth {
            self.state = Some(GateState::Rejected);
        }
        self.last_error = Some(error.message.clone());
        self.last_error_kind = Some(error.kind);
        self.last_error_step = Some(error.step.clone());
        self.last_pass_at = Some(at);
        self.pending = pending;
        push_pass_record(&mut self.last_passes, record);
    }
}

/// Append a pass summary to the in-memory list, bounded like the `meta`
/// record (newest last, drop the oldest). The byte cap matches the persisted
/// record so what diagnostics show is what the CLI reads back.
fn push_pass_record(passes: &mut Vec<PassRecord>, record: PassRecord) {
    passes.push(record);
    if passes.len() > CLOUD_LAST_PASSES_KEEP {
        let excess = passes.len() - CLOUD_LAST_PASSES_KEEP;
        passes.drain(0..excess);
    }
    while passes.len() > 1
        && serde_json::to_string(passes).is_ok_and(|raw| raw.len() > CLOUD_LAST_PASSES_MAX_BYTES)
    {
        passes.remove(0);
    }
}

/// Cheap clone-able trigger for a running worker.
#[derive(Debug, Clone, Default)]
pub struct SyncHandle {
    nudge: Arc<(Mutex<bool>, Condvar)>,
    stop: Arc<AtomicBool>,
}

impl SyncHandle {
    /// Wake the worker now (called after a store write).
    pub fn notify(&self) {
        let (lock, condvar) = &*self.nudge;
        *lock.lock().unwrap_or_else(|error| error.into_inner()) = true;
        condvar.notify_all();
    }

    /// Ask the worker to stop at the next idle point.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::SeqCst);
        self.notify();
    }
}

/// Owns the sync thread.
pub struct SyncWorker {
    handle: SyncHandle,
    thread: Option<JoinHandle<()>>,
    status: Arc<Mutex<WorkerStatus>>,
    waker: Arc<Mutex<Option<Waker>>>,
}

impl std::fmt::Debug for SyncWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncWorker")
            .field("running", &self.is_running())
            .finish_non_exhaustive()
    }
}

impl SyncWorker {
    /// Start syncing against the shared project with `gate` (which carries the
    /// password-derived key).
    pub fn spawn(db_path: PathBuf, config: SyncConfig, gate: Gate) -> Result<Self, CloudError> {
        let client = SupabaseClient::builtin(config.timeout)?;
        let handle = SyncHandle::default();
        // Phase 4.3/4.8: the worker seeds its status with the persisted pass
        // summaries so the diagnostics show the last five passes even right
        // after a restart, before the first new pass runs.
        let last_passes = Store::open(&db_path)
            .map(|store| read_last_passes(&store))
            .unwrap_or_default();
        let status = Arc::new(Mutex::new(WorkerStatus {
            running: true,
            state: Some(gate.state()),
            last_passes,
            ..WorkerStatus::default()
        }));
        let waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));
        let thread = {
            let handle = handle.clone();
            let status = Arc::clone(&status);
            let waker = Arc::clone(&waker);
            std::thread::spawn(move || {
                run_loop(db_path, config, gate, client, handle, status, waker);
            })
        };
        Ok(Self {
            handle,
            thread: Some(thread),
            status,
            waker,
        })
    }

    /// Register a callback invoked (from the sync thread) after a pull writes
    /// rows, so the UI can repaint immediately instead of waiting for its poll.
    pub fn set_waker(&self, waker: Waker) {
        *self.waker.lock().unwrap_or_else(|error| error.into_inner()) = Some(waker);
    }

    /// Wake the worker now (e.g. after the consumer stored new rows).
    pub fn notify(&self) {
        self.handle.notify();
    }

    #[must_use]
    pub fn is_running(&self) -> bool {
        self.thread
            .as_ref()
            .is_some_and(|thread| !thread.is_finished())
    }

    /// Snapshot of the worker status for the UI.
    #[must_use]
    pub fn status(&self) -> WorkerStatus {
        self.status
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .clone()
    }

    /// True while the worker's thread is alive, even before its first pass
    /// finished (so the UI can tell "attached, still trying" from "stopped").
    #[must_use]
    pub fn is_attached(&self) -> bool {
        self.is_running()
    }

    /// Ask the thread to stop. The handle is reaped by [`Self::tick`].
    pub fn stop(&mut self) {
        self.handle.stop();
    }

    /// Reap a finished thread; call once per UI frame.
    pub fn tick(&mut self) {
        if self.thread.as_ref().is_some_and(JoinHandle::is_finished)
            && let Some(thread) = self.thread.take()
        {
            let _ = thread.join();
        }
    }
}

impl Drop for SyncWorker {
    fn drop(&mut self) {
        self.handle.stop();
    }
}

fn run_loop(
    db_path: PathBuf,
    config: SyncConfig,
    mut gate: Gate,
    client: SupabaseClient,
    handle: SyncHandle,
    status: Arc<Mutex<WorkerStatus>>,
    waker: Arc<Mutex<Option<Waker>>>,
) {
    let transport = match SupabaseTransport::new(client) {
        Ok(transport) => transport,
        Err(error) => {
            let message = format!("start sync runtime: {error}");
            let error = SyncError::new(SyncErrorKind::Other, "start sync runtime", message);
            tracing::error!(kind = error.kind.label(), step = %error.step, error = %error.message, "sync worker could not start");
            set_error(
                &status,
                &error,
                CloudPending::default(),
                config.clock.now_millis(),
            );
            return;
        }
    };

    let mut last_pass: Option<Instant> = None;
    let mut first_pass = true;
    loop {
        let trigger = if first_pass {
            first_pass = false;
            Trigger::Startup
        } else {
            wait_for_nudge(&handle, config.idle_tick)
        };
        if handle.stop.load(Ordering::SeqCst) {
            break;
        }
        if last_pass.is_some_and(|at| at.elapsed() < Duration::from_millis(500)) {
            continue;
        }
        last_pass = Some(Instant::now());

        let callback = waker.lock().unwrap_or_else(|e| e.into_inner()).clone();
        match catch_unwind(AssertUnwindSafe(|| {
            run_pass(
                &db_path,
                &config,
                &mut gate,
                &transport,
                callback.as_ref(),
                trigger,
            )
        })) {
            Ok(Ok((outcome, report))) => {
                // EF-2 / 1.8: the pass computed pending on its own connection;
                // only fall back to a fresh store if the pass failed before it
                // could record one.
                let pending = report.pending.unwrap_or_else(|| {
                    pending_for(&db_path, &config, outcome.push_watermark_after)
                });
                let record = pass_record(&report, &outcome.stats, outcome.finished_at);
                let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
                guard.record_pass(outcome, pending, record);
                if guard.stalled_passes >= STALL_WARN_PASSES {
                    tracing::warn!(
                        pending = pending.total(),
                        stalled_passes = guard.stalled_passes,
                        push_watermark = outcome.push_watermark_after,
                        "cloud push has pending rows but pushed nothing"
                    );
                }
            }
            Ok(Err(error)) => {
                // The failed pass could not report a pending count, so fall back
                // to the previously recorded pending (never a new Store::open
                // per pass for the common case where the last pass filled it).
                let pending = status.lock().unwrap_or_else(|e| e.into_inner()).pending;
                set_error(&status, &error, pending, config.clock.now_millis());
            }
            Err(panic) => {
                let message = format!("sync pass panicked: {}", panic_message(panic));
                tracing::error!(error = %message, "sync worker pass panicked");
                let error = SyncError::new(SyncErrorKind::Other, "sync pass", message);
                let pending = status.lock().unwrap_or_else(|e| e.into_inner()).pending;
                set_error(&status, &error, pending, config.clock.now_millis());
            }
        }
    }
    let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
    guard.running = false;
}

/// How many stalled passes (pending rows, nothing pushed) before the worker
/// logs a `warn!` and the UI escalates the status tone.
pub const STALL_WARN_PASSES: u32 = 3;

/// Fallback pending count for a pass that failed before it could record one.
/// The normal path computes pending on the pass's own connection
/// ([`PassReport::pending`]); this is only used when that is unavailable.
fn pending_for(db_path: &Path, config: &SyncConfig, push_watermark: i64) -> CloudPending {
    match Store::open(db_path) {
        Ok(store) => store
            .cloud_pending_counts(i64::from(config.server.numeric()), push_watermark)
            .unwrap_or_default(),
        Err(_) => CloudPending::default(),
    }
}

fn panic_message(panic: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = panic.downcast_ref::<&str>() {
        (*message).to_string()
    } else if let Some(message) = panic.downcast_ref::<String>() {
        message.clone()
    } else {
        "unknown panic".to_string()
    }
}

fn set_error(status: &Arc<Mutex<WorkerStatus>>, error: &SyncError, pending: CloudPending, at: i64) {
    tracing::error!(
        kind = error.kind.label(),
        step = %error.step,
        error = %error.message,
        pending = pending.total(),
        pending_orders = pending.orders,
        pending_histories = pending.histories,
        pending_gold = pending.gold,
        "cloud sync pass failed"
    );
    if pending.total() > 0 {
        tracing::warn!(
            pending = pending.total(),
            "push watermark left untouched; these pending rows will retry on the next pass"
        );
    }
    let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
    let record = PassRecord {
        finished_at: at,
        pending: pending.total(),
        error: Some(format!("{}: {}", error.step, error.message)),
        ..PassRecord::default()
    };
    guard.record_error(error, pending, record, at);
}

/// Wait for a store write or the idle tick. Returns what woke the worker:
/// [`Trigger::StoreWrite`] when a nudge arrived, [`Trigger::IdleTick`] when
/// the timeout expired with no nudge.
fn wait_for_nudge(handle: &SyncHandle, timeout: Duration) -> Trigger {
    let (lock, condvar) = &*handle.nudge;
    let guard = lock.lock().unwrap_or_else(|error| error.into_inner());
    let (mut guard, timed_out) = condvar
        .wait_timeout_while(guard, timeout, |nudged| !*nudged)
        .unwrap_or_else(|error| error.into_inner());
    if *guard {
        *guard = false;
        Trigger::StoreWrite
    } else if timed_out.timed_out() {
        Trigger::IdleTick
    } else {
        Trigger::StoreWrite
    }
}

/// Run one push+pull pass against an explicit transport (the `sync_once` CLI
/// path and the multi-device integration tests). Returns the gate state after
/// the pass plus the per-pass report.
///
/// Public so tests can drive several fake installs through the same
/// [`CloudTransport`] mock the worker uses; production callers go through
/// [`sync_once`] or [`SyncWorker`].
pub fn sync_once_with_transport(
    db_path: &std::path::Path,
    server: ServerId,
    gate: &mut Gate,
    transport: &dyn CloudTransport,
    trigger: Trigger,
) -> Result<(SyncOutcome, PassReport), SyncError> {
    sync_once_with_transport_clock(db_path, server, gate, transport, trigger, PassClock::System)
}

/// Same as [`sync_once_with_transport`] with an explicit pass clock (Phase
/// 5.2), so multi-device tests pin `finished_at` and never depend on the wall
/// clock.
pub fn sync_once_with_transport_clock(
    db_path: &std::path::Path,
    server: ServerId,
    gate: &mut Gate,
    transport: &dyn CloudTransport,
    trigger: Trigger,
    clock: PassClock,
) -> Result<(SyncOutcome, PassReport), SyncError> {
    let config = SyncConfig {
        server,
        clock,
        ..SyncConfig::default()
    };
    run_pass(db_path, &config, gate, transport, None, trigger)
}

/// Run one push+pull pass synchronously (the `cloud sync` CLI and the worker
/// share this). Returns the gate state after the pass: a rejected key is
/// reported as an outcome rather than an error, so callers can say "wrong
/// password" instead of "http error".
pub fn sync_once(
    db_path: &std::path::Path,
    server: ServerId,
    gate: &mut Gate,
    timeout: Duration,
) -> Result<SyncOutcome, CloudError> {
    let client = SupabaseClient::builtin(timeout)?;
    let transport = SupabaseTransport::new(client)?;
    let config = SyncConfig {
        server,
        timeout,
        ..SyncConfig::default()
    };
    run_pass(db_path, &config, gate, &transport, None, Trigger::Manual)
        .map(|(outcome, _)| outcome)
        .map_err(|error| error.into_cloud_error())
}

impl SyncError {
    /// Map back to the legacy [`CloudError`] for [`sync_once`] callers that
    /// print the error text. Auth failures are reported as an outcome, so they
    /// never reach here.
    fn into_cloud_error(self) -> CloudError {
        CloudError::Decode(format!("{}: {}", self.step, self.message))
    }
}

// Thread-local copy of the last failed push error, so a push that fails after
// a quiet ack-zero can still classify its pass as `Server` without returning
// `Err` and discarding the pull. Only set on the pass's own thread; tests
// read it via `last_pass_error_for_test`.
thread_local! {
    static LAST_PUSH_ERROR: std::cell::RefCell<Option<SyncError>> =
        const { std::cell::RefCell::new(None) };
}

fn set_last_push_error(error: SyncError) {
    LAST_PUSH_ERROR.with(|slot| *slot.borrow_mut() = Some(error));
}

/// Test-only: the classification of the most recent soft push failure on this
/// thread (cleared at the start of each pass).
pub fn last_pass_error_for_test() -> Option<SyncError> {
    LAST_PUSH_ERROR.with(|slot| slot.borrow().clone())
}

/// `meta` key holding the last [`CLOUD_LAST_PASSES_KEEP`] pass summaries as a
/// JSON array, written by the worker at the end of each pass so the status
/// line, the diagnostics dump and `albion-rust cloud status --last-passes`
/// read the same record without re-running any query (Phase 4.8 / EF-6).
pub const CLOUD_LAST_PASSES_KEY: &str = "cloud_last_passes";
/// How many passes the `meta` record keeps (Phase 4.3/4.8: "last 5 passes").
pub const CLOUD_LAST_PASSES_KEEP: usize = 5;
/// Hard cap on the persisted JSON record, so a pathological pass cannot bloat
/// `meta`. Entries are dropped from the front when the cap is exceeded.
pub const CLOUD_LAST_PASSES_MAX_BYTES: usize = 2048;

/// One pass summary as persisted in `meta` and shown by diagnostics / the CLI
/// (Phase 4.3, 4.6, 4.8). It carries exactly the numbers a user needs to tell
/// a verified push from a silent drop: selected vs acknowledged, returned vs
/// inserted/updated/filtered, and both watermarks before and after.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct PassRecord {
    pub trigger: String,
    pub server: i64,
    pub device: String,
    pub finished_at: i64,
    pub duration_ms: u64,
    pub push_watermark_before: i64,
    pub push_watermark_after: i64,
    pub pull_watermark_before: i64,
    pub pull_watermark_after: i64,
    pub push_selected: usize,
    pub push_ack: usize,
    pub push_batches: usize,
    pub push_unverified: bool,
    pub push_failed: bool,
    pub pull_returned: usize,
    pub pull_inserted: usize,
    pub pull_updated: usize,
    pub pull_own: usize,
    pub pull_dup: usize,
    pub pull_foreign: usize,
    pub pending: i64,
    pub changed: bool,
    pub error: Option<String>,
}

impl PassRecord {
    /// One-line rendering for diagnostics and the CLI `--last-passes` list.
    #[must_use]
    pub fn line(&self) -> String {
        format!(
            "{} {} trigger={} push: selected={} ack={} batches={} wm {}->{} · pull: returned={} inserted={} updated={} own={} dup={} foreign={} wm {}->{} · pending={} changed={}{}{}",
            self.finished_at,
            if self.push_failed { "FAIL" } else { "ok" },
            self.trigger,
            self.push_selected,
            self.push_ack,
            self.push_batches,
            self.push_watermark_before,
            self.push_watermark_after,
            self.pull_returned,
            self.pull_inserted,
            self.pull_updated,
            self.pull_own,
            self.pull_dup,
            self.pull_foreign,
            self.pull_watermark_before,
            self.pull_watermark_after,
            self.pending,
            self.changed,
            if self.push_unverified {
                " unverified"
            } else {
                ""
            },
            self.error
                .as_deref()
                .map_or_else(String::new, |error| format!(" error={error}")),
        )
    }
}

/// Build a [`PassRecord`] from a finished pass report and the stats it
/// accumulated.
#[must_use]
pub fn pass_record(report: &PassReport, stats: &SyncStats, finished_at: i64) -> PassRecord {
    PassRecord {
        trigger: report.trigger.map_or("manual", Trigger::label).to_string(),
        server: report.server,
        device: report.device.clone().unwrap_or_default(),
        finished_at,
        duration_ms: u64::try_from(report.duration_ms).unwrap_or(u64::MAX),
        push_watermark_before: report.push_watermark_before,
        push_watermark_after: report.push_watermark_after,
        pull_watermark_before: report.pull_watermark_before,
        pull_watermark_after: report.pull_watermark_after,
        push_selected: report.rows_selected,
        push_ack: report.rows_acknowledged,
        push_batches: report.push_batches,
        push_unverified: report.push_ack_unknown,
        push_failed: report.push_partial_ack,
        pull_returned: report.pull_rows_returned,
        pull_inserted: stats.pulled(),
        pull_updated: stats.pulled_updated(),
        pull_own: report.pull_rows_own_device,
        pull_dup: report.pull_rows_duplicate,
        pull_foreign: report.pull_rows_foreign_server,
        pending: report.pending.map_or(0, |pending| pending.total()),
        changed: report.changed,
        error: report.empty_reason.clone(),
    }
}

/// Read the persisted pass summaries (`cloud_last_passes`), newest last.
/// A missing or corrupt value reads as an empty list: the status line must
/// never fail because of a stale record.
#[must_use]
pub fn read_last_passes(store: &Store) -> Vec<PassRecord> {
    store
        .get_meta(CLOUD_LAST_PASSES_KEY)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str::<Vec<PassRecord>>(&raw).ok())
        .unwrap_or_default()
}

/// Persist one pass summary into `meta.cloud_last_passes` (Phase 4.8),
/// keeping at most [`CLOUD_LAST_PASSES_KEEP`] entries and dropping the oldest
/// when the [`CLOUD_LAST_PASSES_MAX_BYTES`] cap is exceeded. Public so a `cloud
/// sync` run outside the worker also leaves a record for `cloud status
/// --last-passes` and diagnostics.
pub fn persist_pass_record(
    store: &Store,
    report: &PassReport,
    stats: &SyncStats,
    finished_at: i64,
) -> Result<(), SyncError> {
    append_last_pass(store, &pass_record(report, stats, finished_at))
}

/// Append `record` to the persisted list, keeping at most
/// [`CLOUD_LAST_PASSES_KEEP`] entries and at most
/// [`CLOUD_LAST_PASSES_MAX_BYTES`] bytes (oldest entries dropped first).
fn append_last_pass(store: &Store, record: &PassRecord) -> Result<(), SyncError> {
    let mut passes = read_last_passes(store);
    passes.push(record.clone());
    if passes.len() > CLOUD_LAST_PASSES_KEEP {
        let excess = passes.len() - CLOUD_LAST_PASSES_KEEP;
        passes.drain(0..excess);
    }
    let mut encoded = serde_json::to_string(&passes).unwrap_or_default();
    while encoded.len() > CLOUD_LAST_PASSES_MAX_BYTES && passes.len() > 1 {
        passes.remove(0);
        encoded = serde_json::to_string(&passes).unwrap_or_default();
    }
    store
        .set_meta(CLOUD_LAST_PASSES_KEY, &encoded)
        .map_err(|error| store_step("persist last pass", error))
}

/// Everything one pass did, for the per-pass log line.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PassReport {
    pub trigger: Option<Trigger>,
    pub server: i64,
    /// Per-install device id that stamped this pass's pushes (Phase 1.1).
    pub device: Option<String>,
    pub push_watermark_before: i64,
    pub push_watermark_after: i64,
    pub pull_watermark_before: i64,
    pub pull_watermark_after: i64,
    pub rows_selected: usize,
    pub rows_acknowledged: usize,
    pub push_batches: usize,
    /// Server returned no counts (old `cloud_ingest`); advance optimistically
    /// and mark the push unverified (0.2 / `E1.3`).
    pub push_ack_unknown: bool,
    /// Server returned `ok:true` but stored fewer rows than we sent. The push
    /// stops and the watermark stays at the last fully-acked batch (0.1).
    pub push_partial_ack: bool,
    pub pull_rows_returned: usize,
    pub pull_rows_own_device: usize,
    pub pull_rows_duplicate: usize,
    /// Rows skipped because they belong to a different game server (E4.5).
    pub pull_rows_foreign_server: usize,
    /// Local rows still newer than the push watermark when the pass finished
    /// (EF-2 / 1.8). Computed on the pass's own open `Store`, so the worker
    /// never re-opens the database just to fill in the status line.
    pub pending: Option<CloudPending>,
    pub duration_ms: u128,
    pub empty_reason: Option<String>,
    pub changed: bool,
}

/// One push+pull pass. Returns the gate state after the pass (a rejected key
/// is reported as an outcome, not a transport error, so the UI can say "wrong
/// password" instead of "http error").
///
/// Serialized process-wide via [`PASS_LOCK`]: the manual `Sync now` thread and
/// the background worker share the same store watermarks and would otherwise
/// ingest the same rows twice.
fn run_pass(
    db_path: &Path,
    config: &SyncConfig,
    gate: &mut Gate,
    transport: &dyn CloudTransport,
    waker: Option<&Waker>,
    trigger: Trigger,
) -> Result<(SyncOutcome, PassReport), SyncError> {
    let started = Instant::now();
    LAST_PUSH_ERROR.with(|slot| *slot.borrow_mut() = None);
    let mut report = PassReport {
        trigger: Some(trigger),
        server: i64::from(config.server.numeric()),
        ..PassReport::default()
    };
    // Phase 5.5 / E6.3: a blocked gate (cloud disabled or no password) must
    // never open the store, construct a transport call, or write any `meta`
    // cloud key. Production callers check `Gate::is_open` before calling, but
    // `sync_once_with_transport*` is public and must refuse too.
    if !gate.is_open() {
        return Err(SyncError::new(
            SyncErrorKind::Auth,
            "gate",
            "cloud is disabled or has no password",
        ));
    }

    let mut store = Store::open(db_path).map_err(|error| {
        let kind = if error.is_busy() {
            SyncErrorKind::StoreBusy
        } else {
            SyncErrorKind::Other
        };
        SyncError::new(
            kind,
            "open local store",
            format!("open local store {}: {error}", db_path.display()),
        )
    })?;
    let push_key = push_watermark_key(config.server);
    let pull_key = pull_watermark_key(config.server);
    // Phase 1.1/1.3: one stable per-install device id, generated on first run.
    let device_id = ensure_device_id(&store)?;
    let identity = DeviceIdentity {
        device_id: device_id.clone(),
        password_key: gate.key().to_string(),
    };
    report.device = Some(device_id.clone());
    // Read both watermarks under the pass lock, then release it for the
    // network work (0.7 / EF-5). A manual `Sync now` that grabs the lock after
    // this pass re-reads the watermark in its own push/pull step, so it never
    // reuses this snapshot.
    report.push_watermark_before = {
        let _guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        read_server_watermark(&store, &push_key, PUSH_WATERMARK_KEY_LEGACY)?
    };
    report.push_watermark_after = report.push_watermark_before;
    // Phase 4.1: the pull cursor "before" is read before any page is pulled,
    // so the pass log and the persisted record can say what each direction
    // moved (the seq cursor in seq mode, the observed_at cursor otherwise).
    report.pull_watermark_before = read_pull_cursor(&store, config.server);

    let mut stats = SyncStats::default();
    let mut push_reason = None;
    let pull_reason = None;

    match push(
        &mut store,
        config,
        &identity,
        transport,
        &mut stats,
        &mut report,
        &mut push_reason,
    ) {
        Ok(()) => {}
        Err(error) if error.kind == SyncErrorKind::Auth => {
            gate.observe(GateState::Rejected);
            report.duration_ms = started.elapsed().as_millis();
            report.empty_reason = Some("password rejected".to_string());
            report.pull_watermark_after = read_pull_cursor(&store, config.server);
            report_push(&report, &stats);
            let finished_at = config.clock.now_millis();
            record_pass_summary(&store, &report, &stats, finished_at);
            return Ok((
                SyncOutcome {
                    stats,
                    state: GateState::Rejected,
                    finished_at,
                    push_watermark_after: report.push_watermark_after,
                    changed: report.changed,
                },
                report,
            ));
        }
        Err(error) => {
            report.duration_ms = started.elapsed().as_millis();
            return Err(error);
        }
    }

    let mut state = PassState {
        stats,
        report,
        push_reason,
        pull_reason,
        waker,
        server: config.server,
        identity: &identity,
        pull_key,
        pull_seq_key: pull_seq_key(config.server),
    };
    state.report.pull_watermark_before = state
        .report
        .pull_watermark_before
        .max(read_pull_cursor(&store, config.server));
    match pull(&mut store, config, gate, transport, &mut state) {
        Ok(()) => {}
        Err(error) if error.kind == SyncErrorKind::Auth => {
            gate.observe(GateState::Rejected);
            state.report.duration_ms = started.elapsed().as_millis();
            state.report.empty_reason = Some("password rejected".to_string());
            report_push(&state.report, &state.stats);
            let stats = state.stats;
            let mut report = state.report;
            report.pull_watermark_after = read_pull_cursor(&store, config.server);
            let finished_at = config.clock.now_millis();
            record_pass_summary(&store, &report, &stats, finished_at);
            return Ok((
                SyncOutcome {
                    stats,
                    state: GateState::Rejected,
                    finished_at,
                    push_watermark_after: report.push_watermark_after,
                    changed: report.changed,
                },
                report,
            ));
        }
        Err(error) => {
            state.report.duration_ms = started.elapsed().as_millis();
            return Err(error);
        }
    }
    let stats = state.stats;
    let mut report = state.report;
    report.pull_watermark_after = read_pull_cursor(&store, config.server);
    report.duration_ms = started.elapsed().as_millis();
    // A pass that stored nothing and pulled nothing did not change the store.
    // `selected > 0` with `ack == 0` is a failure, not a success (RC-7).
    report.changed = stats.pushed() > 0
        || stats.pulled_total() > 0
        || report.push_watermark_after > report.push_watermark_before;
    if !report.changed {
        let pull_detail = state
            .pull_reason
            .clone()
            .or_else(|| report.empty_reason.clone());
        report.empty_reason = Some(join_reasons(
            state.push_reason.clone(),
            state.pull_reason.clone(),
            pull_detail.as_deref(),
        ));
    } else if report.push_partial_ack && report.empty_reason.is_none() {
        report.empty_reason = Some(format!(
            "push partial ack: selected {}, acknowledged {}",
            report.rows_selected, report.rows_acknowledged
        ));
    }
    report_push(&report, &stats);

    // E1.1: a push the server did not store surfaces as a classified error
    // so the worker status line escalates, but the pull above still ran.
    if let Some(error) = LAST_PUSH_ERROR.with(|slot| slot.borrow().clone()) {
        report.pending = Some(
            store
                .cloud_pending_counts(
                    i64::from(config.server.numeric()),
                    report.push_watermark_after,
                )
                .unwrap_or_default(),
        );
        let finished_at = config.clock.now_millis();
        record_pass_summary(&store, &report, &stats, finished_at);
        return Err(error);
    }

    // EF-2 / 1.8: compute pending on the pass's own connection, never by
    // re-opening the store in the worker loop.
    report.pending = Some(
        store
            .cloud_pending_counts(
                i64::from(config.server.numeric()),
                report.push_watermark_after,
            )
            .unwrap_or_default(),
    );
    let finished_at = config.clock.now_millis();
    record_pass_summary(&store, &report, &stats, finished_at);

    Ok((
        SyncOutcome {
            stats,
            state: GateState::Open,
            finished_at,
            push_watermark_after: report.push_watermark_after,
            changed: report.changed,
        },
        report,
    ))
}

/// Persist the pass summary (Phase 4.8) on the pass's own connection. A failed
/// write is logged, never allowed to fail the pass: the sync itself succeeded.
fn record_pass_summary(store: &Store, report: &PassReport, stats: &SyncStats, finished_at: i64) {
    if let Err(error) = persist_pass_record(store, report, stats, finished_at) {
        tracing::warn!(
            step = %error.step,
            error = %error.message,
            message = "persist_pass_record_failed"
        );
    }
}

/// The current pull cursor for a server: the monotonic `ingest_seq` cursor
/// when the server pages by seq (Phase 3), otherwise the legacy `observed_at`
/// watermark. Used for the pass log and persisted record (Phase 4.1).
fn read_pull_cursor(store: &Store, server: ServerId) -> i64 {
    let seq = read_seq_watermark(store, &pull_seq_key(server)).unwrap_or(0);
    if seq > 0 {
        return seq;
    }
    read_server_watermark(
        store,
        &pull_watermark_key(server),
        PULL_WATERMARK_KEY_LEGACY,
    )
    .unwrap_or(0)
}

fn join_reasons(push: Option<String>, pull: Option<String>, pull_detail: Option<&str>) -> String {
    let push = push.unwrap_or_else(|| "push selected 0 rows".to_string());
    let pull = pull
        .or_else(|| pull_detail.map(str::to_string))
        .unwrap_or_else(|| "pull returned 0".to_string());
    format!("{push}; {pull}")
}

/// Emit the per-pass log line (Phase 4.1): `info` when something moved or a
/// watermark advanced, `debug` for an empty pass with the exact reason.
///
/// The line carries everything needed to verify a pass without opening the DB:
/// trigger, server, device, push `selected` / `stored` (ack) / batches and the
/// push watermark before→after, pull `returned` / `inserted` / `updated` /
/// `own` / `dup` and the pull watermark before→after, duration.
fn report_push(report: &PassReport, stats: &SyncStats) {
    let trigger = report.trigger.map_or("manual", Trigger::label);
    let device = report.device.as_deref().unwrap_or("");
    if report.changed {
        tracing::info!(
            trigger,
            server = report.server,
            device,
            push_selected = report.rows_selected,
            push_stored = report.rows_acknowledged,
            push_batches = report.push_batches,
            push_ack_unknown = report.push_ack_unknown,
            push_partial_ack = report.push_partial_ack,
            push_watermark_before = report.push_watermark_before,
            push_watermark_after = report.push_watermark_after,
            pushed_orders = stats.pushed_orders,
            pushed_histories = stats.pushed_histories,
            pushed_gold = stats.pushed_gold,
            pull_returned = report.pull_rows_returned,
            pull_inserted = stats.pulled(),
            pull_updated = stats.pulled_updated(),
            pulled_orders = stats.pulled_orders,
            pulled_histories = stats.pulled_histories,
            pulled_gold = stats.pulled_gold,
            pulled_orders_updated = stats.pulled_orders_updated,
            pulled_histories_updated = stats.pulled_histories_updated,
            pulled_gold_updated = stats.pulled_gold_updated,
            pull_own = report.pull_rows_own_device,
            pull_dup = report.pull_rows_duplicate,
            pull_foreign = report.pull_rows_foreign_server,
            pull_watermark_before = report.pull_watermark_before,
            pull_watermark_after = report.pull_watermark_after,
            duration_ms = report.duration_ms,
            "cloud sync pass"
        );
    } else {
        tracing::debug!(
            trigger,
            server = report.server,
            device,
            push_selected = report.rows_selected,
            push_stored = report.rows_acknowledged,
            push_watermark_before = report.push_watermark_before,
            push_watermark_after = report.push_watermark_after,
            pull_returned = report.pull_rows_returned,
            pull_own = report.pull_rows_own_device,
            pull_dup = report.pull_rows_duplicate,
            pull_watermark_before = report.pull_watermark_before,
            pull_watermark_after = report.pull_watermark_after,
            duration_ms = report.duration_ms,
            reason = report.empty_reason.as_deref().unwrap_or("nothing to do"),
            "cloud sync pass: nothing to do"
        );
    }
}

fn push(
    store: &mut Store,
    config: &SyncConfig,
    identity: &DeviceIdentity,
    transport: &dyn CloudTransport,
    stats: &mut SyncStats,
    report: &mut PassReport,
    empty_reason: &mut Option<String>,
) -> Result<(), SyncError> {
    let server = i64::from(config.server.numeric());
    let key = push_watermark_key(config.server);
    let mut iteration = 0usize;
    loop {
        // Read the cursor under the pass lock; the network ingest below must
        // not hold PASS_LOCK (0.7 / EF-5).
        let watermark = {
            let _guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            read_server_watermark(store, &key, PUSH_WATERMARK_KEY_LEGACY)?
        };
        // The carried boundary is the same-stamp tail a previous iteration
        // left behind (`E1.5` / RC-13): those rows are AT the cursor's stamp
        // (the cursor could not pass them), so they are selected from the
        // carry set, not from the `>` selection.
        let carried = read_tie_carry(store, &key);
        let (all_orders, all_histories, all_gold) = store
            .cloud_push_rows(server, watermark)
            .map_err(|error| store_step("select push rows", error))?;
        let mut orders = all_orders;
        let mut histories = all_histories;
        let mut gold = all_gold;
        if !carried.is_empty() {
            let in_tail = |stamp: i64, id: i64, carried: &[(i64, i64)]| {
                carried.iter().any(|&(s, i)| s == stamp && i == id)
            };
            orders.retain(|row| in_tail(row.observed_at, row.order_id, &carried));
            histories.retain(|row| in_tail(row.observed_at, row.albion_id, &carried));
            gold.retain(|row| in_tail(row.observed_at, row.timestamp, &carried));
        }
        if orders.is_empty() && histories.is_empty() && gold.is_empty() {
            if iteration == 0 && report.push_watermark_before > 0 {
                *empty_reason = Some(format!(
                    "no local rows newer than push watermark {}",
                    report.push_watermark_before
                ));
            } else if iteration == 0 {
                *empty_reason = Some("push selected 0 local rows".to_string());
            }
            clear_tie_carry(store, &key)?;
            return Ok(());
        }

        let mut rows: Vec<CloudRow> =
            Vec::with_capacity(orders.len() + histories.len() + gold.len());
        let mut row_stamps: Vec<i64> =
            Vec::with_capacity(orders.len() + histories.len() + gold.len());
        for order in &orders {
            row_stamps.push(order.observed_at);
            rows.push(CloudRow::Orders(crate::payload::CloudOrderRow::from(order)));
        }
        for history in &histories {
            row_stamps.push(history.observed_at);
            rows.push(CloudRow::Histories(crate::payload::CloudHistoryRow::from(
                history,
            )));
        }
        for point in &gold {
            row_stamps.push(point.observed_at);
            rows.push(CloudRow::Gold(crate::payload::CloudGoldRow::from(point)));
        }
        report.rows_selected += rows.len();
        stats.selected_orders += orders.len();
        stats.selected_histories += histories.len();
        stats.selected_gold += gold.len();

        let batches = crate::payload::chunks(&rows);
        let total_batches = batches.len();
        let mut acked_orders = 0usize;
        let mut acked_histories = 0usize;
        let mut acked_gold = 0usize;
        let mut newest_ack: i64 = watermark;
        let mut next_carry: Vec<(i64, i64)> = Vec::new();
        let mut offset = 0usize;
        let mut hard_error: Option<SyncError> = None;
        let mut stopped = false;

        for (index, batch) in batches.into_iter().enumerate() {
            let step = format!("push batch {}/{}", index + 1, total_batches);
            let outcome = match transport.ingest(&identity.password_key, &identity.device_id, batch)
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    let classified = classify_cloud(error, step.clone());
                    tracing::error!(
                        step = %step,
                        batch = index + 1,
                        total_batches,
                        rows = batch.len(),
                        error = %classified.message,
                        message = "push_batch_failed"
                    );
                    if classified.kind == SyncErrorKind::Auth {
                        return Err(classified);
                    }
                    hard_error = Some(classified);
                    stopped = true;
                    break;
                }
            };
            report.push_batches += 1;

            // Split the batch's acknowledged count per table so stats and the
            // watermark reflect what the server actually stored (0.1 / RC-1).
            let (batch_orders, batch_histories, batch_gold) = count_kinds(batch);
            let ack = outcome.ack;
            let (stored_orders, stored_histories, stored_gold) = if ack.observed() {
                (
                    ack.orders.unwrap_or(batch_orders).min(batch_orders),
                    ack.histories
                        .unwrap_or(batch_histories)
                        .min(batch_histories),
                    ack.gold.unwrap_or(batch_gold).min(batch_gold),
                )
            } else {
                // Old server: no counts. Log once, advance optimistically, and
                // do not claim the push was verified (E1.3).
                if !report.push_ack_unknown {
                    tracing::debug!(step = %step, message = "push_ack_unknown");
                }
                report.push_ack_unknown = true;
                (batch_orders, batch_histories, batch_gold)
            };
            acked_orders += stored_orders;
            acked_histories += stored_histories;
            acked_gold += stored_gold;

            let stored_total = stored_orders + stored_histories + stored_gold;
            let batch_total = batch.len();
            let batch_end = offset + batch_total;
            let batch_max = row_stamps[offset..batch_end]
                .iter()
                .copied()
                .max()
                .unwrap_or(watermark);

            if stored_total == 0 && batch_total > 0 {
                tracing::warn!(
                    step = %step,
                    batch = index + 1,
                    total_batches,
                    selected = batch_total,
                    stored = 0,
                    message = "push_ack_zero",
                );
                hard_error = Some(SyncError::new(
                    SyncErrorKind::Server,
                    step.clone(),
                    format!(
                        "push_ack_zero step=push batch {}/{} selected={} stored=0",
                        index + 1,
                        total_batches,
                        batch_total
                    ),
                ));
                report.push_partial_ack = true;
                // Nothing stored: leave the cursor untouched (the rows are
                // still past it and will be re-selected next pass).
                stopped = true;
                break;
            }
            if stored_total < batch_total {
                tracing::warn!(
                    step = %step,
                    batch = index + 1,
                    total_batches,
                    selected = batch_total,
                    stored = stored_total,
                    unacked = batch_total - stored_total,
                    message = "push_partial_ack",
                );
                hard_error = Some(SyncError::new(
                    SyncErrorKind::Server,
                    step.clone(),
                    format!(
                        "push_partial_ack selected={} stored={} unacked={}",
                        batch_total,
                        stored_total,
                        batch_total - stored_total
                    ),
                ));
                report.push_partial_ack = true;
                // Advance only past the stored prefix of this batch; the
                // un-acked suffix (ordered by observed_at) retries next pass.
                let prefix_max = row_stamps[offset..offset + stored_total]
                    .iter()
                    .copied()
                    .max()
                    .unwrap_or(watermark);
                newest_ack = newest_ack.max(prefix_max);
                stopped = true;
                break;
            }

            // Full ack: every row in the batch was stored. If the batch
            // boundary splits a timestamp (`0.5` / RC-13), the rows after
            // `batch_end` that share `batch_max` are the tie tail: carry their
            // (stamp, id) pairs so the next iteration re-sends exactly them
            // instead of skipping them behind an exclusive `>` cursor.
            if batch_end < row_stamps.len() && row_stamps[batch_end] == batch_max {
                let pending = row_stamps[batch_end..]
                    .iter()
                    .filter(|&&stamp| stamp == batch_max)
                    .count();
                tracing::info!(pending, at = batch_max, message = "watermark_tie");
                for i in batch_end..rows.len() {
                    if row_stamps[i] == batch_max {
                        next_carry.push((batch_max, row_id_of(&rows[i])));
                    }
                }
                // The cursor moves only past the *last* row strictly below
                // `batch_max`: the shared stamp stays at/above the cursor so
                // the carried tail is still selectable, and the rows at
                // `batch_max` are re-selected by the carry set next iteration.
                let previous = row_stamps[..batch_end]
                    .iter()
                    .copied()
                    .filter(|&stamp| stamp < batch_max)
                    .max();
                if let Some(previous) = previous {
                    newest_ack = newest_ack.max(previous);
                }
                stopped = true;
                break;
            }
            newest_ack = newest_ack.max(batch_max);
            offset = batch_end;
        }

        if !stopped && let Some(max) = row_stamps.iter().copied().max() {
            newest_ack = newest_ack.max(max);
        }

        stats.pushed_orders += acked_orders;
        stats.pushed_histories += acked_histories;
        stats.pushed_gold += acked_gold;
        report.rows_acknowledged += acked_orders + acked_histories + acked_gold;

        // Persist the cursor under the lock: only past rows the server stored.
        {
            let _guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            if newest_ack > watermark {
                write_watermark(store, &key, newest_ack)?;
                report.push_watermark_after = report.push_watermark_after.max(newest_ack);
            }
        }
        write_tie_carry(store, &key, &next_carry)?;

        if let Some(error) = hard_error {
            set_last_push_error(error);
            return Ok(());
        }
        if report.push_ack_unknown {
            return Ok(());
        }
        if next_carry.is_empty() {
            return Ok(());
        }
        iteration += 1;
        if iteration > 100 {
            return Ok(());
        }
    }
}

/// Row identity used by the carry set: `order_id`, `albion_id` or `ts`.
fn row_id_of(row: &CloudRow) -> i64 {
    match row {
        CloudRow::Orders(order) => order.order_id,
        CloudRow::Histories(history) => history.albion_id,
        CloudRow::Gold(gold) => gold.ts,
    }
}

fn read_tie_carry(store: &Store, key: &str) -> Vec<(i64, i64)> {
    match store.get_meta(&format!("{key}:tie")) {
        Ok(Some(value)) => value
            .split(',')
            .filter_map(|pair| {
                let (stamp, id) = pair.split_once(':')?;
                Some((stamp.parse().ok()?, id.parse().ok()?))
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn write_tie_carry(store: &Store, key: &str, carry: &[(i64, i64)]) -> Result<(), SyncError> {
    let value = carry
        .iter()
        .map(|(stamp, id)| format!("{stamp}:{id}"))
        .collect::<Vec<_>>()
        .join(",");
    store
        .set_meta(&format!("{key}:tie"), &value)
        .map_err(|error| store_step("persist watermark", error))
}

fn clear_tie_carry(store: &Store, key: &str) -> Result<(), SyncError> {
    write_tie_carry(store, key, &[])
}

fn count_kinds(batch: &[CloudRow]) -> (usize, usize, usize) {
    let mut orders = 0usize;
    let mut histories = 0usize;
    let mut gold = 0usize;
    for row in batch {
        match row {
            CloudRow::Orders(_) => orders += 1,
            CloudRow::Histories(_) => histories += 1,
            CloudRow::Gold(_) => gold += 1,
        }
    }
    (orders, histories, gold)
}

/// Mutable per-pass working state shared by the push and pull steps, so each
/// step only needs the store, config, gate and transport alongside it.
struct PassState<'a> {
    stats: SyncStats,
    report: PassReport,
    push_reason: Option<String>,
    pull_reason: Option<String>,
    waker: Option<&'a Waker>,
    /// Active server and the install's device identity (Phase 1).
    server: ServerId,
    identity: &'a DeviceIdentity,
    pull_key: String,
    /// Per-server monotonic `ingest_seq` pull cursor (Phase 3.2). The pull
    /// advances this instead of the `observed_at` watermark whenever the
    /// server returns `next_seq`.
    pull_seq_key: String,
}

/// Pull every new partner row, in pages of [`CLOUD_PULL_PAGE`] (Phase 3.4).
///
/// Phase 3 makes the pull cursor monotonic: each page sends `p_since_seq`
/// (our stored `ingest_seq` watermark, 0 if not yet seeded) and the server
/// returns `next_seq`; the cursor advances only after the page's rows have
/// been inserted/upserted locally. Because seq is assigned by the server,
/// clock skew on a row's `observed_at` (RC-6/E4.11) no longer lets a pull
/// skip it, and a replay of the same page cannot re-deliver rows.
fn pull(
    store: &mut Store,
    config: &SyncConfig,
    gate: &Gate,
    transport: &dyn CloudTransport,
    state: &mut PassState<'_>,
) -> Result<(), SyncError> {
    let pull_key = state.pull_key.clone();
    let seq_key = state.pull_seq_key.clone();
    let (watermark, mut seq_watermark) = {
        let _guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let watermark = read_server_watermark(store, &pull_key, PULL_WATERMARK_KEY_LEGACY)?;
        let seq = read_seq_watermark(store, &seq_key)?;
        (watermark, seq)
    };

    let mut page_count = 0usize;
    let mut last_next_seq: Option<i64> = None;
    loop {
        let page: CloudPull = transport
            .pull(
                gate.key(),
                &state.identity.device_id,
                config.server,
                watermark,
                seq_watermark,
                CLOUD_PULL_PAGE,
            )
            .map_err(|error| classify_cloud(error, "pull"))?;
        let rows = page.row_count();
        let next_seq = page.next_seq;
        tracing::info!(rows, next_seq = ?next_seq, message = "pull_page");

        if rows == 0 {
            if page_count == 0 {
                let age_ms = if watermark > 0 {
                    config.clock.now_millis().saturating_sub(watermark)
                } else {
                    0
                };
                tracing::debug!(since = watermark, age_ms, message = "pull_empty",);
                state.pull_reason = Some(if watermark > 0 {
                    format!("pull returned 0 (pull watermark {watermark})")
                } else {
                    "pull returned 0".to_string()
                });
            }
            return Ok(());
        }

        state.report.pull_rows_returned += rows;
        page_count += 1;
        let seq_mode = next_seq.is_some();
        ingest_pull(store, &page, state, seq_mode)?;

        // A server that predates Phase 3 returns no `next_seq`: one response
        // is the whole pull, and the `observed_at` watermark was advanced
        // inside `ingest_pull`.
        let Some(next_seq) = next_seq else {
            return Ok(());
        };
        // E4.6 / 3.4: a page that returns the same seq twice has stalled —
        // stop instead of looping forever, and leave the watermark where it
        // is so the next pass can retry.
        if last_next_seq == Some(next_seq) || next_seq <= seq_watermark {
            tracing::warn!(next_seq, seq_watermark, message = "pull_page_stalled");
            state.pull_reason = Some("pull page stalled".to_string());
            return Ok(());
        }
        last_next_seq = Some(next_seq);
        // The server's seq is the cursor for the next page, whether or not
        // this page's rows were all new: a page of own-device/duplicate rows
        // is still behind us. The watermark is stored once the pass's rows
        // landed (below), never on a failed insert.
        seq_watermark = next_seq;
        {
            let _guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            write_seq_watermark(store, &seq_key, seq_watermark)?;
        }
        // A short page means no more rows follow.
        if page.is_last_page(CLOUD_PULL_PAGE) {
            return Ok(());
        }
    }
}

/// Read the per-server monotonic seq pull cursor. Missing/corrupt values are
/// treated as 0 (start from the beginning of the shared table).
fn read_seq_watermark(store: &Store, key: &str) -> Result<i64, SyncError> {
    match store.get_meta(key) {
        Ok(Some(value)) => match value.parse::<i64>() {
            Ok(value) => Ok(value.max(0)),
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    key,
                    value = %value,
                    message = "watermark_unreadable"
                );
                Ok(0)
            }
        },
        Ok(None) => Ok(0),
        Err(error) => Err(store_step("read watermark", error)),
    }
}

/// Persist the seq pull cursor, never moving it backwards.
fn write_seq_watermark(store: &Store, key: &str, value: i64) -> Result<(), SyncError> {
    let current = match store.get_meta(key) {
        Ok(Some(raw)) => raw.parse::<i64>().unwrap_or(0),
        Ok(None) => 0,
        Err(error) => return Err(store_step("read watermark before updating", error)),
    };
    if value <= current {
        return Ok(());
    }
    store
        .set_meta(key, &value.to_string())
        .map_err(|error| store_step("persist watermark", error))
}

/// Drop pulled rows whose `server_id` is neither the active server nor `0`
/// (unknown at capture time, which the push relabels to the active server).
/// Counts what was skipped so the log can name it (E4.5) instead of silently
/// hiding a mis-routed slice.
fn filter_pull_server(
    orders: Vec<CloudPushOrder>,
    histories: Vec<CloudPushHistory>,
    gold: Vec<CloudPushGold>,
    active_server: i64,
    report: &mut PassReport,
) -> (
    Vec<CloudPushOrder>,
    Vec<CloudPushHistory>,
    Vec<CloudPushGold>,
) {
    let allowed = |server_id: i64| server_id == active_server || server_id == 0;
    let orders_before = orders.len();
    let histories_before = histories.len();
    let gold_before = gold.len();
    let orders: Vec<_> = orders
        .into_iter()
        .filter(|row| allowed(row.server_id))
        .collect();
    let histories: Vec<_> = histories
        .into_iter()
        .filter(|row| allowed(row.server_id))
        .collect();
    let gold: Vec<_> = gold
        .into_iter()
        .filter(|row| allowed(row.server_id))
        .collect();
    let skipped = (orders_before - orders.len())
        + (histories_before - histories.len())
        + (gold_before - gold.len());
    if skipped > 0 {
        report.pull_rows_foreign_server += skipped;
        tracing::warn!(
            rows = skipped,
            server = active_server,
            message = "pull_rows_foreign_server",
        );
    }
    (orders, histories, gold)
}

/// Apply one decoded pull locally: dedupe our own rows, insert the partner's,
/// advance the pull watermark and wake the UI if rows actually landed.
///
/// Phase 0.3: the watermark is derived from the rows the pull **accepted**,
/// never from rows that were filtered out:
/// - rows dropped as own-device (them == our device) advance the cursor once
///   the pull contains only those (`E1.6`);
/// - rows dropped as duplicates do **not** advance the cursor, so the next
///   pass re-reports them and the UI cannot go green (`E1.7`);
/// - a pull that landed nothing leaves the cursor untouched.
///
/// `seq_mode` is true when the server returned a `next_seq` cursor (Phase 3):
/// the caller advances `cloud_pull_seq_watermark` per page, so `ingest_pull`
/// must not also move the legacy `observed_at` pull watermark (doing so would
/// make a later server that falls back to `observed_at` skip rows).
fn ingest_pull(
    store: &mut Store,
    pull: &CloudPull,
    state: &mut PassState<'_>,
    seq_mode: bool,
) -> Result<(), SyncError> {
    let PassState {
        stats,
        report,
        waker,
        server,
        identity,
        pull_key,
        ..
    } = state;
    let waker = *waker;
    let page_rows = pull.row_count();
    let (orders, histories, gold, own) = pulled_rows_with_stats(pull, identity);
    let partner_rows = orders.len() + histories.len() + gold.len();
    let page_own = page_rows.saturating_sub(partner_rows);
    report.pull_rows_own_device += page_own;
    if own > 0 {
        tracing::debug!(
            returned = page_rows,
            own,
            device_id = %identity.device_id,
            message = "pull_own_device_rows",
        );
    }
    // Phase 1.6 / E4.5: a pulled row for another game server must not poison the
    // local table or advance the cursor past rows for the active server.
    let (orders, histories, gold) =
        filter_pull_server(orders, histories, gold, i64::from(server.numeric()), report);

    let pulled = store
        .insert_cloud_rows(&orders, &histories, &gold)
        .map_err(|error| store_step("insert pulled rows", error))?;
    stats.pulled_orders += pulled.orders;
    stats.pulled_histories += pulled.histories;
    stats.pulled_gold += pulled.gold;
    stats.pulled_orders_updated += pulled.orders_updated;
    stats.pulled_histories_updated += pulled.histories_updated;
    stats.pulled_gold_updated += pulled.gold_updated;
    report.pull_rows_duplicate +=
        (orders.len() + histories.len() + gold.len()).saturating_sub(pulled.total());
    if pulled.total() > 0
        && let Some(waker) = waker
    {
        waker();
    }

    // Newest stamp over the rows the pull *kept* (partner rows), as opposed to
    // `newest_observed_at` which also counted our own echo. Used only when
    // the pull advanced something and the server is on the legacy cursor.
    let kept_newest = kept_newest_observed_at(&orders, &histories, &gold);

    if pulled.total() == 0 {
        if seq_mode {
            // In seq mode the caller advances the monotonic cursor per page:
            // own-device and duplicate rows are behind the server's seq and
            // will not be re-delivered even if this page landed nothing locally.
            return Ok(());
        }
        let own = report.pull_rows_own_device;
        let duplicate = report.pull_rows_duplicate;
        if own == report.pull_rows_returned {
            tracing::debug!(
                returned = report.pull_rows_returned,
                own,
                message = "pull_all_own_device",
            );
            report.empty_reason = Some(format!(
                "pull returned {}, all own-device",
                report.pull_rows_returned
            ));
            // Own-device rows are already local and cannot become fresh: it is
            // safe to advance the cursor over them so the next pass is empty
            // instead of re-fetching them forever.
            if let Some(newest) = pull.newest_observed_at() {
                let _guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
                write_watermark(store, pull_key, newest)?;
            }
            return Ok(());
        }
        if duplicate > 0 {
            tracing::debug!(
                returned = report.pull_rows_returned,
                dup = duplicate,
                message = "pull_all_duplicate",
            );
            report.empty_reason = Some(format!(
                "pull returned {}, all duplicates or own-device (own-device {own}, duplicate {duplicate})",
                report.pull_rows_returned
            ));
        }
        // E1.7: do NOT advance — the next pass re-reports these rows so the UI
        // never shows a duplicate-only pull as green/empty.
        return Ok(());
    }

    if !seq_mode && let Some(newest) = kept_newest {
        let _guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        write_watermark(store, pull_key, newest)?;
    }
    Ok(())
}

fn kept_newest_observed_at(
    orders: &[CloudPushOrder],
    histories: &[CloudPushHistory],
    gold: &[CloudPushGold],
) -> Option<i64> {
    orders
        .iter()
        .map(|row| row.observed_at)
        .chain(histories.iter().map(|row| row.observed_at))
        .chain(gold.iter().map(|row| row.observed_at))
        .max()
}

/// Namespace a pulled row's `source` so the local queries can tell it apart
/// from a local capture and the push filter skips it (no echo loop).
pub fn cloud_source(device: &str, original: &str) -> String {
    let short: String = device.chars().take(8).collect();
    if original.starts_with("cloud") {
        original.to_string()
    } else {
        format!("cloud:{short}:{original}")
    }
}

/// The identity used to filter our own echo out of a pull (Phase 1.1 / 1.2).
///
/// `device_id` is this install's random id and `password_key` is
/// `sha256(password)` (the gate). A row is our own echo when its `device`
/// matches either:
/// - the per-install id (what an upgraded server stamps from `p_device`), or
/// - the password hash, which is all a pre-Phase-1 server (or an old client's
///   row) could stamp. Rows from the shared password are still ours.
///
/// This is what lets N players sharing one password see each other: two PCs
/// with the same password have the same `password_key` but different ids, and
/// neither id matches the other's rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceIdentity {
    pub device_id: String,
    pub password_key: String,
}

impl DeviceIdentity {
    /// Whether a row's `device` is this install's own echo.
    #[must_use]
    pub fn is_own(&self, device: &str) -> bool {
        device == self.device_id || (!self.password_key.is_empty() && device == self.password_key)
    }
}

/// Convert a `cloud_pull` response into local store rows (namespacing each
/// order's `source`) and how many rows were dropped as our own echo (E1.6 /
/// E2.3). Shared by the sync worker and the `cloud sync` CLI.
#[must_use]
pub fn pulled_rows_with_stats(
    pull: &CloudPull,
    identity: &DeviceIdentity,
) -> (
    Vec<CloudPushOrder>,
    Vec<CloudPushHistory>,
    Vec<CloudPushGold>,
    usize,
) {
    let mut own = 0usize;
    let mut keep = |device: &str| {
        if identity.is_own(device) {
            own += 1;
            false
        } else {
            true
        }
    };
    let orders = pull
        .orders
        .iter()
        .filter(|row| keep(&row.device))
        .map(|row| CloudPushOrder {
            server_id: row.server_id,
            order_id: row.order_id,
            item_type_id: row.item_type_id.clone(),
            item_group_type_id: row.item_group_type_id.clone(),
            location_id: row.location_id.clone(),
            quality_level: row.quality_level,
            enchantment_level: row.enchantment_level,
            unit_price_silver: row.unit_price_silver,
            amount: row.amount,
            auction_type: row.auction_type.clone(),
            expires: row.expires.clone(),
            source: cloud_source(&row.device, &row.source),
            observed_at: row.observed_at,
            snapshot_hash: row.snapshot_hash.clone(),
        })
        .collect();
    let histories = pull
        .histories
        .iter()
        .filter(|row| keep(&row.device))
        .map(|row| CloudPushHistory {
            server_id: row.server_id,
            albion_id: row.albion_id,
            location_id: row.location_id.clone(),
            quality_level: row.quality_level,
            timescale: row.timescale,
            item_amount: row.item_amount,
            silver_amount: row.silver_amount,
            timestamp: row.ts,
            snapshot_hash: row.snapshot_hash.clone(),
            observed_at: row.observed_at,
        })
        .collect();
    let gold = pull
        .gold
        .iter()
        .filter(|row| keep(&row.device))
        .map(|row| CloudPushGold {
            server_id: row.server_id,
            timestamp: row.ts,
            price: row.price,
            observed_at: row.observed_at,
        })
        .collect();
    (orders, histories, gold, own)
}

/// Convert a `cloud_pull` response into the partner rows only (drops our own
/// echo), keeping the `own` count out of the return value.
#[must_use]
pub fn pulled_rows(
    pull: &CloudPull,
    identity: &DeviceIdentity,
) -> (
    Vec<CloudPushOrder>,
    Vec<CloudPushHistory>,
    Vec<CloudPushGold>,
) {
    let (orders, histories, gold, _own) = pulled_rows_with_stats(pull, identity);
    (orders, histories, gold)
}

/// Read a sync watermark. A missing key means "start from 0"; a store read
/// error is propagated so the pass aborts instead of re-pulling or re-pushing
/// everything from scratch.
fn read_watermark(store: &Store, key: &str) -> Result<i64, SyncError> {
    match store.get_meta(key) {
        Ok(Some(value)) => match value.parse::<i64>() {
            Ok(value) => Ok(value),
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    key,
                    value = %value,
                    message = "watermark_unreadable"
                );
                Ok(0)
            }
        },
        Ok(None) => Ok(0),
        Err(error) => Err(store_step("read watermark", error)),
    }
}

/// Read a per-server watermark, seeding it from the legacy unsuffixed key on
/// first use after upgrade (0.4). Once the suffixed key exists it is
/// authoritative; a legacy value is copied over and rewritten, so a server
/// switch never inherits the previous server's cursor.
fn read_server_watermark(store: &Store, key: &str, legacy_key: &str) -> Result<i64, SyncError> {
    if let Ok(Some(value)) = store.get_meta(key) {
        return match value.parse::<i64>() {
            Ok(value) => Ok(value),
            Err(error) => {
                tracing::warn!(
                    error = %error,
                    key,
                    value = %value,
                    message = "watermark_unreadable"
                );
                Ok(0)
            }
        };
    }
    let legacy = read_watermark(store, legacy_key)?;
    if legacy > 0 {
        store
            .set_meta(key, &legacy.to_string())
            .map_err(|error| store_step("persist watermark", error))?;
    }
    Ok(legacy)
}

/// Persist a sync watermark, never moving it backwards. Errors are propagated
/// so a failed write aborts the pass instead of looping on the same rows.
fn write_watermark(store: &Store, key: &str, value: i64) -> Result<(), SyncError> {
    let current = match store.get_meta(key) {
        Ok(Some(raw)) => raw.parse::<i64>().unwrap_or(0),
        Ok(None) => 0,
        Err(error) => return Err(store_step("read watermark before updating", error)),
    };
    if value <= current {
        return Ok(());
    }
    store
        .set_meta(key, &value.to_string())
        .map_err(|error| store_step("persist watermark", error))
}

fn now_millis() -> i64 {
    unix_millis(std::time::SystemTime::now())
}

/// Classify a store failure with the step that hit it. A busy/locked store is
/// transient (another writer held the lock past the busy timeout); any other
/// store error is reported as generic so the pass log names the step.
fn store_step(step: &str, error: StoreError) -> SyncError {
    let kind = if error.is_busy() {
        SyncErrorKind::StoreBusy
    } else {
        SyncErrorKind::Other
    };
    let message = if error.is_busy() {
        format!("local store busy: {error}")
    } else {
        format!("local store: {error}")
    };
    SyncError::new(kind, step, message)
}

/// Classify a transport failure with the step that hit it (push batch / pull).
fn classify_cloud(error: CloudError, step: impl Into<String>) -> SyncError {
    let (kind, message) = match &error {
        CloudError::Unauthorized => (
            SyncErrorKind::Auth,
            "wrong password or revoked device".to_string(),
        ),
        CloudError::Status { .. } => (SyncErrorKind::Server, format!("server error: {error}")),
        CloudError::Http(inner) => {
            let kind = if inner.is_timeout() || inner.is_connect() || inner.is_request() {
                SyncErrorKind::Network
            } else {
                // A decode/body error on an HTTP response is still a transport
                // failure from the caller's point of view unless it carries a
                // status; treat as network so the status line escalates.
                SyncErrorKind::Network
            };
            (kind, format!("network: {error}"))
        }
        CloudError::Decode(_) => (SyncErrorKind::Server, format!("decode: {error}")),
    };
    SyncError::new(kind, step, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cloud_source_is_namespaced_and_idempotent() {
        let first = cloud_source("dd81ca61fb57a4ff", "offers");
        assert_eq!(first, "cloud:dd81ca61:offers");
        assert_eq!(cloud_source("dd81ca61fb57a4ff", &first), first);
    }

    #[test]
    fn stats_totals_add_up() {
        let stats = SyncStats {
            selected_orders: 2,
            selected_histories: 1,
            selected_gold: 3,
            pushed_orders: 2,
            pushed_histories: 1,
            pushed_gold: 3,
            pulled_orders: 4,
            pulled_histories: 0,
            pulled_gold: 1,
            ..SyncStats::default()
        };
        assert_eq!(stats.pushed(), 6);
        assert_eq!(stats.selected(), 6);
        assert_eq!(stats.pulled(), 5);
        assert_eq!(stats.pulled_total(), 5);
    }

    #[test]
    fn write_watermark_never_moves_backwards() {
        let store = Store::open_in_memory().expect("open");
        write_watermark(&store, &push_watermark_key(config().server), 500).unwrap();
        assert_eq!(
            read_watermark(&store, &push_watermark_key(config().server)).unwrap(),
            500
        );

        write_watermark(&store, &push_watermark_key(config().server), 100).unwrap();
        assert_eq!(
            read_watermark(&store, &push_watermark_key(config().server)).unwrap(),
            500,
            "an older watermark must not roll the cursor back"
        );

        write_watermark(&store, &push_watermark_key(config().server), 900).unwrap();
        assert_eq!(
            read_watermark(&store, &push_watermark_key(config().server)).unwrap(),
            900
        );
    }

    #[test]
    fn read_watermark_treats_missing_and_unreadable_keys_as_zero() {
        let store = Store::open_in_memory().expect("open");
        assert_eq!(
            read_watermark(&store, &push_watermark_key(config().server)).unwrap(),
            0
        );
        store
            .set_meta(&push_watermark_key(config().server), "not-a-number")
            .unwrap();
        assert_eq!(
            read_watermark(&store, &push_watermark_key(config().server)).unwrap(),
            0
        );
    }

    #[test]
    fn passes_are_serialized_by_the_process_lock() {
        // Other tests in this binary take PASS_LOCK too; take it exclusively,
        // then prove a second thread cannot enter and that it frees on drop.
        let guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let acquired = std::thread::scope(|scope| {
            scope.spawn(|| PASS_LOCK.try_lock().is_ok()).join().unwrap()
        });
        assert!(
            !acquired,
            "a second pass must not enter while one is running"
        );
        drop(guard);
        let reacquired = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        drop(reacquired);
    }

    fn partner_order(observed_at: i64) -> crate::payload::CloudOrder {
        crate::payload::CloudOrder {
            device: "partner-device".to_string(),
            server_id: 2,
            order_id: 42,
            item_type_id: "T4_BAG".to_string(),
            item_group_type_id: None,
            location_id: "3005".to_string(),
            quality_level: 1,
            enchantment_level: 0,
            unit_price_silver: 500,
            amount: 1,
            auction_type: "offer".to_string(),
            expires: None,
            source: "offers".to_string(),
            observed_at,
            snapshot_hash: format!("h-{observed_at}"),
        }
    }

    #[test]
    fn ingest_pull_writes_rows_advances_watermark_and_wakes_the_ui() {
        let mut store = Store::open_in_memory().expect("open");
        let wake = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waker: Waker = {
            let wake = Arc::clone(&wake);
            Arc::new(move || {
                wake.fetch_add(1, Ordering::SeqCst);
            })
        };
        let pull = CloudPull {
            orders: vec![partner_order(9_000)],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        };
        let identity = test_identity();
        let mut state = PassState {
            stats: SyncStats::default(),
            report: PassReport {
                pull_rows_returned: 1,
                ..PassReport::default()
            },
            push_reason: None,
            pull_reason: None,
            waker: Some(&waker),
            server: config().server,
            identity: &identity,
            pull_key: pull_key_for_test(),
            pull_seq_key: pull_seq_key_for_test(),
        };
        ingest_pull(&mut store, &pull, &mut state, false).unwrap();
        assert_eq!(state.stats.pulled_orders, 1);
        assert_eq!(
            wake.load(Ordering::SeqCst),
            1,
            "a pull that writes wakes the UI"
        );
        assert_eq!(read_watermark(&store, &pull_key_for_test()).unwrap(), 9_000);

        // Re-ingesting the same pull inserts nothing and must not wake again.
        // E1.7: a duplicate-only pull must not advance the watermark.
        let mut state = PassState {
            stats: SyncStats::default(),
            report: PassReport {
                pull_rows_returned: 1,
                ..PassReport::default()
            },
            push_reason: None,
            pull_reason: None,
            waker: Some(&waker),
            server: config().server,
            identity: &identity,
            pull_key: pull_key_for_test(),
            pull_seq_key: pull_seq_key_for_test(),
        };
        ingest_pull(&mut store, &pull, &mut state, false).unwrap();
        assert_eq!(state.stats.pulled_orders, 0);
        assert_eq!(wake.load(Ordering::SeqCst), 1);
        assert_eq!(
            read_watermark(&store, &pull_key_for_test()).unwrap(),
            9_000,
            "duplicate-only pull leaves the watermark where it was"
        );
    }

    fn pull_key_for_test() -> String {
        pull_watermark_key(config().server)
    }

    fn pull_seq_key_for_test() -> String {
        pull_seq_key(config().server)
    }

    fn test_identity() -> DeviceIdentity {
        DeviceIdentity {
            device_id: "test-device-id".to_string(),
            password_key: "test-password-key".to_string(),
        }
    }

    /// Mock ingest behaviour for [`FakeTransport`].
    #[derive(Clone, Copy, Default, Debug)]
    enum AckMode {
        /// Echo the exact counts (the upgraded server, 0.2).
        #[default]
        Echo,
        /// Return no counts at all (old server, `E1.3`).
        Unknown,
        /// Store fewer rows than sent (partial ack, `E1.2`).
        Partial(usize),
        /// Store nothing (`E1.1`).
        Zero,
    }

    #[derive(Default)]
    struct FakeTransport {
        ingests: Mutex<Vec<usize>>,
        pulls: Mutex<Vec<CloudPull>>,
        ingest_error: Mutex<Option<CloudError>>,
        pull_error: Mutex<Option<CloudError>>,
        pull_since: Mutex<Vec<i64>>,
        pull_since_seq: Mutex<Vec<i64>>,
        pull_limits: Mutex<Vec<usize>>,
        ack_mode: Mutex<AckMode>,
        /// Device ids supplied to ingest/pull (Phase 1.1), for assertions.
        ingest_devices: Mutex<Vec<String>>,
        pull_devices: Mutex<Vec<String>>,
    }

    impl FakeTransport {
        fn with_pull(pull: CloudPull) -> Self {
            let transport = Self::default();
            transport.pulls.lock().unwrap().push(pull);
            transport
        }

        /// A transport that serves a seq-paginated server: rows are handed out
        /// in pages of `limit`, starting after `since_seq`, and the page that
        /// runs out returns `next_seq = None` only when the caller sent
        /// `p_since_seq >= last_seq` (the short/empty page).
        fn with_seq_pages(pages: Vec<CloudPull>) -> Self {
            let transport = Self::default();
            // Reverse so pop() yields them in order.
            *transport.pulls.lock().unwrap() = pages.into_iter().rev().collect();
            transport
        }

        fn total_ingested(&self) -> usize {
            self.ingests.lock().unwrap().iter().sum()
        }

        fn set_ack_mode(&self, mode: AckMode) {
            *self.ack_mode.lock().unwrap() = mode;
        }
    }

    impl CloudTransport for FakeTransport {
        fn ingest(
            &self,
            _key: &str,
            device: &str,
            rows: &[CloudRow],
        ) -> Result<IngestOutcome, CloudError> {
            self.ingest_devices.lock().unwrap().push(device.to_string());
            if let Some(error) = self.ingest_error.lock().unwrap().take() {
                self.ingests.lock().unwrap().push(rows.len());
                return Err(error);
            }
            self.ingests.lock().unwrap().push(rows.len());
            let (o, h, g) = count_kinds(rows);
            let mode = *self.ack_mode.lock().unwrap();
            let ack = match mode {
                AckMode::Echo => crate::client::IngestAck {
                    orders: Some(o),
                    histories: Some(h),
                    gold: Some(g),
                },
                AckMode::Unknown => crate::client::IngestAck::default(),
                AckMode::Partial(stored) => {
                    let take = stored.min(o + h + g);
                    let orders = o.min(take);
                    let histories = h.min(take - orders);
                    let gold = g.min(take - orders - histories);
                    crate::client::IngestAck {
                        orders: Some(orders),
                        histories: Some(histories),
                        gold: Some(gold),
                    }
                }
                AckMode::Zero => crate::client::IngestAck {
                    orders: Some(0),
                    histories: Some(0),
                    gold: Some(0),
                },
            };
            Ok(IngestOutcome { ack })
        }

        fn pull(
            &self,
            _key: &str,
            device: &str,
            _server: ServerId,
            since: i64,
            since_seq: i64,
            limit: usize,
        ) -> Result<CloudPull, CloudError> {
            self.pull_devices.lock().unwrap().push(device.to_string());
            self.pull_since.lock().unwrap().push(since);
            self.pull_since_seq.lock().unwrap().push(since_seq);
            self.pull_limits.lock().unwrap().push(limit);
            if let Some(error) = self.pull_error.lock().unwrap().take() {
                return Err(error);
            }
            Ok(self.pulls.lock().unwrap().pop().unwrap_or_default())
        }
    }

    fn temp_db_path(tag: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!(
            "albion-rust-sync-{tag}-{}-{}.sqlite",
            std::process::id(),
            now_millis()
        ));
        let _ = std::fs::remove_file(&path);
        path
    }

    fn seed_local_order(db_path: &Path, order_id: i64, observed_at: i64) {
        use albion_rust_albion::{
            AuctionSource, MarketOrder, MarketOrdersObservation, Observation,
        };
        let mut store = Store::open(db_path).expect("open");
        let observation = Observation::MarketOrders(MarketOrdersObservation {
            source: AuctionSource::Offers,
            server_id: Some(ServerId::Asia),
            location_id: "3005".to_string(),
            context: None,
            snapshot_hash: format!("snap-{order_id}"),
            orders: vec![MarketOrder {
                id: order_id,
                item_type_id: "T4_BAG".to_string(),
                location_id: Some("3005".to_string()),
                unit_price_silver: 100,
                amount: 5,
                auction_type: "offer".to_string(),
                ..MarketOrder::default()
            }],
        });
        store
            .insert_observations(&[observation], observed_at)
            .unwrap();
    }

    fn open_gate() -> Gate {
        use albion_rust_core::config::CloudConfig;
        Gate::from_config(&CloudConfig {
            enabled: true,
            password: "hunter2".to_string(),
        })
    }

    fn config() -> SyncConfig {
        SyncConfig::default()
    }

    #[test]
    fn a_pass_pushes_local_rows_advances_the_watermark_and_reports_changed() {
        let db_path = temp_db_path("push");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        let mut gate = open_gate();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(outcome.stats.pushed_orders, 1);
        assert_eq!(outcome.push_watermark_after, 5_000);
        assert!(outcome.changed);
        assert_eq!(transport.total_ingested(), 1);
        assert_eq!(report.rows_selected, 1);
        assert_eq!(report.push_batches, 1);
        assert!(report.empty_reason.is_none());
        assert_eq!(
            read_watermark(
                &Store::open(&db_path).unwrap(),
                &push_watermark_key(config().server)
            )
            .unwrap(),
            5_000
        );
        let pending = Store::open(&db_path)
            .unwrap()
            .cloud_pending_counts(2, 5_000)
            .unwrap();
        assert_eq!(pending.total(), 0);
        let _ = std::fs::remove_file(&db_path);
    }

    #[test]
    fn an_empty_pass_records_the_reason_and_pushes_nothing() {
        let db_path = temp_db_path("empty");
        Store::open(&db_path).expect("open");
        let transport = FakeTransport::default();
        let mut gate = open_gate();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert!(!outcome.changed);
        assert_eq!(outcome.stats.pushed(), 0);
        assert_eq!(outcome.stats.pulled(), 0);
        let reason = report.empty_reason.as_deref().unwrap_or("");
        assert!(reason.contains("push selected 0"), "reason: {reason}");
        assert!(reason.contains("pull returned 0"), "reason: {reason}");
        let _ = std::fs::remove_file(&db_path);
    }

    #[test]
    fn a_failed_push_leaves_the_watermark_untouched_and_classifies_as_network() {
        let db_path = temp_db_path("fail");
        seed_local_order(&db_path, 1, 7_000);
        let transport = FakeTransport::default();
        *transport.ingest_error.lock().unwrap() = Some(CloudError::Status {
            status: 503,
            body: "down".to_string(),
        });
        let mut gate = open_gate();
        let error = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap_err();
        assert_eq!(error.kind, SyncErrorKind::Server);
        assert_eq!(error.step, "push batch 1/1");
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            read_watermark(&store, &push_watermark_key(config().server)).unwrap(),
            0
        );
        let pending = store.cloud_pending_counts(2, 0).unwrap();
        assert_eq!(
            pending.orders, 1,
            "pending count is available for retry log"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    #[test]
    fn an_unauthorized_push_is_reported_as_a_rejected_gate_outcome() {
        let db_path = temp_db_path("auth");
        seed_local_order(&db_path, 1, 7_000);
        let transport = FakeTransport::default();
        *transport.ingest_error.lock().unwrap() = Some(CloudError::Unauthorized);
        let mut gate = open_gate();
        let (outcome, _report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(outcome.state, GateState::Rejected);
        assert_eq!(gate.state(), GateState::Rejected);
        let _ = std::fs::remove_file(&db_path);
    }

    #[test]
    fn a_pull_that_lands_rows_wakes_the_ui() {
        let db_path = temp_db_path("wake");
        Store::open(&db_path).expect("open");
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![partner_order(12_000)],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let wake = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waker: Waker = {
            let wake = Arc::clone(&wake);
            Arc::new(move || {
                wake.fetch_add(1, Ordering::SeqCst);
            })
        };
        let mut gate = open_gate();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            Some(&waker),
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(outcome.stats.pulled_orders, 1);
        assert_eq!(report.pull_rows_returned, 1);
        assert_eq!(report.pull_rows_own_device, 0);
        assert_eq!(wake.load(Ordering::SeqCst), 1);
        let _ = std::fs::remove_file(&db_path);
    }

    #[test]
    fn an_own_device_or_duplicate_pull_is_reported_as_filtered_not_moved() {
        let db_path = temp_db_path("own");
        let store = Store::open(&db_path).expect("open");
        let device = ensure_device_id(&store).unwrap();
        drop(store);
        let mut gate = open_gate();
        let mut own = partner_order(13_000);
        // Phase 1.1: our own row is stamped with our per-install device id.
        own.device = device;
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![own],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(outcome.stats.pulled(), 0);
        assert_eq!(report.pull_rows_returned, 1);
        assert_eq!(report.pull_rows_own_device, 1);
        assert_eq!(report.pull_rows_duplicate, 0);
        assert!(
            !outcome.changed,
            "an own-device-only pull must not be reported as a changed/successful pass"
        );
        assert!(!report.changed);
        let reason = report.empty_reason.as_deref().unwrap_or("");
        assert!(reason.contains("all own-device"), "reason: {reason}");
        let _ = std::fs::remove_file(&db_path);
    }

    /// Phase 4 regression lock: a pull made entirely of rows we already have
    /// (duplicates that inserted nothing) is reported as filtered-out, not as a
    /// success, and leaves `changed` false.
    #[test]
    fn a_duplicate_only_pull_is_reported_as_filtered_not_moved() {
        let db_path = temp_db_path("dup-pull");
        let mut gate = open_gate();
        let pull = CloudPull {
            orders: vec![partner_order(14_000)],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        };
        let transport = FakeTransport::with_pull(pull);
        let (first, first_report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(first.stats.pulled_orders, 1, "partner row lands once");
        assert_eq!(first_report.pull_rows_returned, 1);

        // Same rows pulled again: the duplicate filter leaves nothing to
        // insert, and the fake hands the same rows back regardless of `since`.
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![partner_order(14_000)],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let (second, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(second.stats.pulled(), 0);
        assert_eq!(report.pull_rows_returned, 1);
        assert_eq!(report.pull_rows_duplicate, 1);
        assert!(!second.changed, "duplicate-only pull is not a success");
        let reason = report.empty_reason.as_deref().unwrap_or("");
        assert!(
            reason.contains("all duplicates or own-device"),
            "reason: {reason}"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// Phase 2: a pull of a row that already exists locally with a *newer*
    /// stamp is an upsert — it refreshes `last_seen_at`, reports the row as
    /// updated (not inserted), leaves no duplicate, and marks the pass as
    /// changed. A later re-pull of the same row is a duplicate again.
    #[test]
    fn a_re_pulled_row_advances_last_seen_at_without_duplicating() {
        let db_path = temp_db_path("phase2-upsert");
        let mut gate = open_gate();
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![partner_order(30_000)],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let (first, first_report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(first.stats.pulled_orders, 1);
        assert_eq!(first.stats.pulled_orders_updated, 0);
        assert_eq!(first_report.pull_rows_returned, 1);

        // Same snapshot (same order id + snapshot hash) re-pulled with a newer
        // observation stamp: Phase 2 refreshes the row instead of dropping it.
        let mut refreshed = partner_order(31_000);
        refreshed.snapshot_hash = format!("h-{}", 30_000);
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![refreshed.clone()],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let (second, second_report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(second.stats.pulled_orders, 0, "no duplicate inserted");
        assert_eq!(second.stats.pulled_orders_updated, 1, "refresh counted");
        assert_eq!(second_report.pull_rows_duplicate, 0);
        assert!(second.changed, "an upsert moves freshness, so it changed");
        let store = Store::open(&db_path).unwrap();
        assert_eq!(store.order_count(), 1, "one row, no duplicate");
        let slice = store.latest_orders("T4_BAG", Some("3005")).unwrap();
        assert_eq!(slice.len(), 1);
        assert_eq!(
            slice[0].last_seen_at, 31_000,
            "the pull advanced the row's freshness"
        );

        // Re-pulling the exact same snapshot again is a duplicate: nothing to
        // update, reported as filtered, not a change.
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![refreshed],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let (third, third_report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(third.stats.pulled(), 0);
        assert_eq!(third.stats.pulled_updated(), 0);
        assert_eq!(third_report.pull_rows_duplicate, 1);
        assert!(!third.changed, "an identical re-pull is not a change");
        let _ = std::fs::remove_file(&db_path);
    }

    /// 3.5 real-time contract: a store write must reach a push within one wake
    /// cycle, not the 60 s idle tick. The worker waits on the nudge condvar;
    /// `SyncHandle::notify` makes `wait_for_nudge` return immediately with
    /// [`Trigger::StoreWrite`].
    #[test]
    fn a_store_write_wakes_the_worker_with_the_store_write_trigger() {
        let db_path = temp_db_path("realtime");
        seed_local_order(&db_path, 1, 9_000);
        let transport = Arc::new(FakeTransport::default());
        let handle = SyncHandle::default();
        let notifier = handle.clone();
        let started = Instant::now();
        let notify_thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            notifier.notify();
        });
        let trigger = wait_for_nudge_shared(&handle, Duration::from_secs(60));
        notify_thread.join().unwrap();
        assert_eq!(trigger, Trigger::StoreWrite);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a store write must not wait for the idle tick"
        );

        let mut gate = open_gate();
        let (outcome, _report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            transport.as_ref(),
            None,
            trigger,
        )
        .unwrap();
        assert_eq!(outcome.stats.pushed_orders, 1);
        assert_eq!(transport.total_ingested(), 1);
        let _ = std::fs::remove_file(&db_path);
    }

    /// Shared-handle variant of `wait_for_nudge` used by the real-time contract
    /// test so it exercises the same condvar path the worker uses.
    fn wait_for_nudge_shared(handle: &SyncHandle, timeout: Duration) -> Trigger {
        wait_for_nudge(handle, timeout)
    }

    // ---------------------------------------------------------------------
    // Phase 0 regression locks (`0.6`). Each test exercises one of the
    // failure modes that let the two PCs report a successful sync while no
    // row ever crossed the wire (RC-1..RC-3, RC-13, E1.1..E1.7, E1.13).
    // ---------------------------------------------------------------------

    /// E1.1 / RC-1: the server accepts `ok:true` but stores 0 rows. The push
    /// must NOT advance the watermark, must classify the pass as a server
    /// error, and pending rows must remain for the retry.
    #[test]
    fn a_push_that_stores_nothing_does_not_advance_the_watermark() {
        let db_path = temp_db_path("ack-zero");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        transport.set_ack_mode(AckMode::Zero);
        let mut gate = open_gate();
        let error = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .expect_err("a zero ack must fail the pass");
        assert_eq!(error.kind, SyncErrorKind::Server);
        assert!(
            error.message.contains("push_ack_zero"),
            "names the zero ack: {}",
            error.message
        );
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            read_watermark(&store, &push_watermark_key(config().server)).unwrap(),
            0,
            "the watermark must not move past rows the server did not store"
        );
        assert_eq!(
            store.cloud_pending_counts(2, 0).unwrap().orders,
            1,
            "the row is still pending for the next retry"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// E1.1: an ack of zero is a failed push, not a silent success.
    #[test]
    fn an_ack_of_zero_is_a_failed_push() {
        let db_path = temp_db_path("ack-zero-kind");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        transport.set_ack_mode(AckMode::Zero);
        let mut gate = open_gate();
        let _ = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap_err();
        let error = last_pass_error_for_test().expect("soft error recorded");
        assert_eq!(error.kind, SyncErrorKind::Server);
        assert!(error.step.starts_with("push batch 1/"));
        let _ = std::fs::remove_file(&db_path);
    }

    /// E1.2: the server stored a prefix of the batch. The watermark advances
    /// only to the stored prefix's newest stamp; the un-acked suffix retries.
    #[test]
    fn a_partial_ack_does_not_advance_past_the_unacked_suffix() {
        let db_path = temp_db_path("partial-ack");
        // Two orders, different stamps, one batch: only the first is stored.
        seed_local_order(&db_path, 1, 4_000);
        seed_local_order(&db_path, 2, 5_000);
        let transport = FakeTransport::default();
        transport.set_ack_mode(AckMode::Partial(1));
        let mut gate = open_gate();
        let error = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .expect_err("a partial ack must surface as a failure");
        assert_eq!(error.kind, SyncErrorKind::Server);
        assert!(
            error.message.contains("push_partial_ack"),
            "names the partial ack: {}",
            error.message
        );
        let store = Store::open(&db_path).unwrap();
        let watermark = read_watermark(&store, &push_watermark_key(config().server)).unwrap();
        assert!(
            watermark <= 4_000,
            "watermark must stay behind the un-acked suffix (got {watermark})"
        );
        assert_eq!(
            store.cloud_pending_counts(2, watermark).unwrap().orders,
            1,
            "the un-acked row is still pending"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// E1.3: an old server returns only `{ok:true}`. The push must advance
    /// (no counts to gate on) but mark the outcome unverified.
    #[test]
    fn an_unknown_ack_advances_optimistically_and_is_marked_unverified() {
        let db_path = temp_db_path("ack-unknown");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        transport.set_ack_mode(AckMode::Unknown);
        let mut gate = open_gate();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert!(
            report.push_ack_unknown,
            "the pass records the unverified push"
        );
        assert!(outcome.changed);
        assert_eq!(outcome.push_watermark_after, 5_000);
        let _ = std::fs::remove_file(&db_path);
    }

    /// E1.6: a pull made entirely of our own echoes must not leave rows to
    /// re-fetch forever — it advances the cursor because they are local.
    #[test]
    fn a_pull_of_only_own_device_advances_the_pull_watermark() {
        let db_path = temp_db_path("own-advance");
        let store = Store::open(&db_path).expect("open");
        let device = ensure_device_id(&store).unwrap();
        drop(store);
        let mut gate = open_gate();
        let mut own = partner_order(13_000);
        own.device = device;
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![own],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let _ = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            read_watermark(&store, &pull_key_for_test()).unwrap(),
            13_000,
            "own-device rows are local; the cursor may move past them"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// E1.7: a pull of rows that are all already stored locally must not move
    /// the pull watermark.
    #[test]
    fn a_pull_of_only_filtered_rows_does_not_move_the_pull_watermark() {
        let db_path = temp_db_path("filtered-no-move");
        let mut gate = open_gate();
        let pull = CloudPull {
            orders: vec![partner_order(14_000)],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        };
        // First pass lands the row and sets the watermark.
        let transport = FakeTransport::with_pull(pull.clone());
        run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            read_watermark(&store, &pull_key_for_test()).unwrap(),
            14_000
        );
        drop(store);

        // Second pass: the fake hands back the same rows again (a duplicate)
        // plus a row it already holds; nothing is inserted, so the cursor
        // must not move.
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![partner_order(14_000)],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let (_, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(report.pull_rows_duplicate, 1, "the row was a duplicate");
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            read_watermark(&store, &pull_key_for_test()).unwrap(),
            14_000,
            "a duplicate-only pull must not advance the cursor"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// RC-13 / 0.5: a batch boundary that lands inside a timestamp must carry
    /// the same-stamp tail into the next iteration rather than lose it behind
    /// an exclusive `>` cursor.
    #[test]
    fn a_watermark_tie_does_not_lose_the_rest_of_a_snapshot() {
        let db_path = temp_db_path("tie");
        // ROW_BATCH + 10 rows share one observed_at, so the first batch splits
        // the timestamp.
        let total = crate::payload::ROW_BATCH + 10;
        let stamp = 50_000;
        for order_id in 0..(total as i64) {
            seed_local_order(&db_path, order_id + 1, stamp);
        }
        let transport = FakeTransport::default();
        let mut gate = open_gate();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(
            outcome.stats.pushed_orders, total,
            "every row at the shared timestamp is pushed"
        );
        assert_eq!(
            transport.total_ingested(),
            total,
            "no row is dropped at the batch boundary"
        );
        assert_eq!(report.rows_acknowledged, total, "all rows acknowledged");
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            read_watermark(&store, &push_watermark_key(config().server)).unwrap(),
            stamp
        );
        assert_eq!(
            store.cloud_pending_counts(2, stamp).unwrap().orders,
            0,
            "no row is left pending at the tie"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// E1.13 / 0.4: watermarks are per server; a server switch must not
    /// inherit the previous server's cursor.
    #[test]
    fn watermarks_are_per_server_and_switch_does_not_inherit() {
        let db_path = temp_db_path("per-server");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        let mut gate = open_gate();
        let asia = SyncConfig {
            server: ServerId::Asia,
            ..config()
        };
        run_pass(
            &db_path,
            &asia,
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            read_watermark(&store, &push_watermark_key(ServerId::Asia)).unwrap(),
            5_000
        );
        assert_eq!(
            read_watermark(&store, &push_watermark_key(ServerId::Europe)).unwrap(),
            0,
            "west must not inherit asia's cursor"
        );

        // The legacy unsuffixed key seeds the current server only once.
        let legacy_db = temp_db_path("legacy-seed");
        let legacy_store = Store::open(&legacy_db).unwrap();
        legacy_store
            .set_meta(PUSH_WATERMARK_KEY_LEGACY, "1234")
            .unwrap();
        assert_eq!(
            read_server_watermark(
                &legacy_store,
                &push_watermark_key(ServerId::Asia),
                PUSH_WATERMARK_KEY_LEGACY
            )
            .unwrap(),
            1_234
        );
        assert_eq!(
            legacy_store
                .get_meta(&push_watermark_key(ServerId::Asia))
                .unwrap()
                .as_deref(),
            Some("1234"),
            "the legacy cursor is rewritten to the server-scoped key"
        );
        assert_eq!(
            read_server_watermark(
                &legacy_store,
                &push_watermark_key(ServerId::Europe),
                PUSH_WATERMARK_KEY_LEGACY
            )
            .unwrap(),
            1_234,
            "a different server still seeds from legacy on first use"
        );
        drop(legacy_store);
        let _ = std::fs::remove_file(&legacy_db);
        let _ = std::fs::remove_file(&db_path);
    }

    /// Phase 1.6 / E4.5: a pulled row for another game server is skipped and
    /// counted, never inserted into the active server's local table.
    #[test]
    fn a_pull_row_for_another_server_is_skipped_and_counted() {
        let db_path = temp_db_path("foreign-server");
        Store::open(&db_path).expect("open");
        let mut gate = open_gate();
        let mut foreign = partner_order(15_000);
        foreign.server_id = i64::from(ServerId::Europe.numeric());
        foreign.order_id = 77;
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![foreign],
            histories: Vec::new(),
            gold: Vec::new(),
            ..CloudPull::default()
        });
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(report.pull_rows_returned, 1);
        assert_eq!(report.pull_rows_foreign_server, 1);
        assert_eq!(outcome.stats.pulled(), 0, "a foreign row is not inserted");
        let store = Store::open(&db_path).unwrap();
        assert_eq!(store.order_count(), 0);
        assert_eq!(
            read_watermark(&store, &pull_key_for_test()).unwrap(),
            0,
            "the cursor must not advance past a skipped foreign row"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// Phase 1.1: the first pass generates and persists a stable device id, and
    /// every later pass reuses it (E2.2).
    #[test]
    fn the_device_id_is_generated_once_and_reused() {
        let db_path = temp_db_path("device-id");
        Store::open(&db_path).expect("open");
        let transport = FakeTransport::default();
        let mut gate = open_gate();
        let (_, first) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        let first_id = first.device.clone().expect("device id recorded");
        assert!(first_id.len() >= 32);
        assert_ne!(
            first_id,
            gate.key(),
            "the password hash is the key, not the id"
        );
        let store = Store::open(&db_path).unwrap();
        assert_eq!(
            store
                .get_meta(crate::gateway::DEVICE_ID_META_KEY)
                .unwrap()
                .as_deref(),
            Some(first_id.as_str())
        );

        // Second pass reuses the same id; ingest and pull both carry it.
        let (_, second) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(second.device.as_deref(), Some(first_id.as_str()));
        assert!(
            transport
                .ingest_devices
                .lock()
                .unwrap()
                .iter()
                .all(|device| device == &first_id),
            "ingest must send the stable per-install device id"
        );
        assert!(
            transport
                .pull_devices
                .lock()
                .unwrap()
                .iter()
                .all(|device| device == &first_id),
            "pull must send the same device id"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// EF-2 / 1.8: the pass computes the pending count on its own open store
    /// (not by opening a second connection), so the worker can display it
    /// without a per-pass `Store::open`.
    #[test]
    fn pending_is_computed_without_reopening_the_store() {
        let db_path = temp_db_path("pending-in-pass");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        let mut gate = open_gate();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(
            report.pending,
            Some(CloudPending::default()),
            "the pass fills pending on its own connection"
        );
        assert_eq!(outcome.push_watermark_after, 5_000);
        let _ = std::fs::remove_file(&db_path);
    }

    // ---------------------------------------------------------------------
    // Phase 3: monotonic `ingest_seq` pull cursor, pagination and bounded
    // memory (3.2, 3.4, 3.5 / E4.6, E4.11).
    // ---------------------------------------------------------------------

    /// A `CloudPull` page of `count` partner rows, numbered from `first_id`
    /// with the given `observed_at`, and `next_seq`.
    fn page_of(count: usize, first_id: i64, observed_at: i64, next_seq: Option<i64>) -> CloudPull {
        let orders = (0..count)
            .map(|offset| {
                let mut row = partner_order(observed_at);
                row.order_id = first_id + offset as i64;
                row.snapshot_hash = format!("snap-{}", first_id + offset as i64);
                row
            })
            .collect();
        CloudPull {
            orders,
            histories: Vec::new(),
            gold: Vec::new(),
            next_seq,
        }
    }

    /// 3.4 / 3.5 / E4.6: a 1 100-row pull is served in 3 pages of 500 (500 +
    /// 500 + 100) and every row lands exactly once.
    #[test]
    fn a_pull_of_1100_rows_is_three_pages_and_lands_all_of_them() {
        let db_path = temp_db_path("three-pages");
        Store::open(&db_path).expect("open");
        let page1 = page_of(CLOUD_PULL_PAGE, 1, 100_000, Some(500));
        let page2 = page_of(CLOUD_PULL_PAGE, 501, 100_001, Some(1000));
        let page3 = page_of(100, 1001, 100_002, Some(1100));
        let transport = FakeTransport::with_seq_pages(vec![page1, page2, page3]);
        let mut gate = open_gate();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(
            report.pull_rows_returned, 1_100,
            "all three pages' rows were returned"
        );
        assert_eq!(outcome.stats.pulled_orders, 1_100, "every row landed");
        assert_eq!(
            *transport.pull_since_seq.lock().unwrap(),
            vec![0, 500, 1000],
            "each page asks after the previous page's next_seq"
        );
        assert!(
            transport
                .pull_limits
                .lock()
                .unwrap()
                .iter()
                .all(|&limit| limit == CLOUD_PULL_PAGE),
            "every page requests CLOUD_PULL_PAGE rows"
        );
        assert_eq!(
            transport.pull_since_seq.lock().unwrap().len(),
            3,
            "the short third page ends the loop (no fourth request)"
        );
        let store = Store::open(&db_path).unwrap();
        assert_eq!(store.order_count(), 1_100, "no row duplicated");
        assert_eq!(
            store
                .get_meta(&pull_seq_key(config().server))
                .unwrap()
                .as_deref(),
            Some("1100"),
            "the seq cursor advanced to the last page's next_seq"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// 3.3 / E4.11: a row whose `observed_at` is behind the legacy pull
    /// watermark still arrives, because the seq cursor — not `observed_at` —
    /// decides what is new. A skewed clock cannot make a fresh capture
    /// invisible.
    #[test]
    fn a_clock_skewed_row_behind_the_observed_at_watermark_still_arrives() {
        let db_path = temp_db_path("clock-skew");
        let store = Store::open(&db_path).expect("open");
        // Pretend the legacy observed_at watermark is already far ahead.
        write_watermark(&store, &pull_watermark_key(config().server), 999_999).unwrap();
        drop(store);
        // A row with an older observed_at but a fresh seq (1) arrives.
        let mut skewed = partner_order(500);
        skewed.snapshot_hash = "skewed-snap".to_string();
        let page = CloudPull {
            orders: vec![skewed],
            histories: Vec::new(),
            gold: Vec::new(),
            next_seq: Some(1),
        };
        let transport = FakeTransport::with_seq_pages(vec![page]);
        let mut gate = open_gate();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(report.pull_rows_returned, 1, "the skewed row is delivered");
        assert_eq!(
            outcome.stats.pulled_orders, 1,
            "an observed_at behind the watermark does not hide a fresh seq"
        );
        let store = Store::open(&db_path).unwrap();
        assert_eq!(store.order_count(), 1);
        assert_eq!(
            store
                .get_meta(&pull_seq_key(config().server))
                .unwrap()
                .as_deref(),
            Some("1"),
            "the seq cursor, not observed_at, tracks delivery"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// 3.4: a stalled page (the server keeps returning the same `next_seq`)
    /// terminates the loop instead of spinning forever, and logs why.
    #[test]
    fn a_stalled_page_terminates_the_pull_loop() {
        let db_path = temp_db_path("stalled-page");
        Store::open(&db_path).expect("open");
        // The server returns a full page but never advances its seq.
        let stalled = page_of(CLOUD_PULL_PAGE, 1, 50_000, Some(0));
        let transport =
            FakeTransport::with_seq_pages(vec![stalled.clone(), stalled.clone(), stalled]);
        let mut gate = open_gate();
        let result = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        );
        assert!(result.is_ok(), "a stalled page must not hang or error");
        let calls = transport.pull_since_seq.lock().unwrap().len();
        assert!(
            calls <= 2,
            "the loop stops after the repeated seq (got {calls} calls)"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// 3.3: after a page is delivered, asking again with the same `p_since_seq`
    /// (a replay) is handled by the server returning no rows; the client keeps
    /// its cursor so the next pass does not re-deliver the same page.
    #[test]
    fn a_replay_with_the_same_seq_does_not_re_deliver_rows() {
        let db_path = temp_db_path("seq-replay");
        Store::open(&db_path).expect("open");
        // First pass: one page carrying next_seq 4.
        let first = page_of(1, 1, 60_000, Some(4));
        let transport = FakeTransport::with_seq_pages(vec![first]);
        let mut gate = open_gate();
        run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        // Second pass: the server has nothing new after seq 4.
        let transport = FakeTransport::default();
        let (outcome, report) = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(report.pull_rows_returned, 0, "nothing new after seq 4");
        assert_eq!(outcome.stats.pulled(), 0, "no row re-delivered");
        assert_eq!(
            *transport.pull_since_seq.lock().unwrap(),
            vec![4],
            "the first page of the second pass asks after the stored seq"
        );
        let _ = std::fs::remove_file(&db_path);
    }

    // ---------------------------------------------------------------------
    // Phase 4: the per-pass record persisted in `meta.cloud_last_passes`
    // (4.1, 4.3, 4.8) and the truthful "last five passes" it feeds.
    // ---------------------------------------------------------------------

    /// Phase 4.8: five consecutive passes are persisted and read back, newest
    /// last, with the push/pull counts and watermarks the CLI and diagnostics
    /// show.
    #[test]
    fn last_five_passes_are_persisted_and_read_by_the_cli() {
        let db_path = temp_db_path("last-five-passes");
        Store::open(&db_path).expect("open");
        let mut gate = open_gate();
        // Each pass pulls one distinct row; use a long unique snapshot hash so
        // the persisted JSON stays under the 2 KB cap with five entries and the
        // test asserts the count bound rather than the byte cap.
        let long_hash = |index: i64| format!("snap-last-pass-{}-{}", std::process::id(), index);
        for index in 1..=6i64 {
            let transport = FakeTransport::with_pull(CloudPull {
                orders: vec![{
                    let mut row = partner_order(10_000 + index * 1_000);
                    row.order_id = 500 + index;
                    row.snapshot_hash = long_hash(index);
                    row
                }],
                histories: Vec::new(),
                gold: Vec::new(),
                ..CloudPull::default()
            });
            run_pass(
                &db_path,
                &config(),
                &mut gate,
                &transport,
                None,
                Trigger::Manual,
            )
            .unwrap();
        }
        let store = Store::open(&db_path).unwrap();
        let passes = read_last_passes(&store);
        assert!(
            (1..=CLOUD_LAST_PASSES_KEEP).contains(&passes.len()),
            "bounded at five (got {})",
            passes.len()
        );
        assert_eq!(
            passes.last().unwrap().pull_inserted,
            1,
            "the newest pass is last, with the pulled row counted"
        );
        assert!(
            passes.iter().all(|pass| pass.pull_returned == 1),
            "every persisted pass carries the pull count"
        );
        assert_eq!(
            passes.last().unwrap().device.as_str(),
            store
                .get_meta(DEVICE_ID_META_KEY)
                .unwrap()
                .as_deref()
                .unwrap(),
            "the record carries the per-install device id"
        );
        assert_eq!(
            passes.last().unwrap().trigger,
            "manual",
            "the record carries the trigger"
        );
        let raw = store
            .get_meta(CLOUD_LAST_PASSES_KEY)
            .unwrap()
            .expect("persisted");
        assert!(
            raw.len() <= CLOUD_LAST_PASSES_MAX_BYTES,
            "the persisted JSON stays bounded (got {} bytes)",
            raw.len()
        );
        let _ = std::fs::remove_file(&db_path);
    }

    /// Phase 4.8: the persisted record survives a restart — a fresh worker
    /// (and the CLI) reads it from `meta` before any new pass runs.
    #[test]
    fn the_persisted_record_is_readable_after_a_reopen() {
        let db_path = temp_db_path("reopen-passes");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        let mut gate = open_gate();
        run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::StoreWrite,
        )
        .unwrap();
        let store = Store::open(&db_path).unwrap();
        let passes = read_last_passes(&store);
        assert_eq!(passes.len(), 1);
        assert_eq!(passes[0].push_selected, 1);
        assert_eq!(passes[0].push_ack, 1);
        assert_eq!(passes[0].push_watermark_before, 0);
        assert_eq!(passes[0].push_watermark_after, 5_000);
        assert_eq!(passes[0].trigger, "store-write");
        assert_eq!(passes[0].pending, 0);
        let _ = std::fs::remove_file(&db_path);
    }

    /// Phase 4.1: the persisted record carries both watermarks before→after
    /// and the selected/acknowledged split, so a silent drop is visible.
    #[test]
    fn a_zero_ack_pass_records_selected_but_no_ack() {
        let db_path = temp_db_path("ack-zero-record");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        transport.set_ack_mode(AckMode::Zero);
        let mut gate = open_gate();
        let _ = run_pass(
            &db_path,
            &config(),
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap_err();
        let store = Store::open(&db_path).unwrap();
        let passes = read_last_passes(&store);
        let last = passes.last().expect("a failed pass still leaves a record");
        assert_eq!(last.push_selected, 1, "the row was selected");
        assert_eq!(last.push_ack, 0, "the server stored nothing");
        assert!(last.push_failed, "the record marks the failed push");
        assert_eq!(last.push_watermark_before, 0);
        assert_eq!(last.push_watermark_after, 0, "cursor did not move");
        assert_eq!(last.pending, 1, "the row is still pending for retry");
        let _ = std::fs::remove_file(&db_path);
    }

    // ---------------------------------------------------------------------
    // Phase 5: deterministic clock (5.2), blocked gate (5.5), migration.
    // ---------------------------------------------------------------------

    /// Phase 5.2: the pass clock is injected, so `finished_at` (and any other
    /// time-derived value) comes from `PassClock::Fixed`, never the wall clock.
    #[test]
    fn the_pass_clock_is_injected_not_the_wall_clock() {
        let db_path = temp_db_path("pass-clock");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        let mut gate = open_gate();
        let fixed_at = 1_700_000_000_123i64;
        let config = SyncConfig {
            clock: PassClock::Fixed(fixed_at),
            ..SyncConfig::default()
        };
        let (outcome, _report) = run_pass(
            &db_path,
            &config,
            &mut gate,
            &transport,
            None,
            Trigger::Manual,
        )
        .unwrap();
        assert_eq!(outcome.finished_at, fixed_at);
        let store = Store::open(&db_path).unwrap();
        let passes = read_last_passes(&store);
        assert_eq!(
            passes.last().unwrap().finished_at,
            fixed_at,
            "the persisted record carries the injected timestamp"
        );
        assert_ne!(fixed_at, now_millis());
        let _ = std::fs::remove_file(&db_path);
    }

    /// Phase 5.5 / E6.3: a blocked gate (cloud disabled or no password) must
    /// not open the store, call the transport, or write any cloud meta key.
    #[test]
    fn a_blocked_gate_makes_no_network_call_and_writes_no_cloud_meta() {
        use albion_rust_core::config::CloudConfig;

        let db_path = temp_db_path("blocked-gate");
        seed_local_order(&db_path, 1, 5_000);
        let transport = FakeTransport::default();
        let mut blocked = Gate::from_config(&CloudConfig {
            enabled: false,
            password: "hunter2".to_string(),
        });
        assert_eq!(blocked.state(), GateState::Blocked);
        let error = run_pass(
            &db_path,
            &config(),
            &mut blocked,
            &transport,
            None,
            Trigger::Manual,
        )
        .expect_err("a blocked gate must refuse the pass");
        assert_eq!(error.kind, SyncErrorKind::Auth);
        assert_eq!(
            transport.total_ingested(),
            0,
            "a blocked pass sends nothing"
        );
        assert!(transport.pulls.lock().unwrap().is_empty());
        let store = Store::open(&db_path).unwrap();
        assert!(
            store
                .get_meta(crate::gateway::DEVICE_ID_META_KEY)
                .unwrap()
                .is_none(),
            "a blocked pass must not seed a device id"
        );
        assert!(
            store
                .get_meta(&push_watermark_key(config().server))
                .unwrap()
                .is_none(),
            "a blocked pass must not write a push watermark"
        );
        assert!(
            store
                .get_meta(&pull_watermark_key(config().server))
                .unwrap()
                .is_none(),
            "a blocked pass must not write a pull watermark"
        );
        let _ = std::fs::remove_file(&db_path);
    }
}
