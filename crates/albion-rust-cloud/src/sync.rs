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

use crate::client::{CloudError, SupabaseClient};
use crate::gateway::{Gate, GateState};
use crate::payload::{CloudPull, CloudRow};

const PUSH_WATERMARK_KEY: &str = "cloud_push_watermark";
const PULL_WATERMARK_KEY: &str = "cloud_pull_watermark";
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
/// [`SupabaseClient`]).
pub trait CloudTransport: Send + Sync {
    fn ingest(&self, key: &str, rows: &[CloudRow]) -> Result<(), CloudError>;
    fn pull(&self, key: &str, server: ServerId, since: i64) -> Result<CloudPull, CloudError>;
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
    fn ingest(&self, key: &str, rows: &[CloudRow]) -> Result<(), CloudError> {
        self.runtime.block_on(self.client.ingest(key, rows))
    }

    fn pull(&self, key: &str, server: ServerId, since: i64) -> Result<CloudPull, CloudError> {
        self.runtime.block_on(self.client.pull(key, server, since))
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
}

impl Default for SyncConfig {
    fn default() -> Self {
        Self {
            server: ServerId::Asia,
            timeout: Duration::from_secs(30),
            idle_tick: IDLE_TICK,
        }
    }
}

/// Counts from one sync pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SyncStats {
    pub pushed_orders: usize,
    pub pushed_histories: usize,
    pub pushed_gold: usize,
    pub pulled_orders: usize,
    pub pulled_histories: usize,
    pub pulled_gold: usize,
}

impl SyncStats {
    #[must_use]
    pub fn pushed(&self) -> usize {
        self.pushed_orders + self.pushed_histories + self.pushed_gold
    }

    #[must_use]
    pub fn pulled(&self) -> usize {
        self.pulled_orders + self.pulled_histories + self.pulled_gold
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
    fn record_pass(&mut self, outcome: SyncOutcome, pending: CloudPending) {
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
        if outcome.stats.pushed() > 0 {
            self.last_pushed_at = Some(outcome.finished_at);
        }
        self.pending = pending;
        if outcome.state == GateState::Open && pending.total() > 0 && outcome.stats.pushed() == 0 {
            self.stalled_passes += 1;
        } else {
            self.stalled_passes = 0;
        }
    }

    /// Record a failed pass without discarding the previous counts, so the
    /// status line can show both the last good push/pull and the error.
    fn record_error(&mut self, error: &SyncError, pending: CloudPending) {
        if error.kind == SyncErrorKind::Auth {
            self.state = Some(GateState::Rejected);
        }
        self.last_error = Some(error.message.clone());
        self.last_error_kind = Some(error.kind);
        self.last_error_step = Some(error.step.clone());
        self.last_pass_at = Some(now_millis());
        self.pending = pending;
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
        let status = Arc::new(Mutex::new(WorkerStatus {
            running: true,
            state: Some(gate.state()),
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
            set_error(&status, &error, CloudPending::default());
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
            Ok(Ok((outcome, _report))) => {
                let pending = pending_for(&db_path, &config, outcome.push_watermark_after);
                let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
                guard.record_pass(outcome, pending);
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
                let pending = pending_for(&db_path, &config, current_push_watermark(&db_path));
                set_error(&status, &error, pending);
            }
            Err(panic) => {
                let message = format!("sync pass panicked: {}", panic_message(panic));
                tracing::error!(error = %message, "sync worker pass panicked");
                let error = SyncError::new(SyncErrorKind::Other, "sync pass", message);
                let pending = pending_for(&db_path, &config, current_push_watermark(&db_path));
                set_error(&status, &error, pending);
            }
        }
    }
    let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
    guard.running = false;
}

/// How many stalled passes (pending rows, nothing pushed) before the worker
/// logs a `warn!` and the UI escalates the status tone.
pub const STALL_WARN_PASSES: u32 = 3;

fn pending_for(db_path: &Path, config: &SyncConfig, push_watermark: i64) -> CloudPending {
    match Store::open(db_path) {
        Ok(store) => store
            .cloud_pending_counts(i64::from(config.server.numeric()), push_watermark)
            .unwrap_or_default(),
        Err(_) => CloudPending::default(),
    }
}

fn current_push_watermark(db_path: &Path) -> i64 {
    Store::open(db_path)
        .ok()
        .and_then(|store| store.get_meta(PUSH_WATERMARK_KEY).ok().flatten())
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0)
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

fn set_error(status: &Arc<Mutex<WorkerStatus>>, error: &SyncError, pending: CloudPending) {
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
    guard.record_error(error, pending);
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

/// Everything one pass did, for the per-pass log line.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PassReport {
    pub trigger: Option<Trigger>,
    pub server: i64,
    pub push_watermark_before: i64,
    pub push_watermark_after: i64,
    pub rows_selected: usize,
    pub push_batches: usize,
    pub pull_rows_returned: usize,
    pub pull_rows_own_device: usize,
    pub pull_rows_duplicate: usize,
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
    let _pass = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut report = PassReport {
        trigger: Some(trigger),
        server: i64::from(config.server.numeric()),
        ..PassReport::default()
    };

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
    report.push_watermark_before = read_watermark(&store, PUSH_WATERMARK_KEY)?;
    report.push_watermark_after = report.push_watermark_before;

    let mut stats = SyncStats::default();
    let mut push_reason = None;
    let pull_reason = None;

    match push(
        &mut store,
        config,
        gate,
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
            report_push(&report, &stats);
            return Ok((
                SyncOutcome {
                    stats,
                    state: GateState::Rejected,
                    finished_at: now_millis(),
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
    };
    match pull(&mut store, config, gate, transport, &mut state) {
        Ok(()) => {}
        Err(error) if error.kind == SyncErrorKind::Auth => {
            gate.observe(GateState::Rejected);
            state.report.duration_ms = started.elapsed().as_millis();
            state.report.empty_reason = Some("password rejected".to_string());
            report_push(&state.report, &state.stats);
            let stats = state.stats;
            let report = state.report;
            return Ok((
                SyncOutcome {
                    stats,
                    state: GateState::Rejected,
                    finished_at: now_millis(),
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
    report.duration_ms = started.elapsed().as_millis();
    report.changed = stats.pushed() > 0
        || stats.pulled() > 0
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
    }
    report_push(&report, &stats);

    Ok((
        SyncOutcome {
            stats,
            state: GateState::Open,
            finished_at: now_millis(),
            push_watermark_after: report.push_watermark_after,
            changed: report.changed,
        },
        report,
    ))
}

fn join_reasons(push: Option<String>, pull: Option<String>, pull_detail: Option<&str>) -> String {
    let push = push.unwrap_or_else(|| "push selected 0 rows".to_string());
    let pull = pull
        .or_else(|| pull_detail.map(str::to_string))
        .unwrap_or_else(|| "pull returned 0".to_string());
    format!("{push}; {pull}")
}

/// Emit the per-pass log line: `info` when something moved or a watermark
/// advanced, `debug` for an empty pass with the exact reason.
fn report_push(report: &PassReport, stats: &SyncStats) {
    let trigger = report.trigger.map_or("manual", Trigger::label);
    if report.changed {
        tracing::info!(
            trigger,
            server = report.server,
            push_watermark_before = report.push_watermark_before,
            push_watermark_after = report.push_watermark_after,
            rows_selected = report.rows_selected,
            push_batches = report.push_batches,
            pushed_orders = stats.pushed_orders,
            pushed_histories = stats.pushed_histories,
            pushed_gold = stats.pushed_gold,
            pulled_orders = stats.pulled_orders,
            pulled_histories = stats.pulled_histories,
            pulled_gold = stats.pulled_gold,
            pull_rows_returned = report.pull_rows_returned,
            pull_rows_own_device = report.pull_rows_own_device,
            pull_rows_duplicate = report.pull_rows_duplicate,
            duration_ms = report.duration_ms,
            "cloud sync pass"
        );
    } else {
        tracing::debug!(
            trigger,
            server = report.server,
            push_watermark_before = report.push_watermark_before,
            push_watermark_after = report.push_watermark_after,
            rows_selected = report.rows_selected,
            pull_rows_returned = report.pull_rows_returned,
            pull_rows_own_device = report.pull_rows_own_device,
            pull_rows_duplicate = report.pull_rows_duplicate,
            duration_ms = report.duration_ms,
            reason = report.empty_reason.as_deref().unwrap_or("nothing to do"),
            "cloud sync pass: nothing to do"
        );
    }
}

fn push(
    store: &mut Store,
    config: &SyncConfig,
    gate: &Gate,
    transport: &dyn CloudTransport,
    stats: &mut SyncStats,
    report: &mut PassReport,
    empty_reason: &mut Option<String>,
) -> Result<(), SyncError> {
    let mut pass_index = 0usize;
    loop {
        let watermark = read_watermark(store, PUSH_WATERMARK_KEY)?;
        let (orders, histories, gold) = store
            .cloud_push_rows(i64::from(config.server.numeric()), watermark)
            .map_err(|error| store_step("select push rows", error))?;
        if orders.is_empty() && histories.is_empty() && gold.is_empty() {
            if pass_index == 0 && report.push_watermark_before > 0 {
                *empty_reason = Some(format!(
                    "no local rows newer than push watermark {}",
                    report.push_watermark_before
                ));
            } else if pass_index == 0 {
                *empty_reason = Some("push selected 0 local rows".to_string());
            }
            return Ok(());
        }

        let mut newest = watermark;
        let mut rows: Vec<CloudRow> =
            Vec::with_capacity(orders.len() + histories.len() + gold.len());
        for order in &orders {
            newest = newest.max(order.observed_at);
            rows.push(CloudRow::Orders(crate::payload::CloudOrderRow::from(order)));
        }
        for history in &histories {
            newest = newest.max(history.observed_at);
            rows.push(CloudRow::Histories(crate::payload::CloudHistoryRow::from(
                history,
            )));
        }
        for point in &gold {
            newest = newest.max(point.observed_at);
            rows.push(CloudRow::Gold(crate::payload::CloudGoldRow::from(point)));
        }

        report.rows_selected += rows.len();
        let batches = crate::payload::chunks(&rows);
        let total_batches = batches.len();
        for (index, batch) in batches.into_iter().enumerate() {
            let step = format!("push batch {}/{}", index + 1, total_batches);
            transport
                .ingest(gate.key(), batch)
                .map_err(|error| classify_cloud(error, step))?;
            report.push_batches += 1;
        }

        stats.pushed_orders += orders.len();
        stats.pushed_histories += histories.len();
        stats.pushed_gold += gold.len();
        write_watermark(store, PUSH_WATERMARK_KEY, newest)?;
        report.push_watermark_after = report.push_watermark_after.max(newest);
        pass_index += 1;
    }
}

/// Mutable per-pass working state shared by the push and pull steps, so each
/// step only needs the store, config, gate and transport alongside it.
struct PassState<'a> {
    stats: SyncStats,
    report: PassReport,
    push_reason: Option<String>,
    pull_reason: Option<String>,
    waker: Option<&'a Waker>,
}

fn pull(
    store: &mut Store,
    config: &SyncConfig,
    gate: &Gate,
    transport: &dyn CloudTransport,
    state: &mut PassState<'_>,
) -> Result<(), SyncError> {
    let stats = &mut state.stats;
    let report = &mut state.report;
    let empty_reason = &mut state.pull_reason;
    let waker = state.waker;
    let watermark = read_watermark(store, PULL_WATERMARK_KEY)?;
    let pull: CloudPull = transport
        .pull(gate.key(), config.server, watermark)
        .map_err(|error| classify_cloud(error, "pull"))?;
    report.pull_rows_returned = pull.orders.len() + pull.histories.len() + pull.gold.len();
    if pull.is_empty() {
        *empty_reason = Some(if watermark > 0 {
            format!("pull returned 0 (pull watermark {watermark})")
        } else {
            "pull returned 0".to_string()
        });
        return Ok(());
    }
    ingest_pull(store, &pull, gate.key(), stats, report, waker)
}

/// Apply one decoded pull locally: dedupe our own rows, insert the partner's,
/// advance the pull watermark and wake the UI if rows actually landed.
fn ingest_pull(
    store: &mut Store,
    pull: &CloudPull,
    own_key: &str,
    stats: &mut SyncStats,
    report: &mut PassReport,
    waker: Option<&Waker>,
) -> Result<(), SyncError> {
    let (orders, histories, gold) = pulled_rows(pull, own_key);
    let partner_rows = orders.len() + histories.len() + gold.len();
    report.pull_rows_own_device = report.pull_rows_returned.saturating_sub(partner_rows);

    let pulled = store
        .insert_cloud_rows(&orders, &histories, &gold)
        .map_err(|error| store_step("insert pulled rows", error))?;
    stats.pulled_orders = pulled.orders;
    stats.pulled_histories = pulled.histories;
    stats.pulled_gold = pulled.gold;
    report.pull_rows_duplicate =
        (orders.len() + histories.len() + gold.len()).saturating_sub(pulled.total());
    if pulled.total() > 0
        && let Some(waker) = waker
    {
        waker();
    }
    if pulled.total() == 0 {
        let own = report.pull_rows_own_device;
        let duplicate = report.pull_rows_duplicate;
        if own == report.pull_rows_returned {
            report.empty_reason = Some(format!(
                "pull returned {}, all own-device",
                report.pull_rows_returned
            ));
        } else if duplicate > 0 {
            report.empty_reason = Some(format!(
                "pull returned {}, all duplicates or own-device (own-device {own}, duplicate {duplicate})",
                report.pull_rows_returned
            ));
        }
    }

    if let Some(newest) = pull.newest_observed_at() {
        write_watermark(store, PULL_WATERMARK_KEY, newest)?;
    }
    Ok(())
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

/// Convert a `cloud_pull` response into local store rows (namespacing each
/// order's `source`). Shared by the sync worker and the `cloud sync` CLI.
#[must_use]
pub fn pulled_rows(
    pull: &CloudPull,
    own_key: &str,
) -> (
    Vec<CloudPushOrder>,
    Vec<CloudPushHistory>,
    Vec<CloudPushGold>,
) {
    let orders = pull
        .orders
        .iter()
        .filter(|row| row.device != own_key)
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
        .filter(|row| row.device != own_key)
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
        .filter(|row| row.device != own_key)
        .map(|row| CloudPushGold {
            server_id: row.server_id,
            timestamp: row.ts,
            price: row.price,
            observed_at: row.observed_at,
        })
        .collect();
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
                tracing::warn!(error = %error, key, value = %value, "watermark is unreadable; starting from 0");
                Ok(0)
            }
        },
        Ok(None) => Ok(0),
        Err(error) => Err(store_step("read watermark", error)),
    }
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
            pushed_orders: 2,
            pushed_histories: 1,
            pushed_gold: 3,
            pulled_orders: 4,
            pulled_histories: 0,
            pulled_gold: 1,
        };
        assert_eq!(stats.pushed(), 6);
        assert_eq!(stats.pulled(), 5);
    }

    #[test]
    fn write_watermark_never_moves_backwards() {
        let store = Store::open_in_memory().expect("open");
        write_watermark(&store, PUSH_WATERMARK_KEY, 500).unwrap();
        assert_eq!(read_watermark(&store, PUSH_WATERMARK_KEY).unwrap(), 500);

        write_watermark(&store, PUSH_WATERMARK_KEY, 100).unwrap();
        assert_eq!(
            read_watermark(&store, PUSH_WATERMARK_KEY).unwrap(),
            500,
            "an older watermark must not roll the cursor back"
        );

        write_watermark(&store, PUSH_WATERMARK_KEY, 900).unwrap();
        assert_eq!(read_watermark(&store, PUSH_WATERMARK_KEY).unwrap(), 900);
    }

    #[test]
    fn read_watermark_treats_missing_and_unreadable_keys_as_zero() {
        let store = Store::open_in_memory().expect("open");
        assert_eq!(read_watermark(&store, PUSH_WATERMARK_KEY).unwrap(), 0);
        store.set_meta(PUSH_WATERMARK_KEY, "not-a-number").unwrap();
        assert_eq!(read_watermark(&store, PUSH_WATERMARK_KEY).unwrap(), 0);
    }

    #[test]
    fn passes_are_serialized_by_the_process_lock() {
        let guard = PASS_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let acquired = std::thread::scope(|scope| {
            scope.spawn(|| PASS_LOCK.try_lock().is_ok()).join().unwrap()
        });
        assert!(
            !acquired,
            "a second pass must not enter while one is running"
        );
        drop(guard);
        assert!(PASS_LOCK.try_lock().is_ok());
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
        };
        let mut stats = SyncStats::default();
        let mut report = PassReport {
            pull_rows_returned: 1,
            ..PassReport::default()
        };
        ingest_pull(
            &mut store,
            &pull,
            "own-key",
            &mut stats,
            &mut report,
            Some(&waker),
        )
        .unwrap();
        assert_eq!(stats.pulled_orders, 1);
        assert_eq!(
            wake.load(Ordering::SeqCst),
            1,
            "a pull that writes wakes the UI"
        );
        assert_eq!(read_watermark(&store, PULL_WATERMARK_KEY).unwrap(), 9_000);

        // Re-ingesting the same pull inserts nothing and must not wake again.
        let mut stats = SyncStats::default();
        let mut report = PassReport {
            pull_rows_returned: 1,
            ..PassReport::default()
        };
        ingest_pull(
            &mut store,
            &pull,
            "own-key",
            &mut stats,
            &mut report,
            Some(&waker),
        )
        .unwrap();
        assert_eq!(stats.pulled_orders, 0);
        assert_eq!(wake.load(Ordering::SeqCst), 1);
    }

    #[derive(Default)]
    struct FakeTransport {
        ingests: Mutex<Vec<usize>>,
        pulls: Mutex<Vec<CloudPull>>,
        ingest_error: Mutex<Option<CloudError>>,
        pull_error: Mutex<Option<CloudError>>,
        pull_since: Mutex<Vec<i64>>,
    }

    impl FakeTransport {
        fn with_pull(pull: CloudPull) -> Self {
            let transport = Self::default();
            transport.pulls.lock().unwrap().push(pull);
            transport
        }

        fn total_ingested(&self) -> usize {
            self.ingests.lock().unwrap().iter().sum()
        }
    }

    impl CloudTransport for FakeTransport {
        fn ingest(&self, _key: &str, rows: &[CloudRow]) -> Result<(), CloudError> {
            if let Some(error) = self.ingest_error.lock().unwrap().take() {
                self.ingests.lock().unwrap().push(rows.len());
                return Err(error);
            }
            self.ingests.lock().unwrap().push(rows.len());
            Ok(())
        }

        fn pull(&self, _key: &str, _server: ServerId, since: i64) -> Result<CloudPull, CloudError> {
            self.pull_since.lock().unwrap().push(since);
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
            read_watermark(&Store::open(&db_path).unwrap(), PUSH_WATERMARK_KEY).unwrap(),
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
        assert_eq!(read_watermark(&store, PUSH_WATERMARK_KEY).unwrap(), 0);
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
        Store::open(&db_path).expect("open");
        let mut gate = open_gate();
        let mut own = partner_order(13_000);
        own.device = gate.key().to_string();
        let transport = FakeTransport::with_pull(CloudPull {
            orders: vec![own],
            histories: Vec::new(),
            gold: Vec::new(),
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
}
