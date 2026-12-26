//! Shared-cloud control for the desktop view.
//!
//! Bridges the egui shell to [`albion_rust_cloud`]: owns the optional
//! [`SyncWorker`], starts/stops it when the `[cloud]` toggle or password
//! changes, and exposes a cheap [`CloudStatus`] the UI can render without ever
//! blocking on the network. A manual *Sync* click runs one push+pull pass on
//! its own thread so the UI thread never waits for an HTTP round-trip.
//!
//! The worker itself is a plain thread (never the capture/decode thread and
//! never the egui thread); this module only starts, stops, and polls it.

use std::path::PathBuf;
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use albion_rust_cloud::{
    CLOUD_LAST_PASSES_KEEP, Gate, GateState, PassRecord, STALL_WARN_PASSES, SyncConfig,
    SyncErrorKind, SyncOutcome, SyncWorker, WorkerStatus, sync_once,
};
use albion_rust_core::ServerId;
use albion_rust_core::config::CloudConfig;
use albion_rust_store::{CloudPending, Store};

/// Retry/backstop interval for the background worker.
const IDLE_TICK: Duration = Duration::from_secs(60);
/// Request timeout for a sync pass.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// How long "last successful sync Xs ago" may be before the status tone
/// escalates from Ok to Warn. The worker retries on a 60 s tick, so this is a
/// few missed ticks.
const STALE_SYNC: Duration = Duration::from_secs(300);

type ManualResult = Result<SyncOutcome, String>;

/// Tone of the status line, so the UI can color it without re-deriving state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloudTone {
    Off,
    Waiting,
    /// Attached and healthy, but the last pass moved no rows (Phase 4.5 /
    /// RC-14): never green, never an error either.
    Neutral,
    Ok,
    Warn,
    Error,
}

/// A UI-ready snapshot of the cloud state (cheap; no network, no lock held
/// longer than a clone).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CloudStatus {
    pub enabled: bool,
    pub password_set: bool,
    pub worker_running: bool,
    /// True while a worker thread is attached (even before its first pass),
    /// so the UI knows to wake up sooner than the idle poll interval.
    pub worker_active: bool,
    /// Whether the worker accepted the password (`None` until a pass resolved it).
    pub gate: Option<GateState>,
    pub last_outcome: Option<SyncOutcome>,
    pub last_error: Option<String>,
    /// Classification and failing step of `last_error`, when available.
    pub last_error_kind: Option<SyncErrorKind>,
    pub last_error_step: Option<String>,
    pub manual_in_flight: bool,
    pub manual_result: Option<String>,
    pub passes: u64,
    /// Local rows newer than the push watermark after the last pass.
    pub pending: CloudPending,
    /// Unix millis of the last pass that finished successfully.
    pub last_success_at: Option<i64>,
    /// Unix millis of the last pass that actually pushed rows (acknowledged by
    /// the server, Phase 4.4 / `E5.5`).
    pub last_pushed_at: Option<i64>,
    /// Unix millis of the last pass with a *verified* non-zero push ack.
    pub last_ack_at: Option<i64>,
    /// Unix millis of the last pass whose pull inserted or updated a row
    /// (Phase 4.2: "last row received Xs ago").
    pub last_pull_landed_at: Option<i64>,
    /// Last persisted pass summaries, newest last (Phase 4.3/4.8), read from
    /// `meta.cloud_last_passes`. The status line and diagnostics render these
    /// rather than re-running a query per frame.
    pub last_passes: Vec<PassRecord>,
    /// Consecutive passes that saw pending rows but pushed none.
    pub stalled_passes: u32,
    /// Current unix millis when the snapshot was built, used for the "Xs ago"
    /// labels so the status line is testable with a frozen clock.
    pub now: i64,
}

impl CloudStatus {
    /// The single status line shown under the cloud toggle.
    ///
    /// Phase 4.2/4.5: the numbers come from the last *persisted pass record*
    /// (selected vs acknowledged, returned vs inserted/updated/own/dup), never
    /// from the pass returning `Open`. A pass that moved no rows is at best
    /// Neutral/Warn, never green (RC-14 / `E5.7`).
    #[must_use]
    pub fn line(&self) -> (String, CloudTone) {
        if !self.enabled {
            return (
                "Shared cloud: off (nothing leaves this machine)".to_string(),
                CloudTone::Off,
            );
        }
        if !self.password_set {
            return (
                "Shared cloud: enter the shared password to enable sync".to_string(),
                CloudTone::Warn,
            );
        }
        if self.manual_in_flight {
            return (
                "Shared cloud: syncing once...".to_string(),
                CloudTone::Waiting,
            );
        }
        if let Some(error) = self.last_error.as_deref() {
            let kind = self
                .last_error_kind
                .map_or(String::new(), |kind| format!("[{}] ", kind.label()));
            let step = self
                .last_error_step
                .as_deref()
                .map_or(String::new(), |step| format!(" ({step})"));
            if let Some(outcome) = self.last_outcome {
                let stats = outcome.stats;
                return (
                    format!(
                        "Shared cloud: {kind}{error}{step} — last good pass pushed {} · pulled {}",
                        stats.pushed(),
                        stats.pulled()
                    ),
                    CloudTone::Error,
                );
            }
            return (
                format!("Shared cloud: {kind}{error}{step}"),
                CloudTone::Error,
            );
        }
        if let Some(result) = self.manual_result.as_deref() {
            let rejected = result.contains("wrong password") || result.contains("revoked");
            let tone = if rejected {
                CloudTone::Error
            } else {
                CloudTone::Warn
            };
            return (format!("Shared cloud: {result}"), tone);
        }
        if self.gate == Some(GateState::Rejected) {
            return (
                "Shared cloud: password rejected — wrong password or revoked device".to_string(),
                CloudTone::Error,
            );
        }
        if !self.worker_running {
            return (
                "Shared cloud: background sync worker not running — partner rows will not arrive (press Sync now or toggle the cloud off/on)".to_string(),
                CloudTone::Error,
            );
        }
        let Some(record) = self.last_passes.last().cloned() else {
            return (
                "Shared cloud: waiting for first sync...".to_string(),
                CloudTone::Waiting,
            );
        };
        self.record_line(&record)
    }

    /// Render the status line for one persisted pass record (Phase 4.2/4.5):
    /// the words name what actually moved, and the tone is derived from rows
    /// moved, not from the pass returning `Open`.
    fn record_line(&self, record: &PassRecord) -> (String, CloudTone) {
        let since = |at: Option<i64>| -> String {
            at.map_or_else(
                || "never".to_string(),
                |at| format_since(((self.now - at).max(0) / 1000) as u64) + " ago",
            )
        };
        let pass_at = (record.finished_at > 0).then_some(record.finished_at);
        let stalled = self.stalled_passes >= STALL_WARN_PASSES;
        let stale = self
            .last_success_at
            .is_some_and(|at| self.now - at >= STALE_SYNC.as_millis() as i64);
        let pending = self.pending;
        let pending_text = if pending.total() > 0 {
            format!(
                " · pending {} (o{} h{} g{})",
                pending.total(),
                pending.orders,
                pending.histories,
                pending.gold
            )
        } else {
            " · pending 0".to_string()
        };

        // Push wording (E5.1/E5.2): ack, not selected; a failed/unknown ack is
        // named explicitly so "pushed" can never mean "selected".
        let push_text = if record.push_failed {
            format!(
                "push selected {}, ack {} — server stored nothing",
                record.push_selected, record.push_ack
            )
        } else if record.push_unverified {
            format!(
                "pushed {} (unverified)",
                record.push_selected.max(record.push_ack)
            )
        } else {
            format!("pushed {} (ack {})", record.push_ack, record.push_ack)
        };

        // Pull wording (E5.3/E5.4): returned vs inserted/updated/filtered.
        let filtered = record.pull_own + record.pull_dup + record.pull_foreign;
        let pull_text = if record.pull_returned == 0 {
            "pulled 0 (returned 0)".to_string()
        } else if record.pull_inserted + record.pull_updated == 0 {
            format!(
                "pull returned {}, all filtered (own {}, dup {})",
                record.pull_returned, record.pull_own, record.pull_dup
            )
        } else if record.pull_updated > 0 {
            format!(
                "pulled {} (returned {}, inserted {}, updated {}, filtered {})",
                record.pull_inserted + record.pull_updated,
                record.pull_returned,
                record.pull_inserted,
                record.pull_updated,
                filtered
            )
        } else {
            format!(
                "pulled {} (returned {}, inserted {})",
                record.pull_inserted, record.pull_returned, record.pull_inserted
            )
        };

        let mut line = format!(
            "Shared cloud: last pass {} — {push_text} · {pull_text}{pending_text} · last ack {} · last row {}",
            since(pass_at),
            since(self.last_ack_at),
            since(self.last_pull_landed_at),
        );
        if record.push_unverified {
            line.push_str(" · push unverified (server has no ack counts)");
        }

        // RC-14 / E5.7: the tone comes from rows moved, never from the pass
        // returning `Open`. A 0/0 pass is at best Neutral, never green.
        let pulled_landed = record.pull_inserted + record.pull_updated;
        let moved_rows = record.push_ack > 0 || pulled_landed > 0;
        let tone = if stalled || stale || record.push_failed {
            CloudTone::Error
        } else if pending.total() > 0
            || (record.pull_returned > 0 && pulled_landed == 0)
            || record.push_unverified
        {
            CloudTone::Warn
        } else if !moved_rows {
            CloudTone::Neutral
        } else {
            CloudTone::Ok
        };
        if stalled {
            line.push_str(&format!(
                " · STALLED: {} passes with pending rows but nothing pushed",
                self.stalled_passes
            ));
        } else if stale {
            line.push_str(" · sync is stale");
        }
        (line, tone)
    }

    /// The diagnostics block for the last [`CLOUD_LAST_PASSES_KEEP`] passes
    /// (Phase 4.3 / E5.6 / E5.8): device, server and endpoint header so two
    /// PCs can be compared, then one line per pass with selected/stored/ack,
    /// returned/inserted/updated and the watermark before→after for both
    /// directions.
    #[must_use]
    pub fn diagnostics_block(&self, server: i64, endpoint: &str) -> String {
        let device = self
            .last_passes
            .last()
            .map_or("", |pass| pass.device.as_str());
        let mut out = format!(
            "device={device} server={server} endpoint={endpoint} passes={} ack_at={} pull_at={}",
            self.passes,
            self.last_ack_at.unwrap_or(0),
            self.last_pull_landed_at.unwrap_or(0),
        );
        let start = self
            .last_passes
            .len()
            .saturating_sub(CLOUD_LAST_PASSES_KEEP);
        for pass in &self.last_passes[start..] {
            out.push('\n');
            out.push_str(&pass.line());
        }
        out
    }
}

fn format_since(seconds: u64) -> String {
    if seconds < 60 {
        format!("{seconds}s")
    } else if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else if seconds < 86_400 {
        format!("{}h", seconds / 3600)
    } else {
        format!("{}d", seconds / 86_400)
    }
}

/// The running worker, abstracted so tests can inject a fake without spawning
/// the real network thread.
trait Worker: Send {
    fn notify(&self);
    fn set_waker(&self, waker: std::sync::Arc<dyn Fn() + Send + Sync>);
    fn status(&self) -> WorkerStatus;
    fn is_running(&self) -> bool;
    fn stop(&mut self);
    fn tick(&mut self);
}

impl Worker for SyncWorker {
    fn notify(&self) {
        SyncWorker::notify(self);
    }

    fn set_waker(&self, waker: std::sync::Arc<dyn Fn() + Send + Sync>) {
        SyncWorker::set_waker(self, waker);
    }

    fn status(&self) -> WorkerStatus {
        SyncWorker::status(self)
    }

    fn is_running(&self) -> bool {
        SyncWorker::is_running(self)
    }

    fn stop(&mut self) {
        SyncWorker::stop(self);
    }

    fn tick(&mut self) {
        SyncWorker::tick(self);
    }
}

/// Owns the background sync worker for the desktop view and tracks the last
/// manual sync result. Start/stop is driven by the UI when the `[cloud]`
/// config changes; the worker is stopped on drop (via [`SyncWorker`]).
pub struct CloudController {
    db_path: PathBuf,
    server: ServerId,
    /// The `enabled` + password pair the running worker was started with.
    active: Option<(bool, String)>,
    worker: Option<Box<dyn Worker>>,
    manual_in_flight: bool,
    manual_receiver: Option<Receiver<ManualResult>>,
    manual_result: Option<String>,
    last_error: Option<String>,
    waker: Option<std::sync::Arc<dyn Fn() + Send + Sync>>,
}

impl std::fmt::Debug for CloudController {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloudController")
            .field("db_path", &self.db_path)
            .field("server", &self.server)
            .field("running", &self.worker.is_some())
            .field("manual_in_flight", &self.manual_in_flight)
            .finish_non_exhaustive()
    }
}

impl CloudController {
    #[must_use]
    pub fn new(db_path: PathBuf, server: ServerId) -> Self {
        Self {
            db_path,
            server,
            active: None,
            worker: None,
            manual_in_flight: false,
            manual_receiver: None,
            manual_result: None,
            last_error: None,
            waker: None,
        }
    }

    /// Register a callback invoked (from the sync thread) whenever a pull
    /// writes rows, so the UI can repaint immediately. Takes effect for the
    /// currently running worker and any worker started later.
    pub fn set_waker(&mut self, waker: std::sync::Arc<dyn Fn() + Send + Sync>) {
        self.waker = Some(std::sync::Arc::clone(&waker));
        if let Some(worker) = self.worker.as_ref() {
            worker.set_waker(waker);
        }
    }

    /// Apply the `[cloud]` config: if the toggle or password changed, stop the
    /// old worker and (when the gate is open) start a new one.
    ///
    /// Idempotent: calling with the same config is a no-op, so the UI can call
    /// it on every change without thrashing the thread.
    pub fn apply_config(&mut self, config: &CloudConfig) {
        self.apply_config_with(config, |db_path, sync_config, gate| {
            SyncWorker::spawn(db_path, sync_config, gate)
                .map(|worker| Box::new(worker) as Box<dyn Worker>)
        });
    }

    /// Same as [`Self::apply_config`] with an injected worker factory, so tests
    /// can exercise start/stop/restart transitions without a live project.
    fn apply_config_with(
        &mut self,
        config: &CloudConfig,
        spawn: impl FnOnce(
            PathBuf,
            SyncConfig,
            Gate,
        ) -> Result<Box<dyn Worker>, albion_rust_cloud::CloudError>,
    ) {
        let key = (config.enabled, config.password.clone());
        if self.active.as_ref() == Some(&key) {
            return;
        }
        self.stop_worker();
        self.last_error = None;
        self.manual_result = None;

        let gate = Gate::from_config(config);
        if gate.is_open() {
            let sync_config = SyncConfig {
                server: self.server,
                timeout: REQUEST_TIMEOUT,
                idle_tick: IDLE_TICK,
                clock: albion_rust_cloud::PassClock::System,
            };
            match spawn(self.db_path.clone(), sync_config, gate) {
                Ok(worker) => {
                    if let Some(waker) = self.waker.as_ref() {
                        worker.set_waker(std::sync::Arc::clone(waker));
                    }
                    self.worker = Some(worker);
                }
                Err(error) => self.last_error = Some(format!("could not start sync: {error}")),
            }
        }
        self.active = Some(key);
    }

    /// Stop the running worker (e.g. the user turned cloud off or cleared the
    /// password). Safe to call when no worker is running.
    pub fn stop_worker(&mut self) {
        if let Some(mut worker) = self.worker.take() {
            worker.stop();
            worker.tick();
        }
    }

    /// True when no background sync worker is currently attached (the gate is
    /// blocked or the worker failed to start).
    #[cfg(test)]
    #[must_use]
    pub fn is_worker_stopped(&self) -> bool {
        self.worker.is_none()
    }

    /// Wake the worker now — called after a capture stores new rows so the push
    /// does not wait for the backstop tick.
    pub fn notify_store_written(&self) {
        if let Some(worker) = self.worker.as_ref() {
            worker.notify();
        }
    }

    /// Kick off one synchronous push+pull pass on a background thread. The
    /// result is polled by [`Self::poll`] and shown in the status line; the UI
    /// thread never waits for the network.
    pub fn sync_now(&mut self, config: &CloudConfig) {
        if self.manual_in_flight {
            return;
        }
        let gate = Gate::from_config(config);
        if !gate.is_open() {
            self.manual_result = Some("set a shared password first".to_string());
            return;
        }
        self.manual_result = None;
        self.last_error = None;
        self.manual_in_flight = true;
        let db_path = self.db_path.clone();
        let server = self.server;
        let waker = self.waker.clone();
        let (tx, rx) = channel();
        self.manual_receiver = Some(rx);
        std::thread::spawn(move || {
            let mut gate = gate;
            let result = sync_once(&db_path, server, &mut gate, REQUEST_TIMEOUT)
                .map_err(|error| format!("sync failed: {error}"));
            let _ = tx.send(result);
            if let Some(waker) = waker {
                waker();
            }
        });
    }

    /// Poll the manual sync receiver (non-blocking); call once per frame.
    pub fn poll(&mut self) {
        let Some(receiver) = self.manual_receiver.as_ref() else {
            return;
        };
        match receiver.try_recv() {
            Ok(Ok(outcome)) => {
                self.manual_receiver = None;
                self.manual_in_flight = false;
                if outcome.state == GateState::Rejected {
                    self.manual_result =
                        Some("password rejected (wrong password or revoked device)".to_string());
                } else {
                    let stats = outcome.stats;
                    self.manual_result = Some(format!(
                        "manual sync pushed {} (o{} h{} g{}) · pulled {} (o{} h{} g{}){}",
                        stats.pushed(),
                        stats.pushed_orders,
                        stats.pushed_histories,
                        stats.pushed_gold,
                        stats.pulled(),
                        stats.pulled_orders,
                        stats.pulled_histories,
                        stats.pulled_gold,
                        if stats.pulled_updated() > 0 {
                            format!(
                                " (updated u{} h{} g{})",
                                stats.pulled_orders_updated,
                                stats.pulled_histories_updated,
                                stats.pulled_gold_updated
                            )
                        } else {
                            String::new()
                        },
                    ));
                }
            }
            Ok(Err(error)) => {
                self.manual_receiver = None;
                self.manual_in_flight = false;
                self.manual_result = Some(error);
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => {}
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                self.manual_receiver = None;
                self.manual_in_flight = false;
                self.manual_result = Some("manual sync stopped unexpectedly".to_string());
            }
        }
    }

    /// Cheap snapshot for the UI; never touches the network.
    ///
    /// Phase 4.9: the pending count and the last-pass record come from the
    /// worker's in-memory copy when a worker is running, and from the persisted
    /// `meta.cloud_last_passes` value when it is not (or has not yet run a
    /// pass). Nothing here re-runs a pending COUNT per frame.
    #[must_use]
    pub fn status(&self, config: &CloudConfig) -> CloudStatus {
        let worker_status: WorkerStatus = match self.worker.as_ref() {
            Some(worker) => worker.status(),
            None => WorkerStatus {
                running: false,
                ..WorkerStatus::default()
            },
        };
        let worker_active = self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.is_running());
        let last_passes = if worker_status.last_passes.is_empty() {
            read_persisted_passes(&self.db_path)
        } else {
            worker_status.last_passes.clone()
        };
        let pending = if worker_status.pending.total() > 0
            || worker_status.last_outcome.is_some()
            || last_passes.is_empty()
        {
            worker_status.pending
        } else {
            // No worker yet (e.g. right after launch, before the first pass):
            // use the pending count from the last persisted pass record rather
            // than running a COUNT on every UI frame.
            CloudPending {
                orders: last_passes.last().map_or(0, |pass| pass.pending),
                histories: 0,
                gold: 0,
            }
        };
        CloudStatus {
            enabled: config.enabled,
            password_set: !config.password.trim().is_empty(),
            worker_running: worker_active && worker_status.running,
            worker_active,
            gate: worker_status.state,
            last_outcome: worker_status.last_outcome,
            last_error: self.last_error.clone().or(worker_status.last_error),
            last_error_kind: worker_status.last_error_kind,
            last_error_step: worker_status.last_error_step,
            manual_in_flight: self.manual_in_flight,
            manual_result: self.manual_result.clone(),
            passes: worker_status.passes,
            pending,
            last_success_at: worker_status.last_success_at,
            last_pushed_at: worker_status.last_pushed_at,
            last_ack_at: worker_status.last_ack_at,
            last_pull_landed_at: worker_status.last_pull_landed_at,
            last_passes,
            stalled_passes: worker_status.stalled_passes,
            now: albion_rust_core::clock::unix_millis(std::time::SystemTime::now()),
        }
    }
}

/// Read the persisted pass summaries from `meta.cloud_last_passes` (Phase
/// 4.8/4.9), without touching the network. A missing/corrupt value reads as an
/// empty list.
fn read_persisted_passes(db_path: &std::path::Path) -> Vec<PassRecord> {
    let Ok(store) = Store::open(db_path) else {
        return Vec::new();
    };
    albion_rust_cloud::read_last_passes(&store)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn cloud(enabled: bool, password: &str) -> CloudConfig {
        CloudConfig {
            enabled,
            password: password.to_string(),
        }
    }

    #[derive(Default)]
    struct FakeState {
        stopped: AtomicBool,
        notified: AtomicBool,
    }

    struct FakeWorker {
        state: Arc<FakeState>,
    }

    impl Worker for FakeWorker {
        fn notify(&self) {
            self.state.notified.store(true, Ordering::SeqCst);
        }

        fn set_waker(&self, _waker: std::sync::Arc<dyn Fn() + Send + Sync>) {}

        fn status(&self) -> WorkerStatus {
            WorkerStatus {
                running: !self.state.stopped.load(Ordering::SeqCst),
                ..WorkerStatus::default()
            }
        }

        fn is_running(&self) -> bool {
            !self.state.stopped.load(Ordering::SeqCst)
        }

        fn stop(&mut self) {
            self.state.stopped.store(true, Ordering::SeqCst);
        }

        fn tick(&mut self) {}
    }

    #[test]
    fn status_line_covers_off_missing_password_and_ready() {
        let controller = CloudController::new(PathBuf::from(":memory:"), ServerId::Asia);

        let off = controller.status(&cloud(false, ""));
        assert_eq!(off.line().1, CloudTone::Off);
        assert!(off.line().0.contains("off"));

        let no_password = controller.status(&cloud(true, "   "));
        assert_eq!(no_password.line().1, CloudTone::Warn);
        assert!(no_password.line().0.contains("password"));

        let mut ready = controller.status(&cloud(true, "hunter2"));
        ready.gate = Some(GateState::Open);
        ready.worker_running = true;
        assert_eq!(ready.line().1, CloudTone::Waiting);
        assert!(ready.line().0.contains("waiting"));
    }

    #[test]
    fn rejected_gate_and_last_outcome_render_distinct_tones() {
        let mut status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Rejected),
            worker_running: true,
            ..CloudStatus::default()
        };
        assert_eq!(status.line().1, CloudTone::Error);
        assert!(status.line().0.contains("rejected"));

        status.gate = Some(GateState::Open);
        status.last_outcome = Some(SyncOutcome {
            stats: albion_rust_cloud::SyncStats {
                pushed_orders: 2,
                pulled_orders: 3,
                ..albion_rust_cloud::SyncStats::default()
            },
            state: GateState::Open,
            finished_at: albion_rust_core::clock::unix_millis(std::time::SystemTime::now()),
            push_watermark_after: 0,
            changed: true,
        });
        // Phase 4.2: the line reads the persisted pass record, not the raw
        // outcome. Seed a matching record with a non-zero ack so this legacy
        // assertion keeps its meaning (pushed 2 · pulled 3, green).
        status.last_passes = vec![PassRecord {
            trigger: "store-write".to_string(),
            server: 2,
            device: "device".to_string(),
            finished_at: status.now,
            push_selected: 2,
            push_ack: 2,
            pull_returned: 3,
            pull_inserted: 3,
            ..Default::default()
        }];
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Ok);
        assert!(line.contains("pushed 2"));
        assert!(line.contains("pulled 3"));
        assert!(line.contains("ack 2"), "ack is shown, not selected: {line}");
    }

    #[test]
    fn manual_sync_requires_a_password() {
        let mut controller = CloudController::new(PathBuf::from(":memory:"), ServerId::Asia);
        controller.sync_now(&cloud(true, ""));
        assert!(!controller.manual_in_flight);
        let status = controller.status(&cloud(true, ""));
        assert!(
            status
                .manual_result
                .as_deref()
                .is_some_and(|line| line.contains("password"))
        );
    }

    struct FakeSpawns {
        count: std::cell::Cell<usize>,
        states: std::cell::RefCell<Vec<Arc<FakeState>>>,
        fail_next: std::cell::Cell<bool>,
    }

    impl FakeSpawns {
        fn new() -> Self {
            Self {
                count: std::cell::Cell::new(0),
                states: std::cell::RefCell::new(Vec::new()),
                fail_next: std::cell::Cell::new(false),
            }
        }

        fn apply(&self, controller: &mut CloudController, config: &CloudConfig) {
            let count = &self.count;
            let states = &self.states;
            let fail = self.fail_next.get();
            controller.apply_config_with(config, move |_, _, _| {
                count.set(count.get() + 1);
                if fail {
                    return Err(albion_rust_cloud::CloudError::Decode("mock".to_string()));
                }
                let state = Arc::new(FakeState::default());
                states.borrow_mut().push(Arc::clone(&state));
                Ok(Box::new(FakeWorker { state }) as Box<dyn Worker>)
            });
        }
    }

    #[test]
    fn apply_config_starts_restarts_stops_and_reports_spawn_errors() {
        let mut controller = CloudController::new(PathBuf::from(":memory:"), ServerId::Asia);
        let spawns = FakeSpawns::new();

        let enabled = cloud(true, "hunter2");
        spawns.apply(&mut controller, &enabled);
        assert_eq!(spawns.count.get(), 1);
        assert!(controller.worker.is_some());
        assert!(controller.status(&enabled).worker_running);
        controller.notify_store_written();
        assert!(spawns.states.borrow()[0].notified.load(Ordering::SeqCst));

        spawns.apply(&mut controller, &enabled);
        assert_eq!(spawns.count.get(), 1, "unchanged config is a no-op");

        spawns.apply(&mut controller, &cloud(true, "other"));
        assert_eq!(spawns.count.get(), 2, "password change spawns a new worker");
        assert!(spawns.states.borrow()[0].stopped.load(Ordering::SeqCst));
        assert!(controller.worker.is_some());

        spawns.apply(&mut controller, &cloud(false, "other"));
        assert_eq!(spawns.count.get(), 2, "disable does not spawn");
        assert!(controller.worker.is_none());
        assert!(spawns.states.borrow()[1].stopped.load(Ordering::SeqCst));

        spawns.fail_next.set(true);
        spawns.apply(&mut controller, &enabled);
        assert_eq!(spawns.count.get(), 3, "re-enable attempts a spawn");
        assert!(controller.worker.is_none());
        assert!(
            controller
                .status(&enabled)
                .last_error
                .as_deref()
                .is_some_and(|error| error.contains("could not start sync"))
        );
    }

    #[test]
    fn blank_password_never_spawns_a_worker() {
        let mut controller = CloudController::new(PathBuf::from(":memory:"), ServerId::Asia);
        let spawns = FakeSpawns::new();
        spawns.apply(&mut controller, &cloud(true, "  "));
        assert_eq!(spawns.count.get(), 0);
        assert!(controller.worker.is_none());
        assert!(
            controller
                .status(&cloud(true, "  "))
                .manual_result
                .is_none()
        );
    }

    #[test]
    fn poll_records_manual_sync_outcome_and_clears_the_busy_flag() {
        let mut controller = CloudController::new(PathBuf::from(":memory:"), ServerId::Asia);
        let (tx, rx) = channel::<ManualResult>();
        controller.manual_receiver = Some(rx);
        controller.manual_in_flight = true;

        controller.poll();
        assert!(controller.manual_in_flight, "nothing sent yet stays busy");

        let _ = tx.send(Ok(SyncOutcome {
            stats: albion_rust_cloud::SyncStats {
                pushed_orders: 1,
                pulled_orders: 2,
                ..albion_rust_cloud::SyncStats::default()
            },
            state: GateState::Open,
            finished_at: 1,
            push_watermark_after: 0,
            changed: true,
        }));
        controller.poll();
        assert!(!controller.manual_in_flight);
        let result = controller.manual_result.clone().expect("result recorded");
        assert!(result.contains("pushed 1"));
        assert!(result.contains("pulled 2"));
        let status = controller.status(&cloud(true, "hunter2"));
        assert!(matches!(
            status.line(),
            (line, CloudTone::Warn) if line.contains("manual sync")
        ));
    }

    #[test]
    fn poll_marks_a_rejected_manual_sync_as_an_error() {
        let mut controller = CloudController::new(PathBuf::from(":memory:"), ServerId::Asia);
        let (tx, rx) = channel::<ManualResult>();
        controller.manual_receiver = Some(rx);
        controller.manual_in_flight = true;
        let _ = tx.send(Ok(SyncOutcome {
            stats: albion_rust_cloud::SyncStats::default(),
            state: GateState::Rejected,
            finished_at: 1,
            push_watermark_after: 0,
            changed: false,
        }));
        controller.poll();
        let result = controller.manual_result.clone().expect("result recorded");
        assert!(result.contains("rejected"));

        let status = controller.status(&cloud(true, "hunter2"));
        assert_eq!(status.line().1, CloudTone::Error);
    }

    #[test]
    fn poll_reports_a_transport_error() {
        let mut controller = CloudController::new(PathBuf::from(":memory:"), ServerId::Asia);
        let (tx, rx) = channel::<ManualResult>();
        controller.manual_receiver = Some(rx);
        controller.manual_in_flight = true;
        let _ = tx.send(Err("sync failed: timeout".to_string()));
        controller.poll();
        assert!(!controller.manual_in_flight);
        let result = controller.manual_result.clone().expect("result recorded");
        assert!(result.contains("sync failed"));
    }

    fn ok_outcome(now: i64, pushed_orders: usize) -> SyncOutcome {
        SyncOutcome {
            stats: albion_rust_cloud::SyncStats {
                pushed_orders,
                ..albion_rust_cloud::SyncStats::default()
            },
            state: GateState::Open,
            finished_at: now,
            push_watermark_after: 0,
            changed: pushed_orders > 0,
        }
    }

    /// A persisted pass record for the line tests: the shape the worker writes
    /// (Phase 4.8), with `finished_at` set to `now`.
    fn pass_record(now: i64) -> PassRecord {
        PassRecord {
            trigger: "store-write".to_string(),
            server: 2,
            device: "device-phase4".to_string(),
            finished_at: now,
            ..Default::default()
        }
    }

    #[test]
    fn pending_rows_turn_the_status_line_warn_and_not_ok() {
        let now = 1_000_000;
        let mut status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            last_outcome: Some(ok_outcome(now, 0)),
            last_success_at: Some(now),
            now: now + 10_000,
            pending: CloudPending {
                orders: 4,
                histories: 0,
                gold: 0,
            },
            last_passes: vec![pass_record(now)],
            ..CloudStatus::default()
        };
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Warn, "pending rows must not be green");
        assert!(line.contains("pending 4"));
        assert!(line.contains("last pass"));
        assert!(line.contains("last ack never"));

        // Phase 4.5 / RC-14: clearing pending makes a 0/0 pass Neutral, still
        // never green (a pass that moved no rows is not a success).
        status.pending = CloudPending::default();
        assert_eq!(status.line().1, CloudTone::Neutral);
    }

    #[test]
    fn stalled_and_stale_syncs_escalate_to_error() {
        let now = 1_000_000;
        let mut status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            last_outcome: Some(ok_outcome(now, 0)),
            last_success_at: Some(now),
            now: now + 10_000,
            pending: CloudPending {
                orders: 2,
                ..CloudPending::default()
            },
            stalled_passes: STALL_WARN_PASSES,
            last_passes: vec![pass_record(now)],
            ..CloudStatus::default()
        };
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Error);
        assert!(line.contains("STALLED"));

        status.stalled_passes = 0;
        status.pending = CloudPending::default();
        status.now = now + STALE_SYNC.as_millis() as i64 + 1;
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Error);
        assert!(line.contains("stale"));
    }

    /// E5.2: the status line reports the ack, not the selected count.
    #[test]
    fn status_line_reports_ack_not_selected() {
        let now = 1_000_000;
        let status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            last_success_at: Some(now),
            last_ack_at: Some(now),
            now: now + 4_000,
            last_passes: vec![PassRecord {
                push_selected: 12,
                push_ack: 12,
                push_batches: 1,
                finished_at: now,
                ..pass_record(now)
            }],
            ..CloudStatus::default()
        };
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Ok, "a verified ack is green");
        assert!(line.contains("pushed 12 (ack 12)"), "line: {line}");
        assert!(!line.contains("pushed 12 (o"), "never the selected wording");
    }

    /// E5.1: push selected 12, ack 0 is an error, not "pushed 12".
    #[test]
    fn a_zero_ack_pass_produces_an_error_tone() {
        let now = 1_000_000;
        let status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            now: now + 1_000,
            last_passes: vec![PassRecord {
                push_selected: 12,
                push_ack: 0,
                push_failed: true,
                finished_at: now,
                ..pass_record(now)
            }],
            ..CloudStatus::default()
        };
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Error, "a zero ack must not be green");
        assert!(
            line.contains("push selected 12, ack 0 — server stored nothing"),
            "line: {line}"
        );
    }

    /// E5.3: a pull that returned rows but landed none is Warn, never green.
    #[test]
    fn a_filtered_pull_is_warn_not_ok() {
        let now = 1_000_000;
        let status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            last_success_at: Some(now),
            now: now + 1_000,
            last_passes: vec![PassRecord {
                pull_returned: 5,
                pull_own: 4,
                pull_dup: 1,
                finished_at: now,
                ..pass_record(now)
            }],
            ..CloudStatus::default()
        };
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Warn, "filtered pull must not be green");
        assert!(
            line.contains("pull returned 5, all filtered (own 4, dup 1)"),
            "line: {line}"
        );
    }

    /// E5.4: an insert-only pull is green and names inserted/updated.
    #[test]
    fn a_pull_that_lands_rows_is_ok_and_names_inserted_and_updated() {
        let now = 1_000_000;
        let status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            last_success_at: Some(now),
            last_pull_landed_at: Some(now),
            now: now + 2_000,
            last_passes: vec![PassRecord {
                pull_returned: 5,
                pull_inserted: 2,
                pull_updated: 1,
                pull_own: 1,
                pull_dup: 1,
                finished_at: now,
                ..pass_record(now)
            }],
            ..CloudStatus::default()
        };
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Ok);
        assert!(
            line.contains("pulled 3 (returned 5, inserted 2, updated 1, filtered 2)"),
            "line: {line}"
        );
        assert!(line.contains("last row 2s ago"), "line: {line}");
    }

    /// E5.7 / RC-14: a 0/0 pass that returned `Open` is not green.
    #[test]
    fn a_zero_zero_pass_is_not_green() {
        let now = 1_000_000;
        let status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            last_success_at: Some(now),
            last_outcome: Some(SyncOutcome {
                stats: albion_rust_cloud::SyncStats::default(),
                state: GateState::Open,
                finished_at: now,
                push_watermark_after: 0,
                changed: false,
            }),
            now: now + 1_000,
            last_passes: vec![pass_record(now)],
            ..CloudStatus::default()
        };
        let (line, tone) = status.line();
        assert_ne!(tone, CloudTone::Ok, "a 0/0 pass must never be green");
        assert_eq!(tone, CloudTone::Neutral, "line: {line}");
        assert!(line.contains("pushed 0 (ack 0)"), "line: {line}");
        assert!(line.contains("pulled 0 (returned 0)"), "line: {line}");
    }

    /// E5.6 / E5.8: the diagnostics list the last five passes with device,
    /// server and endpoint so two PCs can be compared.
    #[test]
    fn diagnostics_lists_last_five_passes() {
        let now = 1_000_000;
        let mut passes = Vec::new();
        for index in 0..6i64 {
            passes.push(PassRecord {
                server: 2,
                device: "device-phase4".to_string(),
                finished_at: now + index * 1_000,
                push_selected: 10 + index as usize,
                push_ack: 10 + index as usize,
                pull_returned: 1,
                pull_inserted: 1,
                ..pass_record(now)
            });
        }
        let status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            passes: 22,
            last_ack_at: Some(now + 6_000),
            last_pull_landed_at: Some(now + 6_000),
            last_passes: passes,
            now: now + 7_000,
            ..CloudStatus::default()
        };
        let block = status.diagnostics_block(2, "https://example.invalid");
        assert!(block.contains("device=device-phase4"), "block: {block}");
        assert!(block.contains("server=2"), "block: {block}");
        assert!(
            block.contains("endpoint=https://example.invalid"),
            "block: {block}"
        );
        let lines: Vec<&str> = block.lines().collect();
        assert_eq!(lines.len(), 6, "header + last five passes, got {block}");
        assert!(block.contains("selected=15 ack=15"), "block: {block}");
        assert!(block.contains("wm 0->0"), "watermarks are named");
        assert!(
            block.contains("inserted=1 updated=0"),
            "pull figures are named"
        );
    }

    /// Phase 4.9: the status line reads the pending count from the persisted
    /// pass record instead of running a pending query per frame.
    #[test]
    fn status_line_reads_pending_from_the_pass_record() {
        let dir =
            std::env::temp_dir().join(format!("albion-rust-ui-pending-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("tempdir");
        let db_path = dir.join("observations.sqlite");
        let record = PassRecord {
            finished_at: 1_000,
            pending: 7,
            push_selected: 3,
            push_ack: 0,
            pull_returned: 0,
            ..Default::default()
        };
        {
            let store = Store::open(&db_path).expect("open");
            store
                .set_meta(
                    albion_rust_cloud::CLOUD_LAST_PASSES_KEY,
                    &serde_json::to_string(&vec![record.clone()]).unwrap(),
                )
                .unwrap();
        }
        let controller = CloudController::new(db_path.clone(), ServerId::Asia);
        let status = controller.status(&cloud(true, "hunter2"));
        assert_eq!(status.pending.total(), 7, "pending from the record");
        assert_eq!(status.last_passes.len(), 1);
        assert_eq!(status.last_passes[0].pending, 7);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn error_line_names_the_kind_and_failing_step() {
        let status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Open),
            worker_running: true,
            last_error: Some("network: timed out".to_string()),
            last_error_kind: Some(SyncErrorKind::Network),
            last_error_step: Some("push batch 2/4".to_string()),
            now: 1_000_000,
            ..CloudStatus::default()
        };
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Error);
        assert!(line.contains("[network]"));
        assert!(line.contains("(push batch 2/4)"));
    }
}
