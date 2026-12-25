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
    Gate, GateState, SyncConfig, SyncOutcome, SyncWorker, WorkerStatus, sync_once,
};
use albion_rust_core::ServerId;
use albion_rust_core::config::CloudConfig;

/// Retry/backstop interval for the background worker.
const IDLE_TICK: Duration = Duration::from_secs(60);
/// Request timeout for a sync pass.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

type ManualResult = Result<SyncOutcome, String>;

/// Tone of the status line, so the UI can color it without re-deriving state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CloudTone {
    Off,
    Waiting,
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
    pub manual_in_flight: bool,
    pub manual_result: Option<String>,
    pub passes: u64,
}

impl CloudStatus {
    /// The single status line shown under the cloud toggle.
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
            if let Some(outcome) = self.last_outcome {
                let stats = outcome.stats;
                return (
                    format!(
                        "Shared cloud: {error} — last good pass pushed {} · pulled {}",
                        stats.pushed(),
                        stats.pulled()
                    ),
                    CloudTone::Error,
                );
            }
            return (format!("Shared cloud: {error}"), CloudTone::Error);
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
        let Some(outcome) = self.last_outcome else {
            return (
                "Shared cloud: waiting for first sync...".to_string(),
                CloudTone::Waiting,
            );
        };
        let stats = outcome.stats;
        let now = albion_rust_core::clock::unix_millis(std::time::SystemTime::now());
        let since = if outcome.finished_at > 0 {
            format_since(((now - outcome.finished_at).max(0) / 1000) as u64)
        } else {
            "just now".to_string()
        };
        (
            format!(
                "Shared cloud: synced {} ago — pushed {} (o{} h{} g{}) · pulled {} (o{} h{} g{})",
                since,
                stats.pushed(),
                stats.pushed_orders,
                stats.pushed_histories,
                stats.pushed_gold,
                stats.pulled(),
                stats.pulled_orders,
                stats.pulled_histories,
                stats.pulled_gold,
            ),
            CloudTone::Ok,
        )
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
                        "manual sync pushed {} (o{} h{} g{}) · pulled {} (o{} h{} g{})",
                        stats.pushed(),
                        stats.pushed_orders,
                        stats.pushed_histories,
                        stats.pushed_gold,
                        stats.pulled(),
                        stats.pulled_orders,
                        stats.pulled_histories,
                        stats.pulled_gold,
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
        CloudStatus {
            enabled: config.enabled,
            password_set: !config.password.trim().is_empty(),
            worker_running: worker_active && worker_status.running,
            worker_active,
            gate: worker_status.state,
            last_outcome: worker_status.last_outcome,
            last_error: self.last_error.clone().or(worker_status.last_error),
            manual_in_flight: self.manual_in_flight,
            manual_result: self.manual_result.clone(),
            passes: worker_status.passes,
        }
    }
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
        assert_eq!(ready.line().1, CloudTone::Waiting);
        assert!(ready.line().0.contains("waiting"));
    }

    #[test]
    fn rejected_gate_and_last_outcome_render_distinct_tones() {
        let mut status = CloudStatus {
            enabled: true,
            password_set: true,
            gate: Some(GateState::Rejected),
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
        });
        let (line, tone) = status.line();
        assert_eq!(tone, CloudTone::Ok);
        assert!(line.contains("pushed 2"));
        assert!(line.contains("pulled 3"));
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
}
