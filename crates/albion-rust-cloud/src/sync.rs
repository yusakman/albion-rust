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

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use albion_rust_core::ServerId;
use albion_rust_core::clock::unix_millis;
use albion_rust_store::{CloudPushGold, CloudPushHistory, CloudPushOrder, Store, StoreError};

use crate::client::{CloudError, SupabaseClient};
use crate::gateway::{Gate, GateState};
use crate::payload::{CloudPull, CloudRow};

const PUSH_WATERMARK_KEY: &str = "cloud_push_watermark";
const PULL_WATERMARK_KEY: &str = "cloud_pull_watermark";
/// Backstop tick when no store write happened (e.g. a push retry is due).
const IDLE_TICK: Duration = Duration::from_secs(60);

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
}

/// Shared status the UI reads (cheap snapshot; never blocks on the network).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerStatus {
    pub running: bool,
    pub state: Option<GateState>,
    pub last_error: Option<String>,
    pub last_outcome: Option<SyncOutcome>,
    pub passes: u64,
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
        let thread = {
            let handle = handle.clone();
            let status = Arc::clone(&status);
            std::thread::spawn(move || {
                run_loop(db_path, config, gate, client, handle, status);
            })
        };
        Ok(Self {
            handle,
            thread: Some(thread),
            status,
        })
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
) {
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            set_error(&status, format!("start sync runtime: {error}"));
            return;
        }
    };

    let mut last_pass: Option<Instant> = None;
    loop {
        wait_for_nudge(&handle, config.idle_tick);
        if handle.stop.load(Ordering::SeqCst) {
            break;
        }
        if last_pass.is_some_and(|at| at.elapsed() < Duration::from_millis(500)) {
            continue;
        }
        last_pass = Some(Instant::now());

        match run_pass(&db_path, &config, &mut gate, &client, &runtime) {
            Ok(outcome) => {
                let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
                guard.state = Some(outcome.state);
                guard.last_error = None;
                guard.last_outcome = Some(outcome);
                guard.passes += 1;
            }
            Err(error) => set_error(&status, cloud_error_text(&error)),
        }
    }
    let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
    guard.running = false;
}

fn cloud_error_text(error: &CloudError) -> String {
    match error {
        CloudError::Unauthorized => "wrong password or revoked device".to_string(),
        other => other.to_string(),
    }
}

fn set_error(status: &Arc<Mutex<WorkerStatus>>, message: String) {
    let mut guard = status.lock().unwrap_or_else(|e| e.into_inner());
    if message.contains("wrong password") {
        guard.state = Some(GateState::Rejected);
    }
    guard.last_error = Some(message);
}

fn wait_for_nudge(handle: &SyncHandle, timeout: Duration) {
    let (lock, condvar) = &*handle.nudge;
    let guard = lock.lock().unwrap_or_else(|error| error.into_inner());
    let (mut guard, _timed_out) = condvar
        .wait_timeout_while(guard, timeout, |nudged| !*nudged)
        .unwrap_or_else(|error| error.into_inner());
    *guard = false;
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
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|error| CloudError::Decode(format!("start sync runtime: {error}")))?;
    let config = SyncConfig {
        server,
        timeout,
        ..SyncConfig::default()
    };
    run_pass(&db_path.to_path_buf(), &config, gate, &client, &runtime)
}

/// One push+pull pass. Returns the gate state after the pass (a rejected key
/// is reported as an outcome, not a transport error, so the UI can say "wrong
/// password" instead of "http error").
fn run_pass(
    db_path: &PathBuf,
    config: &SyncConfig,
    gate: &mut Gate,
    client: &SupabaseClient,
    runtime: &tokio::runtime::Runtime,
) -> Result<SyncOutcome, CloudError> {
    let mut store = Store::open(db_path).map_err(|error| {
        CloudError::Decode(format!("open local store {}: {error}", db_path.display()))
    })?;
    let mut stats = SyncStats::default();

    match push(&mut store, config, gate, client, runtime, &mut stats) {
        Ok(()) => {}
        Err(CloudError::Unauthorized) => {
            gate.observe(GateState::Rejected);
            return Ok(SyncOutcome {
                stats,
                state: GateState::Rejected,
                finished_at: now_millis(),
            });
        }
        Err(error) => return Err(error),
    }

    match pull(&mut store, config, gate, client, runtime, &mut stats) {
        Ok(()) => {}
        Err(CloudError::Unauthorized) => {
            gate.observe(GateState::Rejected);
            return Ok(SyncOutcome {
                stats,
                state: GateState::Rejected,
                finished_at: now_millis(),
            });
        }
        Err(error) => return Err(error),
    }

    Ok(SyncOutcome {
        stats,
        state: GateState::Open,
        finished_at: now_millis(),
    })
}

fn push(
    store: &mut Store,
    config: &SyncConfig,
    gate: &Gate,
    client: &SupabaseClient,
    runtime: &tokio::runtime::Runtime,
    stats: &mut SyncStats,
) -> Result<(), CloudError> {
    loop {
        let watermark = read_watermark(store, PUSH_WATERMARK_KEY);
        let (orders, histories, gold) = store
            .cloud_push_rows(i64::from(config.server.numeric()), watermark)
            .map_err(store_error)?;
        if orders.is_empty() && histories.is_empty() && gold.is_empty() {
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

        for batch in crate::payload::chunks(&rows) {
            runtime.block_on(client.ingest(gate.key(), batch))?;
        }

        stats.pushed_orders += orders.len();
        stats.pushed_histories += histories.len();
        stats.pushed_gold += gold.len();
        write_watermark(store, PUSH_WATERMARK_KEY, newest);
    }
}

fn pull(
    store: &mut Store,
    config: &SyncConfig,
    gate: &Gate,
    client: &SupabaseClient,
    runtime: &tokio::runtime::Runtime,
    stats: &mut SyncStats,
) -> Result<(), CloudError> {
    let watermark = read_watermark(store, PULL_WATERMARK_KEY);
    let pull: CloudPull = runtime.block_on(client.pull(gate.key(), config.server, watermark))?;
    if pull.is_empty() {
        return Ok(());
    }

    let (orders, histories, gold) = pulled_rows(&pull, gate.key());

    let pulled = store
        .insert_cloud_rows(&orders, &histories, &gold)
        .map_err(store_error)?;
    stats.pulled_orders = pulled.orders;
    stats.pulled_histories = pulled.histories;
    stats.pulled_gold = pulled.gold;

    if let Some(newest) = pull.newest_observed_at() {
        write_watermark(store, PULL_WATERMARK_KEY, newest);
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

fn read_watermark(store: &Store, key: &str) -> i64 {
    store
        .get_meta(key)
        .ok()
        .flatten()
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0)
}

fn write_watermark(store: &Store, key: &str, value: i64) {
    let _ = store.set_meta(key, &value.to_string());
}

fn now_millis() -> i64 {
    unix_millis(std::time::SystemTime::now())
}

fn store_error(error: StoreError) -> CloudError {
    CloudError::Decode(format!("local store: {error}"))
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
}
