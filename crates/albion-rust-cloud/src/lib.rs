//! Shared-cloud sync for Albion Rust.
//!
//! Two clients (you and your partner) keep the same market data without
//! searching the same items twice: every new local observation is pushed to a
//! shared Postgres project (Supabase) and every row the partner pushed is
//! pulled back into the local SQLite store, where the existing queries and the
//! change-driven UI refresh pick it up unchanged.
//!
//! Two-auth model:
//!
//! 1. A **publishable key** (baked into [`builtin`]) identifies the project.
//!    It grants nothing: the shared tables have RLS with no anon policies.
//! 2. A **shared password** (typed by the user, stored in `config.toml`) is the
//!    real gate. It never goes to the server: the client derives
//!    `device_key = sha256(password)` ([`gateway`]) and the `cloud_pull` /
//!    `cloud_ingest` RPCs accept only a key whose hash is registered in
//!    `shared_devices`.
//!
//! Sync never runs on the capture/decode thread: [`SyncWorker`] is a plain
//! thread that wakes on a notification from the store writer or on a periodic
//! timer, and hands failures back through [`WorkerStatus`] for the UI.

pub mod builtin;
pub mod client;
pub mod gateway;
pub mod payload;
pub mod sync;

pub use client::{CloudError, IngestAck, IngestOutcome, SupabaseClient};
pub use gateway::{
    DEVICE_ID_META_KEY, DEVICE_ID_SEEDED_META_KEY, Gate, GateState, device_key, new_device_id,
};
pub use payload::{
    CloudGold, CloudGoldRow, CloudHistory, CloudHistoryRow, CloudOrder, CloudOrderRow, CloudPull,
    CloudRow, PushBatch, ROW_BATCH, chunks,
};
pub use sync::{
    CLOUD_LAST_PASSES_KEEP, CLOUD_LAST_PASSES_KEY, CLOUD_LAST_PASSES_MAX_BYTES, CloudTransport,
    DeviceIdentity, PassClock, PassRecord, PassReport, STALL_WARN_PASSES, SupabaseTransport,
    SyncConfig, SyncError, SyncErrorKind, SyncHandle, SyncOutcome, SyncStats, SyncWorker, Trigger,
    WorkerStatus, cloud_source, pass_record, persist_pass_record, pulled_rows,
    pulled_rows_with_stats, read_last_passes, sync_once, sync_once_with_transport,
    sync_once_with_transport_clock,
};

pub fn self_check() {
    let _ = albion_rust_core::ServerId::Asia;
    let _ = builtin::SUPABASE_URL;
}
