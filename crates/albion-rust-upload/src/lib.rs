//! PoW solver, ingest HTTP client, bounded queue, dedup, and backoff.
//!
//! M4 implements the AODP upload path: observations are turned into
//! `marketorders.ingest` payloads, enqueued in a crash-safe SQLite queue, and
//! drained by a bounded-concurrency worker that solves the `/pow` challenge per
//! POST. The PoW handshake is a Rust port of the MIT
//! `ao-data/albiondata-client` `client/uploader_http_pow.go`; see
//! `THIRD_PARTY_NOTICES.md` and `docs/PROTOCOL.md` §3.

pub mod client;
pub mod payload;
pub mod pow;
pub mod queue;
pub mod worker;

pub use client::{IngestClient, UploadError};
pub use payload::{
    IngestMessage, IngestOrder, MarketUpload, TOPIC_BANDIT_EVENT, TOPIC_FESTIVITIES,
    TOPIC_GOLD_PRICES, TOPIC_MARKET_HISTORIES, TOPIC_MARKET_ORDERS, build_message,
};
pub use pow::{Challenge, NonceSource, ascii_bits, digest_hex, solve, verify};
pub use queue::{
    EnqueueOutcome, Queue, QueueDiagnostics, QueueError, QueueStats, QueuedJob, dedup_key,
};
pub use worker::{PauseFlag, RunSummary, Uploader, UploaderConfig};

pub fn self_check() {
    let _ = albion_rust_core::UploadHost(albion_rust_core::ServerId::Asia).base_url();
    let _ = crate::payload::TOPIC_MARKET_ORDERS;
    let _ = crate::pow::NonceSource::Counter(0);
}
