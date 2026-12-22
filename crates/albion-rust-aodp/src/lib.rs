//! AODP read API client (Track A).
//!
//! Only the read-only aggregate endpoints are implemented here; the ingest/PoW
//! path lives in `albion-rust-upload`. The primary endpoint is
//! `GET /api/v2/stats/prices/{ids}?locations=&qualities=`, which returns one row
//! per (item, city, quality) with the cheapest listing and highest buy order.
//!
//! Requests are always sent with gzip encoding: AODP throttles clients that do
//! not send `Accept-Encoding` to one request per five minutes (see `PLAN.md`
//! §3.3). All three game servers are supported via `ServerId`.

pub mod error;
pub mod prices;

pub use error::AodpError;
pub use prices::{PriceRow, PricesRequest, ReadClient, parse_price_date};

pub fn self_check() {
    let _ = albion_rust_core::ReadApiHost(albion_rust_core::ServerId::Asia).base_url();
    let _ = PricesRequest::new(["T4_SOUL"]);
}
