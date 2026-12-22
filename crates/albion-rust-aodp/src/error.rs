use std::time::Duration;

use thiserror::Error;

/// Errors from the AODP read client.
#[derive(Debug, Error)]
pub enum AodpError {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("unexpected status {status}: {body}")]
    Status { status: u16, body: String },
    #[error("rate limited by AODP (retry after {retry_after:?})")]
    RateLimited { retry_after: Option<Duration> },
    #[error("response decode error: {0}")]
    Decode(String),
    #[error("invalid request: {0}")]
    Invalid(String),
}
