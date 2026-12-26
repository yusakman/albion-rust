//! Supabase PostgREST client for the two shared-cloud RPCs.
//!
//! Calls `POST {url}/rest/v1/rpc/cloud_ingest` and `.../cloud_pull` with the
//! project's publishable key in both the `apikey` and `Authorization` headers
//! (PostgREST wants both) and `sha256(password)` in the JSON body as `p_key`.
//! The RPCs compare `p_key` against `shared_devices.key_hash`; a miss comes
//! back as SQLSTATE `28000`, surfaced as [`CloudError::Unauthorized`].

use std::time::Duration;

use albion_rust_core::ServerId;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::builtin::{SUPABASE_PUBLISHABLE_KEY, SUPABASE_URL};
use crate::payload::{CloudPull, CloudRow};

/// Counts the RPC reports for one `cloud_ingest` call. `None` on a field means
/// the server did not return it in the payload (see [`IngestAck::observed`]).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestAck {
    pub orders: Option<usize>,
    pub histories: Option<usize>,
    pub gold: Option<usize>,
}

impl IngestAck {
    /// True when the server echoed at least one of the three counts. An old
    /// server that returns only `{"ok":true}` leaves this false, and the push
    /// must advance optimistically instead of claiming the rows were verified.
    #[must_use]
    pub fn observed(&self) -> bool {
        self.orders.is_some() || self.histories.is_some() || self.gold.is_some()
    }

    /// Total stored count when the server returned all three counts, else
    /// `None` (unknown).
    #[must_use]
    pub fn total_known(&self) -> Option<usize> {
        match (self.orders, self.histories, self.gold) {
            (Some(o), Some(h), Some(g)) => Some(o + h + g),
            _ => None,
        }
    }
}

/// The result of one `cloud_ingest` call: an `ok:true` response carrying an
/// optional stored-count echo (`0.2`). `ok:false` is a hard error, not a
/// zero-stored ack.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestOutcome {
    pub ack: IngestAck,
}

/// Errors from the shared-cloud client.
#[derive(Debug, Error)]
pub enum CloudError {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("unexpected status {status}: {body}")]
    Status { status: u16, body: String },
    #[error("unauthorized: wrong password or revoked device")]
    Unauthorized,
    #[error("decode error: {0}")]
    Decode(String),
}

/// Request body for `cloud_ingest`. `p_device` is the per-install identity the
/// server stamps on each row (Phase 1.1); `p_key` alone is the gate.
#[derive(Debug, Serialize)]
struct IngestBody<'a> {
    p_key: &'a str,
    p_device: &'a str,
    p_rows: &'a [CloudRow],
}

/// Request body for `cloud_pull`. Includes `p_device` so a server can exclude
/// the caller's own rows; the client also filters on `device` itself.
///
/// Phase 3: `p_since_seq` is the monotonic cursor (`ingest_seq`) the server
/// pages by, and `p_limit` caps the page. `p_since` (the `observed_at` cursor)
/// is kept for old servers that do not know the seq/length fields yet.
#[derive(Debug, Serialize)]
struct PullBody<'a> {
    p_key: &'a str,
    p_device: &'a str,
    p_server: i64,
    p_since: i64,
    p_since_seq: i64,
    p_limit: usize,
}

/// Response body of `cloud_ingest`. `ok` defaults to false so a body that
/// omits it (or a non-object) is a failure. The three counts are optional: an
/// upgraded server returns them, an older one returns only `ok`.
#[derive(Debug, Deserialize)]
struct IngestResponse {
    #[serde(default)]
    ok: bool,
    #[serde(default)]
    orders: Option<usize>,
    #[serde(default)]
    histories: Option<usize>,
    #[serde(default)]
    gold: Option<usize>,
}

/// PostgREST error body, used to spot the SQLSTATE the gate raises.
#[derive(Debug, Deserialize)]
struct ErrorBody {
    code: Option<String>,
}

/// Client for one Supabase project's shared-cloud RPCs.
#[derive(Debug, Clone)]
pub struct SupabaseClient {
    http: Client,
    base_url: String,
    publishable_key: String,
    user_agent: String,
}

impl SupabaseClient {
    /// Client for the baked-in project ([`SUPABASE_URL`] /
    /// [`SUPABASE_PUBLISHABLE_KEY`]).
    pub fn builtin(timeout: Duration) -> Result<Self, CloudError> {
        Self::new(SUPABASE_URL, SUPABASE_PUBLISHABLE_KEY, timeout)
    }

    /// Client for an explicit project URL and publishable key (tests / a mock
    /// server).
    pub fn new(
        base_url: impl Into<String>,
        publishable_key: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self, CloudError> {
        let http = Client::builder().timeout(timeout).build()?;
        Ok(Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            publishable_key: publishable_key.into(),
            user_agent: format!("albion-rust/{}", env!("CARGO_PKG_VERSION")),
        })
    }

    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Push a batch of rows. Idempotent: `on conflict do nothing` server-side.
    /// The returned outcome echoes the server's stored counts when present;
    /// `ok:false` is a failed push (a `Decode` error, never a zero ack).
    ///
    /// `device` is the per-install identity (`p_device`) the server stamps on
    /// every row; pass `""` only for an old server/mock that does not know the
    /// field yet (Phase 1.2 fallback).
    pub async fn ingest(
        &self,
        key: &str,
        device: &str,
        rows: &[CloudRow],
    ) -> Result<IngestOutcome, CloudError> {
        let url = format!("{}/rest/v1/rpc/cloud_ingest", self.base_url);
        let body = serde_json::to_string(&IngestBody {
            p_key: key,
            p_device: device,
            p_rows: rows,
        })
        .map_err(|error| CloudError::Decode(error.to_string()))?;
        let response = self
            .http
            .post(url)
            .header(reqwest::header::USER_AGENT, &self.user_agent)
            .header("apikey", &self.publishable_key)
            .header(
                reqwest::header::AUTHORIZATION,
                format!("Bearer {}", self.publishable_key),
            )
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await?;
        let status = response.status().as_u16();
        let text = response.text().await.unwrap_or_default();
        if is_unauthorized(status, &text) {
            return Err(CloudError::Unauthorized);
        }
        if !(200..300).contains(&status) {
            return Err(CloudError::Status { status, body: text });
        }
        let parsed: IngestResponse =
            serde_json::from_str(&text).map_err(|error| CloudError::Decode(error.to_string()))?;
        if !parsed.ok {
            return Err(CloudError::Decode(
                "cloud_ingest returned ok=false".to_string(),
            ));
        }
        Ok(IngestOutcome {
            ack: IngestAck {
                orders: parsed.orders,
                histories: parsed.histories,
                gold: parsed.gold,
            },
        })
    }

    /// Pull one page of rows for `server` newer than the cursor.
    ///
    /// `since` is the legacy `observed_at` cursor (unix millis), kept for
    /// servers that predate Phase 3; `since_seq` is the monotonic `ingest_seq`
    /// cursor (`p_since_seq`); `limit` is the page size (`p_limit`). An
    /// upgraded server pages by `p_since_seq` and returns `next_seq` in the
    /// response. `device` is sent as `p_device` so the server can exclude the
    /// caller's own rows; the client filters on `device` too.
    pub async fn pull(
        &self,
        key: &str,
        device: &str,
        server: ServerId,
        since: i64,
        since_seq: i64,
        limit: usize,
    ) -> Result<CloudPull, CloudError> {
        let url = format!("{}/rest/v1/rpc/cloud_pull", self.base_url);
        let body = serde_json::to_string(&PullBody {
            p_key: key,
            p_device: device,
            p_server: i64::from(server.numeric()),
            p_since: since,
            p_since_seq: since_seq,
            p_limit: limit,
        })
        .map_err(|error| CloudError::Decode(error.to_string()))?;
        let response = self
            .http
            .post(url)
            .header(reqwest::header::USER_AGENT, &self.user_agent)
            .header("apikey", &self.publishable_key)
            .header(
                reqwest::header::AUTHORIZATION,
                format!("Bearer {}", self.publishable_key),
            )
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await?;
        let status = response.status().as_u16();
        let text = response.text().await.unwrap_or_default();
        if is_unauthorized(status, &text) {
            return Err(CloudError::Unauthorized);
        }
        if !(200..300).contains(&status) {
            return Err(CloudError::Status { status, body: text });
        }
        serde_json::from_str(&text).map_err(|error| CloudError::Decode(error.to_string()))
    }
}

/// PostgREST returns the SQLSTATE the gate raises (`28000`) in the body; some
/// setups also map it to a 401/403. Treat any of those as unauthorized.
fn is_unauthorized(status: u16, body: &str) -> bool {
    if status == 401 || status == 403 {
        return true;
    }
    serde_json::from_str::<ErrorBody>(body)
        .ok()
        .and_then(|error| error.code)
        .is_some_and(|code| code == "28000")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_endpoint_is_trimmed() {
        let client = SupabaseClient::builtin(Duration::from_secs(1)).expect("client");
        assert!(!client.base_url().ends_with('/'));
        assert!(client.base_url().starts_with("https://"));
    }

    #[test]
    fn unauthorized_is_detected_from_the_sqlstate_body() {
        let body = r#"{"code":"28000","details":null,"hint":null,"message":"unauthorized"}"#;
        assert!(is_unauthorized(400, body));
        assert!(is_unauthorized(403, ""));
        assert!(!is_unauthorized(200, r#"{"orders":[]}"#));
    }
}
