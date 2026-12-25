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

/// Request body for `cloud_ingest`.
#[derive(Debug, Serialize)]
struct IngestBody<'a> {
    p_key: &'a str,
    p_rows: &'a [CloudRow],
}

/// Request body for `cloud_pull`.
#[derive(Debug, Serialize)]
struct PullBody<'a> {
    p_key: &'a str,
    p_server: i64,
    p_since: i64,
}

/// Response body of `cloud_ingest`.
#[derive(Debug, Deserialize)]
struct IngestResponse {
    #[serde(default)]
    ok: bool,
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
    pub async fn ingest(&self, key: &str, rows: &[CloudRow]) -> Result<(), CloudError> {
        let url = format!("{}/rest/v1/rpc/cloud_ingest", self.base_url);
        let body = serde_json::to_string(&IngestBody {
            p_key: key,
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
        Ok(())
    }

    /// Pull every row for `server` newer than `since` (unix millis of
    /// `observed_at`).
    pub async fn pull(
        &self,
        key: &str,
        server: ServerId,
        since: i64,
    ) -> Result<CloudPull, CloudError> {
        let url = format!("{}/rest/v1/rpc/cloud_pull", self.base_url);
        let body = serde_json::to_string(&PullBody {
            p_key: key,
            p_server: i64::from(server.numeric()),
            p_since: since,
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
