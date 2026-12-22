//! Async ingest HTTP client: `/pow` challenge fetch and form POST.
//!
//! Mirrors `ao-data/albiondata-client`'s `httpUploaderPow`: `GET {host}/pow`
//! returns `{key, wanted}`, and a solved message is `POST`ed as
//! `application/x-www-form-urlencoded` to `{host}/pow/{topic}` with `key`,
//! `solution`, `serverid`, `natsmsg` and `identifier`.

use std::time::Duration;

use albion_rust_core::{ServerId, UploadHost};
use reqwest::Client;
use serde::Serialize;
use thiserror::Error;

use crate::pow::Challenge;
use crate::queue::QueueError;

/// Errors from the ingest client and worker.
#[derive(Debug, Error)]
pub enum UploadError {
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("unexpected status {status}: {body}")]
    Status { status: u16, body: String },
    #[error("challenge decode error: {0}")]
    Challenge(String),
    #[error("no proof-of-work solution found for challenge")]
    Unsatisfied,
    #[error("queue error: {0}")]
    Queue(#[from] QueueError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// `application/x-www-form-urlencoded` body of an ingest POST.
#[derive(Debug, Serialize)]
struct PowForm<'a> {
    key: &'a str,
    solution: &'a str,
    serverid: u8,
    natsmsg: &'a str,
    identifier: &'a str,
}

/// HTTP client for one ingest host.
#[derive(Debug, Clone)]
pub struct IngestClient {
    http: Client,
    base_url: String,
    user_agent: String,
}

impl IngestClient {
    /// Build a client for an explicit base URL (used for `--endpoint` overrides
    /// and tests, where the base may be plain `http://127.0.0.1:port`).
    pub fn new(base_url: impl Into<String>, timeout: Duration) -> Result<Self, UploadError> {
        let http = Client::builder().timeout(timeout).build()?;
        Ok(Self {
            http,
            base_url: base_url.into().trim_end_matches('/').to_string(),
            user_agent: format!("albion-rust/{}", env!("CARGO_PKG_VERSION")),
        })
    }

    /// Build a client for a game server's ingest host.
    pub fn from_server(server: ServerId, timeout: Duration) -> Result<Self, UploadError> {
        Self::new(UploadHost(server).base_url(), timeout)
    }

    #[must_use]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Fetch a fresh PoW challenge.
    pub async fn challenge(&self) -> Result<Challenge, UploadError> {
        let url = format!("{}/pow", self.base_url);
        let response = self
            .http
            .get(url)
            .header(reqwest::header::USER_AGENT, &self.user_agent)
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(UploadError::Status {
                status: status.as_u16(),
                body,
            });
        }
        serde_json::from_str(&body).map_err(|error| UploadError::Challenge(error.to_string()))
    }

    /// Submit a solved message, returning the HTTP status code.
    pub async fn submit(
        &self,
        topic: &str,
        challenge: &Challenge,
        solution: &str,
        server: ServerId,
        natsmsg: &str,
        identifier: &str,
    ) -> Result<u16, UploadError> {
        let url = format!("{}/pow/{topic}", self.base_url);
        let form = PowForm {
            key: &challenge.key,
            solution,
            serverid: server.numeric(),
            natsmsg,
            identifier,
        };
        let response = self
            .http
            .post(url)
            .header(reqwest::header::USER_AGENT, &self.user_agent)
            .form(&form)
            .send()
            .await?;
        Ok(response.status().as_u16())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base_url_override_is_trimmed() {
        let client =
            IngestClient::new("http://127.0.0.1:8080/", Duration::from_secs(1)).expect("client");
        assert_eq!(client.base_url(), "http://127.0.0.1:8080");
    }

    #[test]
    fn server_client_uses_upload_host() {
        let client =
            IngestClient::from_server(ServerId::Asia, Duration::from_secs(1)).expect("client");
        assert_eq!(client.base_url(), "https://pow.east.albion-online-data.com");
    }

    #[test]
    fn pow_form_is_url_encoded() {
        let form = PowForm {
            key: "abc",
            solution: "00000000000000000000000000000000",
            serverid: 2,
            natsmsg: "{\"Orders\":[]}",
            identifier: "id-1",
        };
        let encoded = serde_urlencoded::to_string(&form).expect("encode");
        assert!(encoded.contains("key=abc"));
        assert!(encoded.contains("serverid=2"));
        assert!(encoded.contains("solution=00000000000000000000000000000000"));
        assert!(encoded.contains("natsmsg=%7B%22Orders%22%3A%5B%5D%7D"));
        assert!(encoded.contains("identifier=id-1"));
    }
}
