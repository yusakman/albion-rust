//! Bounded-concurrency upload worker with retry/backoff.
//!
//! Claims due jobs from the persistent [`Queue`], solves a fresh PoW challenge
//! per POST, and records the outcome. Failed jobs are rescheduled with
//! exponential backoff up to [`UploaderConfig::max_attempts`], then parked as
//! `failed`. Concurrency is capped by a semaphore so a slow server cannot
//! stampede or spin up unbounded tasks.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use albion_rust_albion::Observation;
use albion_rust_core::clock::unix_millis;
use albion_rust_core::{Clock, ServerId, SystemClock};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

use crate::client::{IngestClient, UploadError};
use crate::payload::{self, IngestMessage};
use crate::pow::{self, NonceSource};
use crate::queue::{EnqueueOutcome, Queue, QueuedJob};

/// Runtime pause toggle for the upload worker.
///
/// Pausing stops the worker from claiming new jobs while leaving the persistent
/// queue untouched, so a resumed worker drains exactly the backlog that built
/// up. Cloning shares the same underlying flag.
#[derive(Debug, Clone, Default)]
pub struct PauseFlag {
    paused: Arc<AtomicBool>,
}

impl PauseFlag {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn pause(&self) {
        self.paused.store(true, Ordering::SeqCst);
    }

    pub fn resume(&self) {
        self.paused.store(false, Ordering::SeqCst);
    }

    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::SeqCst)
    }
}

/// Tunables for an [`Uploader`].
#[derive(Debug, Clone)]
pub struct UploaderConfig {
    /// Server whose ingest host (and `serverid`) uploads target.
    pub server: ServerId,
    /// Override base URL (tests / `--endpoint`); otherwise the server's host.
    pub base_url: Option<String>,
    /// Enabled topics (empty = all).
    pub topics: Vec<String>,
    /// When false the worker is started paused and uploads nothing.
    pub enabled: bool,
    /// Maximum simultaneous in-flight uploads.
    pub max_concurrency: usize,
    /// Attempts per job before it is parked as `failed`.
    pub max_attempts: u32,
    /// First backoff delay; doubles per attempt.
    pub backoff_base: Duration,
    /// Upper bound on the backoff delay.
    pub backoff_max: Duration,
    /// Per-request HTTP timeout.
    pub request_timeout: Duration,
}

impl Default for UploaderConfig {
    fn default() -> Self {
        Self {
            server: ServerId::Asia,
            base_url: None,
            topics: Vec::new(),
            enabled: false,
            max_concurrency: 2,
            max_attempts: 5,
            backoff_base: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            request_timeout: Duration::from_secs(30),
        }
    }
}

/// Outcome tally for one [`Uploader::run_once`] pass.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunSummary {
    pub accepted: u32,
    pub retried: u32,
    pub failed: u32,
    pub skipped: u32,
}

impl RunSummary {
    #[must_use]
    pub fn attempted(&self) -> u32 {
        self.accepted + self.retried + self.failed + self.skipped
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JobOutcome {
    Accepted,
    Retried,
    Failed,
    Skipped,
}

/// Drives the queue against one ingest host.
pub struct Uploader {
    client: IngestClient,
    queue: Arc<Mutex<Queue>>,
    config: UploaderConfig,
    clock: Arc<dyn Clock>,
    pause: PauseFlag,
}

impl std::fmt::Debug for Uploader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Uploader")
            .field("base_url", &self.client.base_url())
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl Uploader {
    /// Wrap an open queue, recovering any rows left `inflight` by a crash.
    pub fn new(mut queue: Queue, config: UploaderConfig) -> Result<Self, UploadError> {
        let recovered = queue.recover()?;
        if recovered > 0 {
            info!(recovered, "requeued in-flight uploads after restart");
        }
        let client = match &config.base_url {
            Some(url) => IngestClient::new(url.clone(), config.request_timeout)?,
            None => IngestClient::from_server(config.server, config.request_timeout)?,
        };
        let pause = PauseFlag::new();
        if !config.enabled {
            pause.pause();
        }
        Ok(Self {
            client,
            queue: Arc::new(Mutex::new(queue)),
            config,
            clock: Arc::new(SystemClock),
            pause,
        })
    }

    /// Use a custom clock (deterministic tests).
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// A shared handle to this uploader's pause flag.
    #[must_use]
    pub fn pause_flag(&self) -> PauseFlag {
        self.pause.clone()
    }

    /// Stop claiming new jobs; the queue is left intact.
    pub fn pause(&self) {
        self.pause.pause();
    }

    /// Resume draining the queue.
    pub fn resume(&self) {
        self.pause.resume();
    }

    #[must_use]
    pub fn is_paused(&self) -> bool {
        self.pause.is_paused()
    }

    #[must_use]
    pub fn base_url(&self) -> &str {
        self.client.base_url()
    }

    #[must_use]
    pub fn config(&self) -> &UploaderConfig {
        &self.config
    }

    /// Shared queue handle (for stats/inspection).
    #[must_use]
    pub fn queue(&self) -> Arc<Mutex<Queue>> {
        Arc::clone(&self.queue)
    }

    fn now_millis(&self) -> i64 {
        unix_millis(self.clock.now())
    }

    /// Build and enqueue the ingest message for an observation.
    ///
    /// Returns `None` when there is nothing to upload or the topic is disabled.
    pub fn enqueue_observation(
        &self,
        observation: &Observation,
        now: i64,
    ) -> Result<Option<EnqueueOutcome>, UploadError> {
        let Some(message) = payload::build_message(observation) else {
            return Ok(None);
        };
        if !message.is_enabled(&self.config.topics) {
            debug!(topic = %message.topic, "topic disabled; not enqueued");
            return Ok(None);
        }
        self.enqueue_message(&message, now).map(Some)
    }

    /// Enqueue a prepared message under the configured server.
    pub fn enqueue_message(
        &self,
        message: &IngestMessage,
        now: i64,
    ) -> Result<EnqueueOutcome, UploadError> {
        let identifier = uuid::Uuid::new_v4().to_string();
        let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
        Ok(queue.enqueue(
            &message.topic,
            self.config.server.numeric(),
            &message.payload,
            &identifier,
            now,
        )?)
    }

    /// Drain all currently-due jobs (including backoff-eligible retries).
    ///
    /// While paused (or when [`UploaderConfig::enabled`] is false) no jobs are
    /// claimed and an empty summary is returned, leaving the queue untouched.
    pub async fn run_once(&self) -> Result<RunSummary, UploadError> {
        if self.pause.is_paused() {
            debug!("uploader paused; queue left intact");
            return Ok(RunSummary::default());
        }
        let semaphore = Arc::new(Semaphore::new(self.config.max_concurrency.max(1)));
        let mut tasks: JoinSet<JobOutcome> = JoinSet::new();
        let mut summary = RunSummary::default();

        loop {
            let mut claimed_any = false;
            loop {
                if self.pause.is_paused() {
                    debug!("uploader paused mid-drain");
                    break;
                }
                let job = {
                    let mut queue = self.queue.lock().unwrap_or_else(|e| e.into_inner());
                    queue.claim_due(self.now_millis())?
                };
                let Some(job) = job else {
                    break;
                };
                claimed_any = true;
                let client = self.client.clone();
                let queue = Arc::clone(&self.queue);
                let config = self.config.clone();
                let clock = Arc::clone(&self.clock);
                let permit = Arc::clone(&semaphore);
                tasks.spawn(async move {
                    let _guard = permit.acquire().await;
                    process_job(client, queue, config, job, clock).await
                });
            }

            while let Some(result) = tasks.join_next().await {
                match result {
                    Ok(JobOutcome::Accepted) => summary.accepted += 1,
                    Ok(JobOutcome::Retried) => summary.retried += 1,
                    Ok(JobOutcome::Failed) => summary.failed += 1,
                    Ok(JobOutcome::Skipped) => summary.skipped += 1,
                    Err(join_error) => {
                        warn!(%join_error, "upload task panicked");
                        summary.failed += 1;
                    }
                }
            }

            if !claimed_any {
                break;
            }
        }

        Ok(summary)
    }
}

async fn process_job(
    client: IngestClient,
    queue: Arc<Mutex<Queue>>,
    config: UploaderConfig,
    job: QueuedJob,
    clock: Arc<dyn Clock>,
) -> JobOutcome {
    if !config.topics.is_empty() && !config.topics.iter().any(|topic| topic == &job.topic) {
        let now = unix_millis(clock.now());
        let mut queue = queue.lock().unwrap_or_else(|e| e.into_inner());
        if let Err(error) = queue.mark_failed(&job, "topic disabled", now) {
            warn!(%error, "failed to park disabled-topic job");
        }
        return JobOutcome::Skipped;
    }

    let server = ServerId::from_numeric(job.server_id).unwrap_or(config.server);

    let challenge = match client.challenge().await {
        Ok(challenge) => challenge,
        Err(error) => {
            return handle_failure(
                &queue,
                &config,
                &job,
                &format!("challenge: {error}"),
                &clock,
            );
        }
    };

    let mut source = NonceSource::Random;
    let Some(solution) = pow::solve(&challenge, &mut source) else {
        return handle_failure(&queue, &config, &job, "no proof-of-work solution", &clock);
    };

    match client
        .submit(
            &job.topic,
            &challenge,
            &solution,
            server,
            &job.payload_json,
            &job.identifier,
        )
        .await
    {
        Ok(200) => {
            let now = unix_millis(clock.now());
            let bytes = i64::try_from(job.payload_json.len()).unwrap_or(i64::MAX);
            let mut queue = queue.lock().unwrap_or_else(|e| e.into_inner());
            match queue.complete(&job, 200, bytes, now) {
                Ok(()) => {
                    info!(
                        topic = %job.topic,
                        identifier = %job.identifier,
                        bytes,
                        "upload accepted"
                    );
                    JobOutcome::Accepted
                }
                Err(error) => {
                    warn!(%error, "failed to record accepted upload");
                    JobOutcome::Failed
                }
            }
        }
        Ok(status) => handle_failure(&queue, &config, &job, &format!("http {status}"), &clock),
        Err(error) => handle_failure(
            &queue,
            &config,
            &job,
            &format!("transport: {error}"),
            &clock,
        ),
    }
}

fn handle_failure(
    queue: &Arc<Mutex<Queue>>,
    config: &UploaderConfig,
    job: &QueuedJob,
    error: &str,
    clock: &Arc<dyn Clock>,
) -> JobOutcome {
    let now = unix_millis(clock.now());
    let attempt = job.attempts + 1;
    let mut queue = queue.lock().unwrap_or_else(|e| e.into_inner());
    if u32::try_from(attempt).unwrap_or(u32::MAX) >= config.max_attempts {
        if let Err(error) = queue.mark_failed(job, error, now) {
            warn!(%error, "failed to park failed job");
        }
        warn!(topic = %job.topic, identifier = %job.identifier, %error, "upload failed permanently");
        JobOutcome::Failed
    } else {
        let delay = backoff_delay(config, job.attempts);
        let next_attempt_at =
            now.saturating_add(i64::try_from(delay.as_millis()).unwrap_or(i64::MAX));
        if let Err(error) = queue.reschedule(job, error, next_attempt_at, now) {
            warn!(%error, "failed to reschedule upload");
        }
        debug!(topic = %job.topic, %error, delay_ms = delay.as_millis(), "upload retry scheduled");
        JobOutcome::Retried
    }
}

/// Exponential backoff for `attempts` prior failures: `base << attempts`, capped.
#[must_use]
fn backoff_delay(config: &UploaderConfig, attempts: i64) -> Duration {
    let shift = u32::try_from(attempts).unwrap_or(u32::MAX).min(31);
    let millis = (config.backoff_base.as_millis() as u64).saturating_mul(1u64 << shift);
    let capped = millis.min(config.backoff_max.as_millis() as u64);
    Duration::from_millis(capped)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_and_caps() {
        let config = UploaderConfig {
            backoff_base: Duration::from_millis(100),
            backoff_max: Duration::from_millis(1000),
            ..UploaderConfig::default()
        };
        assert_eq!(backoff_delay(&config, 0), Duration::from_millis(100));
        assert_eq!(backoff_delay(&config, 1), Duration::from_millis(200));
        assert_eq!(backoff_delay(&config, 2), Duration::from_millis(400));
        assert_eq!(backoff_delay(&config, 10), Duration::from_millis(1000));
    }

    #[test]
    fn summary_counts_attempts() {
        let summary = RunSummary {
            accepted: 2,
            retried: 1,
            failed: 1,
            skipped: 0,
        };
        assert_eq!(summary.attempted(), 4);
    }
}
