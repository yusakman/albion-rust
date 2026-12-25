//! Crash-safe persistent upload queue backed by SQLite.
//!
//! The queue lives in the same database file as the observation store but owns
//! its own tables and connection, so a slow upload can never block capture or
//! local reads (SQLite WAL allows concurrent readers/writers across connections).
//!
//! Dedup is by SHA-256 of `topic + server + payload` under a UNIQUE index, so the
//! same snapshot is never submitted twice — across restarts too. In-flight rows
//! are returned to `pending` on startup ([`Queue::recover`]) so a crash mid-upload
//! is retried rather than lost.

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use sha2::{Digest, Sha256};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum QueueError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
}

pub type Result<T, E = QueueError> = std::result::Result<T, E>;

/// Outcome of [`Queue::enqueue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueOutcome {
    /// A new row was inserted; carries its id.
    Enqueued(i64),
    /// An identical `(topic, server, payload)` row already exists.
    Duplicate,
}

/// A claimed queue row ready to upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuedJob {
    pub id: i64,
    pub topic: String,
    pub server_id: u8,
    pub payload_json: String,
    pub identifier: String,
    pub attempts: i64,
}

/// Counters by state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct QueueStats {
    pub pending: i64,
    pub inflight: i64,
    pub done: i64,
    pub failed: i64,
}

impl QueueStats {
    #[must_use]
    pub fn total(&self) -> i64 {
        self.pending + self.inflight + self.done + self.failed
    }
}

/// [`QueueStats`] plus scheduling/error detail for `albion-rust status`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct QueueDiagnostics {
    pub pending: i64,
    pub inflight: i64,
    pub done: i64,
    pub failed: i64,
    /// Earliest `next_attempt_at` among pending jobs (millis since epoch).
    pub oldest_due: Option<i64>,
    /// Most recent non-null failure message, if any.
    pub last_error: Option<String>,
}

/// Persistent upload queue.
#[derive(Debug)]
pub struct Queue {
    conn: Connection,
}

impl Queue {
    /// Open (creating if needed) the queue at `path` and apply the schema.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)?;
        Self::from_connection(conn)
    }

    /// Open an in-memory queue (tests).
    pub fn open_in_memory() -> Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(conn: Connection) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL").ok();
        conn.pragma_update(None, "busy_timeout", 5000).ok();
        conn.pragma_update(None, "synchronous", "NORMAL").ok();
        let queue = Self { conn };
        queue.migrate()?;
        Ok(queue)
    }

    fn migrate(&self) -> Result<()> {
        self.conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS upload_queue (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                dedup_key       TEXT    NOT NULL UNIQUE,
                topic           TEXT    NOT NULL,
                server_id       INTEGER NOT NULL,
                payload_json    TEXT    NOT NULL,
                identifier      TEXT    NOT NULL,
                state           TEXT    NOT NULL DEFAULT 'pending',
                attempts        INTEGER NOT NULL DEFAULT 0,
                last_error      TEXT,
                created_at      INTEGER NOT NULL,
                next_attempt_at INTEGER NOT NULL DEFAULT 0
            );

            CREATE INDEX IF NOT EXISTS ix_upload_queue_due
                ON upload_queue (state, next_attempt_at, id);

            CREATE TABLE IF NOT EXISTS upload_log (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                identifier  TEXT    NOT NULL,
                topic       TEXT    NOT NULL,
                server_id   INTEGER NOT NULL,
                status      TEXT    NOT NULL,
                http_status INTEGER,
                bytes       INTEGER,
                attempt     INTEGER NOT NULL,
                at          INTEGER NOT NULL
            );
            "#,
        )?;
        Ok(())
    }

    /// Return any `inflight` rows (a previous process crashed mid-upload) to
    /// `pending` so they are retried. Call once on startup.
    pub fn recover(&mut self) -> Result<usize> {
        let updated = self.conn.execute(
            "UPDATE upload_queue SET state = 'pending' WHERE state = 'inflight'",
            [],
        )?;
        Ok(updated)
    }

    /// Enqueue a message, skipping an exact duplicate already present.
    pub fn enqueue(
        &mut self,
        topic: &str,
        server_id: u8,
        payload_json: &str,
        identifier: &str,
        now: i64,
    ) -> Result<EnqueueOutcome> {
        let dedup_key = dedup_key(topic, server_id, payload_json);
        let changed = self.conn.execute(
            "INSERT OR IGNORE INTO upload_queue
                (dedup_key, topic, server_id, payload_json, identifier, state, created_at, next_attempt_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 'pending', ?6, 0)",
            params![dedup_key, topic, server_id, payload_json, identifier, now],
        )?;
        if changed == 0 {
            return Ok(EnqueueOutcome::Duplicate);
        }
        Ok(EnqueueOutcome::Enqueued(self.conn.last_insert_rowid()))
    }

    /// Atomically claim the oldest due job, marking it `inflight`.
    pub fn claim_due(&mut self, now: i64) -> Result<Option<QueuedJob>> {
        let tx = self.conn.transaction()?;
        let row: Option<(i64, String, i64, String, String, i64)> = tx
            .query_row(
                "SELECT id, topic, server_id, payload_json, identifier, attempts
                 FROM upload_queue
                 WHERE state = 'pending' AND next_attempt_at <= ?1
                 ORDER BY id ASC LIMIT 1",
                params![now],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                },
            )
            .optional()?;
        let Some((id, topic, server_id, payload_json, identifier, attempts)) = row else {
            return Ok(None);
        };
        let updated = tx.execute(
            "UPDATE upload_queue SET state = 'inflight' WHERE id = ?1 AND state = 'pending'",
            params![id],
        )?;
        tx.commit()?;
        if updated == 0 {
            return Ok(None);
        }
        Ok(Some(QueuedJob {
            id,
            topic,
            server_id: u8::try_from(server_id).unwrap_or(0),
            payload_json,
            identifier,
            attempts,
        }))
    }

    /// Mark a job as accepted, recording an `upload_log` row.
    pub fn complete(
        &mut self,
        job: &QueuedJob,
        http_status: u16,
        bytes: i64,
        now: i64,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE upload_queue SET state = 'done', last_error = NULL WHERE id = ?1",
            params![job.id],
        )?;
        insert_log(
            &tx,
            job,
            "accepted",
            Some(i64::from(http_status)),
            Some(bytes),
            job.attempts,
            now,
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Reschedule a failed job for a later attempt.
    pub fn reschedule(
        &mut self,
        job: &QueuedJob,
        error: &str,
        next_attempt_at: i64,
        now: i64,
    ) -> Result<()> {
        let attempt = job.attempts + 1;
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE upload_queue
             SET state = 'pending', attempts = ?2, last_error = ?3, next_attempt_at = ?4
             WHERE id = ?1",
            params![job.id, attempt, error, next_attempt_at],
        )?;
        insert_log(&tx, job, "retry", None, None, attempt, now)?;
        tx.commit()?;
        Ok(())
    }

    /// Mark a job as permanently failed (attempts exhausted).
    pub fn mark_failed(&mut self, job: &QueuedJob, error: &str, now: i64) -> Result<()> {
        let attempt = job.attempts + 1;
        let tx = self.conn.transaction()?;
        tx.execute(
            "UPDATE upload_queue SET state = 'failed', attempts = ?2, last_error = ?3 WHERE id = ?1",
            params![job.id, attempt, error],
        )?;
        insert_log(&tx, job, "failed", None, None, attempt, now)?;
        tx.commit()?;
        Ok(())
    }

    /// Counters by state.
    pub fn stats(&self) -> Result<QueueStats> {
        let mut stats = QueueStats::default();
        let mut statement = self
            .conn
            .prepare("SELECT state, COUNT(*) FROM upload_queue GROUP BY state")?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        for row in rows {
            let (state, count) = row?;
            match state.as_str() {
                "pending" => stats.pending = count,
                "inflight" => stats.inflight = count,
                "done" => stats.done = count,
                "failed" => stats.failed = count,
                _ => {}
            }
        }
        Ok(stats)
    }

    /// Number of `upload_log` rows (test/inspection helper).
    pub fn log_count(&self) -> Result<i64> {
        Ok(self
            .conn
            .query_row("SELECT COUNT(*) FROM upload_log", [], |row| row.get(0))?)
    }

    /// Counters plus the earliest pending due time and most recent error.
    pub fn diagnostics(&self) -> Result<QueueDiagnostics> {
        let stats = self.stats()?;
        let oldest_due = self.conn.query_row(
            "SELECT MIN(next_attempt_at) FROM upload_queue WHERE state = 'pending'",
            [],
            |row| row.get::<_, Option<i64>>(0),
        )?;
        let last_error = self
            .conn
            .query_row(
                "SELECT last_error FROM upload_queue
                 WHERE last_error IS NOT NULL ORDER BY id DESC LIMIT 1",
                [],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten();
        Ok(QueueDiagnostics {
            pending: stats.pending,
            inflight: stats.inflight,
            done: stats.done,
            failed: stats.failed,
            oldest_due,
            last_error,
        })
    }
}

fn insert_log(
    conn: &Connection,
    job: &QueuedJob,
    status: &str,
    http_status: Option<i64>,
    bytes: Option<i64>,
    attempt: i64,
    at: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO upload_log
            (identifier, topic, server_id, status, http_status, bytes, attempt, at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            job.identifier,
            job.topic,
            i64::from(job.server_id),
            status,
            http_status,
            bytes,
            attempt,
            at
        ],
    )?;
    Ok(())
}

/// Stable dedup key for a message.
#[must_use]
pub fn dedup_key(topic: &str, server_id: u8, payload_json: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(topic.as_bytes());
    hasher.update([0x1f]);
    hasher.update([server_id]);
    hasher.update([0x1f]);
    hasher.update(payload_json.as_bytes());
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(topic: &str, server: u8, payload: &str) -> (String, u8, String, String) {
        (
            topic.to_string(),
            server,
            payload.to_string(),
            uuid::Uuid::new_v4().to_string(),
        )
    }

    #[test]
    fn enqueue_dedups_identical_messages() {
        let mut queue = Queue::open_in_memory().expect("open");
        let (topic, server, payload, id) = job("marketorders.ingest", 2, "{}");
        assert!(matches!(
            queue.enqueue(&topic, server, &payload, &id, 1).unwrap(),
            EnqueueOutcome::Enqueued(_)
        ));
        assert_eq!(
            queue.enqueue(&topic, server, &payload, &id, 2).unwrap(),
            EnqueueOutcome::Duplicate
        );
        assert_eq!(queue.stats().unwrap().pending, 1);
    }

    #[test]
    fn diagnostics_reports_due_time_and_error() {
        let mut queue = Queue::open_in_memory().expect("open");
        let (topic, server, payload, id) = job("marketorders.ingest", 2, "{}");
        queue.enqueue(&topic, server, &payload, &id, 0).unwrap();
        let claimed = queue.claim_due(0).unwrap().expect("due");
        queue.reschedule(&claimed, "boom", 5000, 0).unwrap();

        let diagnostics = queue.diagnostics().unwrap();
        assert_eq!(diagnostics.pending, 1);
        assert_eq!(diagnostics.oldest_due, Some(5000));
        assert_eq!(diagnostics.last_error.as_deref(), Some("boom"));
    }

    #[test]
    fn dedup_key_varies_by_server_and_topic() {
        let a = dedup_key("marketorders.ingest", 1, "{}");
        assert_ne!(a, dedup_key("marketorders.ingest", 2, "{}"));
        assert_ne!(a, dedup_key("goldprices.ingest", 1, "{}"));
        assert_ne!(a, dedup_key("marketorders.ingest", 1, "[]"));
    }
}
