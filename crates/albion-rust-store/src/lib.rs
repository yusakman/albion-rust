//! SQLite schema, migrations, and queries for Albion Rust.
//!
//! M3 stores observed market orders locally with a snapshot-based dedup index so
//! replaying the same capture does not duplicate floods.

use std::path::Path;
use std::time::Duration;

use albion_rust_albion::Observation;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use thiserror::Error;

const SCHEMA_VERSION: i64 = 7;
/// How long a connection waits for another writer (capture vs sync vs UI)
/// before returning `SQLITE_BUSY` instead of failing immediately.
const BUSY_TIMEOUT_MS: i64 = 5000;
/// How many times a migration step re-runs after `SQLITE_BUSY` before giving
/// up for this open (Phase 5.4 / E4.9). The next `Store::open` tries again.
const MIGRATION_BUSY_RETRIES: u32 = 5;
/// Rows inserted per transaction when pulling from the shared cloud, so a
/// first sync never holds SQLite's single writer lock for the whole download.
const CLOUD_PULL_CHUNK: usize = 2000;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    /// The database on disk was migrated by a newer build (schema version
    /// higher than this binary knows). Refusing to run older SQL against it
    /// beats corrupting it or failing with a cryptic "no such column" later.
    #[error("schema version {found} is newer than the supported version {expected}")]
    SchemaNewer { found: i64, expected: i64 },
}

pub type Result<T, E = StoreError> = std::result::Result<T, E>;

impl StoreError {
    /// True when SQLite reported the writer lock as busy/locked (another
    /// connection — capture vs sync vs UI — held it past the busy timeout).
    /// That is a transient condition a later pass retries, unlike a broken
    /// schema or an I/O error.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        matches!(
            self,
            StoreError::Sqlite(rusqlite::Error::SqliteFailure(error, _))
                if matches!(
                    error.code,
                    rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                )
        )
    }
}

/// A market order as read back from the local database.
#[derive(Debug, Clone, Serialize)]
pub struct StoredOrder {
    pub order_id: i64,
    pub item_type_id: String,
    pub item_group_type_id: Option<String>,
    pub location_id: String,
    pub quality_level: i64,
    pub enchantment_level: i64,
    pub unit_price_silver: i64,
    pub amount: i64,
    pub auction_type: String,
    pub expires: Option<String>,
    pub source: String,
    /// Capture time of the snapshot that first introduced this row.
    pub observed_at: i64,
    /// Newest time this row was seen again in an identical snapshot; the
    /// freshness signal (a re-observed listing advances it without a new row).
    pub last_seen_at: i64,
}

/// One price-history point as read back from the local database.
#[derive(Debug, Clone, Serialize)]
pub struct StoredHistory {
    pub albion_id: i64,
    pub location_id: String,
    pub quality_level: i64,
    pub timescale: i64,
    pub item_amount: i64,
    pub silver_amount: i64,
    pub timestamp: i64,
    pub observed_at: i64,
}

/// One gold-price point as read back from the local database.
#[derive(Debug, Clone, Serialize)]
pub struct StoredGold {
    pub timestamp: i64,
    pub price: i64,
    pub observed_at: i64,
}

/// A saved price-checker item identity (per server, item, quality, enchant).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Favorite {
    pub server_id: i64,
    pub item_type_id: String,
    pub quality_level: i64,
    pub enchantment_level: i64,
    pub created_at: i64,
}

/// A cached AODP `/stats/prices` row (prices in **silver**).
#[derive(Debug, Clone, Serialize)]
pub struct AodpPriceRecord {
    pub server_id: i64,
    pub item_type_id: String,
    pub quality_level: i64,
    pub location_id: String,
    pub sell_price_min: i64,
    pub sell_price_min_date: Option<String>,
    pub buy_price_max: i64,
    pub buy_price_max_date: Option<String>,
    pub fetched_at: i64,
}

/// Local SQLite store.
#[derive(Debug)]
pub struct Store {
    conn: Connection,
}

impl Store {
    /// Open (creating if needed) the database at `path` and apply migrations.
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

    /// Open an in-memory database (tests).
    pub fn open_in_memory() -> Result<Self> {
        Self::from_connection(Connection::open_in_memory()?)
    }

    fn from_connection(conn: Connection) -> Result<Self> {
        conn.pragma_update(None, "journal_mode", "WAL").ok();
        conn.pragma_update(None, "foreign_keys", "ON").ok();
        conn.pragma_update(None, "busy_timeout", BUSY_TIMEOUT_MS)
            .ok();
        conn.pragma_update(None, "synchronous", "NORMAL").ok();
        let store = Self { conn };
        store.migrate()?;
        Ok(store)
    }

    fn migrate(&self) -> Result<()> {
        // `last_seen_at` was added in schema 6. On a fresh database it is part
        // of the table definition below; on an existing one it is added and
        // backfilled from `observed_at` (which is what freshness was before).
        let had_last_seen_at = self
            .conn
            .prepare(
                "SELECT 1 FROM pragma_table_info('observed_orders') WHERE name = 'last_seen_at'",
            )
            .ok()
            .and_then(|mut statement| statement.exists([]).ok())
            .unwrap_or(false);
        self.conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS observed_orders (
                observed_at       INTEGER NOT NULL,
                server_id         INTEGER NOT NULL DEFAULT 0,
                order_id          INTEGER NOT NULL,
                item_type_id      TEXT    NOT NULL,
                item_group_type_id TEXT,
                location_id       TEXT    NOT NULL,
                quality_level     INTEGER NOT NULL,
                enchantment_level INTEGER NOT NULL,
                unit_price_silver INTEGER NOT NULL,
                amount            INTEGER NOT NULL,
                auction_type      TEXT    NOT NULL,
                expires           TEXT,
                source            TEXT    NOT NULL,
                snapshot_hash     TEXT    NOT NULL,
                last_seen_at      INTEGER NOT NULL DEFAULT 0
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_observed_orders_snapshot
                ON observed_orders (server_id, snapshot_hash, order_id);

            CREATE INDEX IF NOT EXISTS ix_observed_orders_order
                ON observed_orders (server_id, item_type_id, order_id, observed_at DESC);

            CREATE TABLE IF NOT EXISTS observed_histories (
                observed_at     INTEGER NOT NULL,
                server_id       INTEGER NOT NULL DEFAULT 0,
                albion_id       INTEGER NOT NULL,
                location_id     TEXT    NOT NULL,
                quality_level   INTEGER NOT NULL,
                timescale       INTEGER NOT NULL,
                item_amount     INTEGER NOT NULL,
                silver_amount   INTEGER NOT NULL,
                ts              INTEGER NOT NULL,
                snapshot_hash   TEXT    NOT NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_observed_histories_snapshot
                ON observed_histories (server_id, snapshot_hash, ts);

            CREATE INDEX IF NOT EXISTS ix_observed_histories_item
                ON observed_histories (server_id, albion_id, location_id, observed_at DESC);

            CREATE INDEX IF NOT EXISTS ix_observed_histories_query
                ON observed_histories (albion_id, location_id, quality_level, ts DESC, observed_at DESC);

            CREATE TABLE IF NOT EXISTS observed_gold (
                observed_at INTEGER NOT NULL,
                server_id   INTEGER NOT NULL DEFAULT 0,
                ts          INTEGER NOT NULL,
                price       INTEGER NOT NULL
            );

            CREATE UNIQUE INDEX IF NOT EXISTS ux_observed_gold
                ON observed_gold (server_id, ts);

            CREATE INDEX IF NOT EXISTS ix_observed_gold_ts
                ON observed_gold (server_id, ts DESC);

            CREATE TABLE IF NOT EXISTS aodp_prices (
                server_id           INTEGER NOT NULL,
                item_type_id        TEXT    NOT NULL,
                quality_level       INTEGER NOT NULL,
                location_id         TEXT    NOT NULL,
                sell_price_min      INTEGER NOT NULL,
                sell_price_min_date TEXT,
                buy_price_max       INTEGER NOT NULL,
                buy_price_max_date  TEXT,
                fetched_at          INTEGER NOT NULL,
                PRIMARY KEY (server_id, item_type_id, quality_level, location_id)
            );

            CREATE TABLE IF NOT EXISTS price_favorites (
                server_id         INTEGER NOT NULL,
                item_type_id      TEXT    NOT NULL,
                quality_level     INTEGER NOT NULL,
                enchantment_level INTEGER NOT NULL,
                created_at        INTEGER NOT NULL,
                PRIMARY KEY (server_id, item_type_id, quality_level, enchantment_level)
            );

            CREATE TABLE IF NOT EXISTS cloud_pulled_histories (
                server_id     INTEGER NOT NULL,
                albion_id     INTEGER NOT NULL,
                location_id   TEXT    NOT NULL,
                quality_level INTEGER NOT NULL,
                timescale     INTEGER NOT NULL,
                ts            INTEGER NOT NULL,
                PRIMARY KEY (server_id, albion_id, location_id, quality_level, timescale, ts)
            );

            CREATE TABLE IF NOT EXISTS cloud_pulled_gold (
                server_id INTEGER NOT NULL,
                ts        INTEGER NOT NULL,
                PRIMARY KEY (server_id, ts)
            );
            "#,
        )?;
        if !had_last_seen_at {
            self.migrate_schema_6()?;
        }
        // Schema 7 indexes for the additive slice lookup and the push/pending
        // scan (EF-2, EF-3). `CREATE INDEX IF NOT EXISTS` is idempotent, so this
        // also installs them on a database already at schema 6. Phase 5.4: one
        // transaction + a busy retry, so a concurrent `Store::open` (capture +
        // UI + sync worker during a migration) waits for the winner instead of
        // failing on the first index and leaving the DB half-migrated.
        self.migrate_with_busy_retry("schema 7 indexes", || {
            self.conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS ix_observed_orders_slice_rank
                     ON observed_orders (item_type_id, location_id, auction_type, quality_level,
                                         enchantment_level, last_seen_at DESC);
                 CREATE INDEX IF NOT EXISTS ix_observed_orders_server_time
                     ON observed_orders (server_id, observed_at);",
            )?;
            Ok(())
        })?;
        // Seed the EF-1 monotonic counter once so `data_version()` is a single
        // meta read on an upgraded database too; the old fingerprint is what the
        // value starts from, so no poll can miss a change across the upgrade.
        let has_version: bool = self.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM meta WHERE key = 'data_version')",
            [],
            |row| row.get(0),
        )?;
        if !has_version {
            let seed = self.data_version_fallback()?.max(1);
            self.conn.execute(
                "INSERT OR IGNORE INTO meta (key, value) VALUES ('data_version', ?1)",
                params![seed.to_string()],
            )?;
        }
        // E4.10: another, newer build may have already migrated this file. A
        // version higher than ours is refused clearly instead of silently
        // running schema-7 SQL against a schema-8 database; a failure here
        // leaves the DB readable (we do not write anything).
        let found = self.schema_version();
        if found > SCHEMA_VERSION {
            tracing::warn!(
                found,
                expected = SCHEMA_VERSION,
                message = "schema_version_newer"
            );
            return Err(StoreError::SchemaNewer {
                found,
                expected: SCHEMA_VERSION,
            });
        }
        // Only write `schema_version` when it differs: every `Store::open` (each
        // Best fetch, each sync pass) would otherwise take a write lock just to
        // upsert an unchanged value, contending with live capture.
        if found != SCHEMA_VERSION {
            self.migrate_with_busy_retry("write schema_version", || {
                self.conn.execute(
                    "INSERT INTO meta (key, value) VALUES ('schema_version', ?1)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    params![SCHEMA_VERSION.to_string()],
                )?;
                Ok(())
            })?;
        }
        Ok(())
    }

    /// Schema-6 step: add and backfill `last_seen_at`, and drop/recreate the
    /// two indexes whose definition changed (`observed_at` → `last_seen_at`).
    ///
    /// Phase 5.4 / E4.9: the drop + create pair runs in **one transaction**
    /// with a busy retry. Before this, a `SQLITE_BUSY` on either statement left
    /// the index dropped and the next query failed with `no such index:
    /// ix_observed_orders_slice` (the error that stopped the partner's sync
    /// worker). On any failure the transaction rolls back, so the previous
    /// index survives and the next `Store::open` retries the whole step.
    fn migrate_schema_6(&self) -> Result<()> {
        let has_table: bool = self.conn.query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master
                            WHERE type = 'table' AND name = 'observed_orders')",
            [],
            |row| row.get(0),
        )?;
        if !has_table {
            return Ok(());
        }
        self.migrate_with_busy_retry("schema 6 last_seen_at", || {
            // `ADD COLUMN` is one statement, so a concurrent `Store::open` that
            // already added it just fails here and is ignored. It runs outside
            // the transaction (SQLite cannot roll back a DDL statement inside
            // one cleanly across versions, and it is idempotent either way).
            let _ = self.conn.execute(
                "ALTER TABLE observed_orders
                     ADD COLUMN last_seen_at INTEGER NOT NULL DEFAULT 0",
                [],
            );
            let tx = self.conn.unchecked_transaction()?;
            tx.execute(
                "UPDATE observed_orders SET last_seen_at = observed_at
                  WHERE last_seen_at = 0",
                [],
            )?;
            // A schema-5 index of the same name still references `observed_at`;
            // drop and recreate when that is the definition we find. The
            // update + drop + create share one transaction (E4.9), so a
            // `SQLITE_BUSY` on the create rolls the drop back and the old
            // index survives for the retry instead of leaving `no such index`.
            for name in ["ix_observed_orders_item", "ix_observed_orders_slice"] {
                let stale = tx
                    .query_row(
                        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1",
                        params![name],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()?
                    .flatten()
                    .is_some_and(|sql| sql.contains("observed_at"));
                if stale {
                    tx.execute_batch(&format!("DROP INDEX {name}"))?;
                }
            }
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS ix_observed_orders_item
                     ON observed_orders (server_id, item_type_id, location_id, last_seen_at DESC);
                 CREATE INDEX IF NOT EXISTS ix_observed_orders_slice
                     ON observed_orders (server_id, location_id, source, auction_type,
                                         quality_level, enchantment_level, item_type_id, last_seen_at DESC);",
            )?;
            tx.commit()?;
            Ok(())
        })
    }

    /// Run one migration step, retrying `SQLITE_BUSY` a bounded number of
    /// times (each retry re-runs the whole step, so a transaction that failed
    /// half-way is rolled back first). A non-busy failure is logged with
    /// `migration_index_failed` and returned, leaving the previous schema and
    /// indexes intact so the next `Store::open` can retry.
    fn migrate_with_busy_retry(
        &self,
        step: &'static str,
        mut run: impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut attempt = 0u32;
        loop {
            match run() {
                Ok(()) => return Ok(()),
                Err(error) if error.is_busy() && attempt < MIGRATION_BUSY_RETRIES => {
                    attempt += 1;
                    tracing::warn!(step, attempt, message = "migration_busy_retry",);
                    std::thread::sleep(Duration::from_millis(50 * u64::from(attempt)));
                }
                Err(error) => {
                    tracing::error!(
                        step,
                        busy = error.is_busy(),
                        error = %error,
                        message = "migration_index_failed",
                    );
                    return Err(error);
                }
            }
        }
    }

    /// The effective `busy_timeout` on this connection, in milliseconds.
    #[must_use]
    pub fn busy_timeout_ms(&self) -> i64 {
        self.conn
            .query_row("PRAGMA busy_timeout", [], |row| row.get::<_, i64>(0))
            .unwrap_or(0)
    }

    #[must_use]
    pub fn schema_version(&self) -> i64 {
        self.conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'schema_version'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten()
            .and_then(|value| value.parse().ok())
            .unwrap_or(0)
    }

    /// Insert or overwrite a `meta` key (used for last-session bookkeeping).
    pub fn set_meta(&self, key: &str, value: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO meta (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    /// Whether a `meta` key exists without parsing its value (used to read the
    /// pending count from the persisted cloud pass record without a COUNT).
    pub fn has_meta(&self, key: &str) -> Result<bool> {
        let exists: i64 = self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM meta WHERE key = ?1)",
            params![key],
            |row| row.get(0),
        )?;
        Ok(exists != 0)
    }

    /// Read a `meta` value, if present.
    pub fn get_meta(&self, key: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT value FROM meta WHERE key = ?1",
                params![key],
                |row| row.get(0),
            )
            .optional()?)
    }

    /// Persist the current session identity for `albion-rust status`.
    ///
    /// Empty (unknown) values are skipped so a capture that starts mid-session
    /// (before any `Join`/cluster change teaches the location) does not wipe a
    /// previously learned session. The decoder seeds itself from these keys,
    /// which is what lets a live capture attribute market orders without a
    /// fresh `Join`.
    pub fn set_session_meta(
        &self,
        server: Option<albion_rust_core::ServerId>,
        character: &str,
        location: &str,
    ) -> Result<()> {
        if let Some(server) = server {
            self.set_meta("last_server", server.key())?;
        }
        if !character.is_empty() {
            self.set_meta("last_character", character)?;
        }
        if !location.is_empty() {
            self.set_meta("last_location", location)?;
        }
        Ok(())
    }

    /// Persist market-order observations, returning the number of new rows.
    ///
    /// A repeated identical snapshot (same server, source and orders) does not
    /// create rows: the unique snapshot index turns it into an update that
    /// advances `last_seen_at`, so replay stays idempotent in row count while
    /// freshness moves forward. Newness of data is tracked through
    /// `orders_revision`, which any observation write advances.
    pub fn insert_observations(
        &mut self,
        observations: &[Observation],
        observed_at: i64,
    ) -> Result<usize> {
        let tx = self.conn.transaction()?;
        let mut inserted = 0usize;
        let mut orders_touched = 0usize;
        {
            let mut order_statement = tx.prepare(
                "INSERT INTO observed_orders (
                    observed_at, server_id, order_id, item_type_id, item_group_type_id,
                    location_id, quality_level, enchantment_level, unit_price_silver,
                    amount, auction_type, expires, source, snapshot_hash, last_seen_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?1)
                ON CONFLICT(server_id, snapshot_hash, order_id) DO UPDATE SET
                    last_seen_at = MAX(last_seen_at, excluded.last_seen_at)",
            )?;
            let mut history_statement = tx.prepare(
                "INSERT OR IGNORE INTO observed_histories (
                    observed_at, server_id, albion_id, location_id, quality_level,
                    timescale, item_amount, silver_amount, ts, snapshot_hash
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            )?;
            let mut gold_statement = tx.prepare(
                "INSERT OR IGNORE INTO observed_gold (observed_at, server_id, ts, price)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for observation in observations {
                match observation {
                    Observation::MarketOrders(snapshot) => {
                        let server_id = i64::from(snapshot.server_id.map_or(0, |s| s.numeric()));
                        for order in &snapshot.orders {
                            let written = order_statement.execute(params![
                                observed_at,
                                server_id,
                                order.id,
                                order.item_type_id,
                                order.item_group_type_id,
                                order.location_id(),
                                order.quality_level(),
                                order.enchantment_level(),
                                order.unit_price_silver,
                                order.amount,
                                order.auction_type,
                                order.expires,
                                snapshot.source.as_str(),
                                snapshot.snapshot_hash,
                            ])?;
                            inserted += written;
                            orders_touched += 1;
                        }
                    }
                    Observation::MarketHistories(history) => {
                        let server_id = i64::from(history.server_id.map_or(0, |s| s.numeric()));
                        for entry in &history.entries {
                            inserted += history_statement.execute(params![
                                observed_at,
                                server_id,
                                history.albion_id,
                                history.location_id,
                                history.quality_level,
                                history.timescale,
                                entry.item_amount,
                                entry.silver_amount,
                                entry.timestamp,
                                history.snapshot_hash,
                            ])?;
                        }
                    }
                    Observation::GoldPrices(gold) => {
                        let server_id = i64::from(gold.server_id.map_or(0, |s| s.numeric()));
                        let count = gold.prices.len().min(gold.timestamps.len());
                        for index in 0..count {
                            inserted += gold_statement.execute(params![
                                observed_at,
                                server_id,
                                gold.timestamps[index],
                                gold.prices[index],
                            ])?;
                        }
                    }
                }
            }
        }
        // Any order row touched (new, or an identical re-observation that only
        // advanced `last_seen_at`) moves freshness forward, so the UI must
        // recompute; `inserted` still reports only genuinely new rows.
        if orders_touched > 0 {
            tx.execute(
                "INSERT INTO meta (key, value) VALUES ('orders_revision', '1')
                 ON CONFLICT(key) DO UPDATE SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT)",
                [],
            )?;
        }
        bump_data_version(&tx, orders_touched > 0 || inserted > 0)?;
        tx.commit()?;
        Ok(inserted)
    }

    /// Latest observation per order id for `item_type_id`, optionally filtered
    /// by location, sorted by ascending unit price.
    ///
    /// Accepts both the bare item id (`T6_X`) and the enchanted form stored for
    /// captured orders (`T6_X@3`); see [`item_match_pattern`].
    ///
    /// The slice is **additive** (Phase 1.5): every order id keeps its newest
    /// observation (`last_seen_at`, local winning ties) and the rows of a
    /// narrower snapshot are added to the wider listing instead of replacing
    /// it. An order a later snapshot dropped ages out at the shared freshness
    /// bound (`albion_rust_market::DEFAULT_MAX_LOCAL_AGE`); see
    /// [`latest_orders_query`].
    pub fn latest_orders(
        &self,
        item_type_id: &str,
        location: Option<&str>,
    ) -> Result<Vec<StoredOrder>> {
        let base = split_enchanted(item_type_id).0;
        let pattern = item_match_pattern(item_type_id);
        let sql = latest_orders_query(
            ITEM_FILTER,
            "AND (?2 IS NULL OR location_id = ?2)",
            "o.unit_price_silver ASC, o.order_id ASC",
        );
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![base, location, item_type_id, item_type_id, pattern],
            map_order_row,
        )?;
        collect_orders(rows)
    }

    /// Latest order per `(server, order_id, item)` across all items, with
    /// optional case-insensitive `LIKE` substring filters, for the desktop view.
    ///
    /// Newest observations first, so the snapshot reads top-down.
    pub fn latest_orders_filtered(
        &self,
        item_query: Option<&str>,
        location_query: Option<&str>,
        limit: i64,
    ) -> Result<Vec<StoredOrder>> {
        self.latest_orders_filtered_with_cloud(item_query, location_query, limit, true)
    }

    /// Same as [`Self::latest_orders_filtered`], but `include_cloud = false`
    /// excludes rows pulled from the shared cloud (`source` starting with
    /// `cloud`), so the Live table can be honest about showing local captures
    /// only. Local rows sort first when both are included.
    ///
    /// This and [`Self::latest_orders_scoped`] are the same additive slice
    /// resolution (see [`Self::latest_orders`]): each order id resolves to its
    /// newest observation, a cloud row never supersedes a newer local
    /// observation of the same order, and freshness is `last_seen_at`.
    pub fn latest_orders_filtered_with_cloud(
        &self,
        item_query: Option<&str>,
        location_query: Option<&str>,
        limit: i64,
        include_cloud: bool,
    ) -> Result<Vec<StoredOrder>> {
        let item_pattern = item_query.map(like_pattern);
        let location_pattern = location_query.map(like_pattern);
        let sql = latest_orders_query(
            "(?1 IS NULL OR item_type_id LIKE ?1 ESCAPE '\\')",
            "AND (?2 IS NULL OR location_id LIKE ?2 ESCAPE '\\')
             AND (?4 = 1 OR source NOT LIKE 'cloud%')",
            "CASE WHEN o.source LIKE 'cloud%' THEN 1 ELSE 0 END ASC,
             o.last_seen_at DESC, o.item_type_id ASC, o.location_id ASC,
             o.unit_price_silver ASC, o.order_id ASC
             LIMIT ?3",
        );
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![item_pattern, location_pattern, limit, include_cloud],
            map_order_row,
        )?;
        collect_orders(rows)
    }

    /// Distinct location ids seen in observed orders, for filter pickers.
    pub fn distinct_locations(&self) -> Result<Vec<String>> {
        let mut statement = self
            .conn
            .prepare("SELECT DISTINCT location_id FROM observed_orders ORDER BY location_id")?;
        let rows = statement.query_map([], |row| row.get::<_, String>(0))?;
        let mut locations = Vec::new();
        for row in rows {
            locations.push(row?);
        }
        Ok(locations)
    }

    /// Order rows whose `location_id` is not a known market city (a mistyped
    /// pin, a stale zone id). Diagnostics surface them so the damage from a
    /// stale pin is countable.
    pub fn non_market_location_rows(&self) -> Result<Vec<(String, i64)>> {
        let mut statement = self
            .conn
            .prepare("SELECT location_id, COUNT(*) FROM observed_orders GROUP BY location_id")?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (location, count) = row?;
            if !albion_rust_albion::is_known_market_location(&location) {
                out.push((location, count));
            }
        }
        Ok(out)
    }

    /// Latest order per `(server, order_id, item)` whose stored `location_id`
    /// folds to one canonical city (`city`), i.e. every zone id of that city
    /// (`0006`/`0007`, `5000`/`5002`/`5003`, ...) is one slice.
    pub fn latest_orders_for_city(
        &self,
        item_query: Option<&str>,
        city: &str,
        limit: i64,
    ) -> Result<Vec<StoredOrder>> {
        let rows = self.latest_orders_filtered_with_cloud(item_query, None, i64::MAX, true)?;
        Ok(rows
            .into_iter()
            .filter(|order| {
                albion_rust_albion::canonical_location(&order.location_id) == city
                    || order.location_id == city
            })
            .take(limit.max(0) as usize)
            .collect())
    }

    /// Monotonic counter bumped inside the same transaction as every write
    /// (capture, cloud pull, migration), so a poll reads one `meta` row instead
    /// of scanning the three observation tables (EF-1).
    ///
    /// A database whose counter is missing (upgraded from schema 6) falls back
    /// to the old fingerprint once, and the migration seeds the counter so the
    /// fallback is not paid again while the schema version matches.
    ///
    /// `Err` means the read itself failed (typically `SQLITE_BUSY` while sync
    /// holds the writer lock). Callers must treat that as "unchanged" and keep
    /// their last good value — never as `0`, which would flip the version and
    /// force a full recompute on every poll.
    pub fn data_version(&self) -> Result<i64> {
        // One-row read (`SELECT value FROM meta WHERE key = ?`): no observation
        // table is touched on the fast path. `optional()` turns only "no row"
        // into `None`; a dropped meta table or a busy connection still errors.
        let stored: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'data_version'",
                [],
                |row| row.get(0),
            )
            .optional()?;
        match stored {
            Some(value) => value
                .parse::<i64>()
                .map_err(|error| {
                    StoreError::Io(std::io::Error::other(format!("data_version: {error}")))
                })
                .or_else(|_| self.data_version_fallback()),
            None => self.data_version_fallback(),
        }
    }

    /// One poll's cheap change signals in a single read (EF-7 / 1.9): the
    /// `data_version` counter and the monotonic `orders_revision`. Used by the
    /// desktop poll so it does not open two statements per frame.
    ///
    /// Returns `(data_version, orders_revision)`. A missing counter falls back
    /// to the fingerprinted `data_version`; a failed read is an `Err` so the
    /// caller keeps its last good value instead of treating it as a change.
    pub fn change_versions(&self) -> Result<(i64, i64)> {
        let mut statement = self.conn.prepare(
            "SELECT key, value FROM meta WHERE key IN ('data_version', 'orders_revision')",
        )?;
        let rows = statement.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        let mut data_version = None;
        let mut orders_revision = None;
        for row in rows {
            let (key, value) = row?;
            let parsed = value.parse::<i64>().ok();
            match key.as_str() {
                "data_version" => data_version = parsed,
                "orders_revision" => orders_revision = parsed,
                _ => {}
            }
        }
        let data_version = match data_version {
            Some(value) => value,
            None => self.data_version()?,
        };
        Ok((data_version, orders_revision.unwrap_or(0)))
    }

    /// Slow fingerprint used only for a database whose `data_version` counter
    /// is absent (pre-schema-7). Kept so an upgrade never reports a bogus "no
    /// change" before the counter is seeded.
    fn data_version_fallback(&self) -> Result<i64> {
        // Read each table separately so a dropped/unqueryable table surfaces as
        // an error rather than as a partial fingerprint (a failed read must
        // never look like "unchanged").
        let revision: i64 = self.conn.query_row(
            "SELECT COALESCE((SELECT CAST(value AS INTEGER) FROM meta
                              WHERE key = 'orders_revision'), 0)",
            [],
            |row| row.get(0),
        )?;
        let orders_max_observed: i64 = self.conn.query_row(
            "SELECT COALESCE(MAX(observed_at), 0) FROM observed_orders",
            [],
            |row| row.get(0),
        )?;
        let orders_max_seen: i64 = self.conn.query_row(
            "SELECT COALESCE(MAX(last_seen_at), 0) FROM observed_orders",
            [],
            |row| row.get(0),
        )?;
        let orders_count: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM observed_orders", [], |row| row.get(0))?;
        let histories_count: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM observed_histories", [], |row| {
                    row.get(0)
                })?;
        let gold_count: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM observed_gold", [], |row| row.get(0))?;
        Ok(31 * revision
            + orders_max_observed
            + orders_max_seen
            + orders_count * 7
            + histories_count * 131
            + gold_count * 3)
    }

    /// The `orders_revision` meta counter: bumped inside the same transaction as
    /// every local capture insert and every cloud pull that adds orders, and by
    /// nothing else.
    ///
    /// `data_version` is a fingerprint (it can repeat when rows arrive with the
    /// same timestamp); this counter only moves forward, so a caller that wants
    /// to tell "my capture wrote rows" from "a sync pull wrote rows" can compare
    /// it against its previous value and treat a failed read as unchanged
    /// (a null result is a missing key, i.e. `0`).
    pub fn orders_revision(&self) -> Result<i64> {
        let revision = self.conn.query_row(
            "SELECT COALESCE((SELECT CAST(value AS INTEGER) FROM meta
                              WHERE key = 'orders_revision'), 0)",
            [],
            |row| row.get(0),
        )?;
        Ok(revision)
    }

    #[must_use]
    pub fn order_count(&self) -> i64 {
        self.conn
            .query_row("SELECT COUNT(*) FROM observed_orders", [], |row| row.get(0))
            .unwrap_or(0)
    }

    /// Re-label every order and history recorded under `from` to `to`.
    ///
    /// Used to repair rows captured while the session location was pinned to a
    /// wrong id (e.g. a mistyped city override): those rows would otherwise
    /// never merge with the AODP quote for the real city. Returns the number of
    /// order rows changed.
    pub fn relabel_location(&self, from: &str, to: &str) -> Result<usize> {
        let orders = self.conn.execute(
            "UPDATE observed_orders SET location_id = ?2 WHERE location_id = ?1",
            params![from, to],
        )?;
        self.conn.execute(
            "UPDATE observed_histories SET location_id = ?2 WHERE location_id = ?1",
            params![from, to],
        )?;
        Ok(orders)
    }

    /// Local price-history points for `albion_id`, newest bucket first.
    pub fn histories_for(&self, albion_id: i64) -> Result<Vec<StoredHistory>> {
        let mut statement = self.conn.prepare(
            "SELECT albion_id, location_id, quality_level, timescale, item_amount,
                    silver_amount, ts, observed_at
             FROM observed_histories
             WHERE albion_id = ?1
             ORDER BY ts DESC, observed_at DESC",
        )?;
        let rows = statement.query_map(params![albion_id], |row| {
            Ok(StoredHistory {
                albion_id: row.get(0)?,
                location_id: row.get(1)?,
                quality_level: row.get(2)?,
                timescale: row.get(3)?,
                item_amount: row.get(4)?,
                silver_amount: row.get(5)?,
                timestamp: row.get(6)?,
                observed_at: row.get(7)?,
            })
        })?;
        let mut histories = Vec::new();
        for row in rows {
            histories.push(row?);
        }
        Ok(histories)
    }

    #[must_use]
    pub fn history_count(&self) -> i64 {
        self.conn
            .query_row("SELECT COUNT(*) FROM observed_histories", [], |row| {
                row.get(0)
            })
            .unwrap_or(0)
    }

    /// Local gold-price points, newest timestamp first.
    pub fn gold_prices(&self) -> Result<Vec<StoredGold>> {
        let mut statement = self
            .conn
            .prepare("SELECT ts, price, observed_at FROM observed_gold ORDER BY ts DESC")?;
        let rows = statement.query_map([], |row| {
            Ok(StoredGold {
                timestamp: row.get(0)?,
                price: row.get(1)?,
                observed_at: row.get(2)?,
            })
        })?;
        let mut points = Vec::new();
        for row in rows {
            points.push(row?);
        }
        Ok(points)
    }

    #[must_use]
    pub fn gold_count(&self) -> i64 {
        self.conn
            .query_row("SELECT COUNT(*) FROM observed_gold", [], |row| row.get(0))
            .unwrap_or(0)
    }

    /// Insert or replace cached AODP price rows, returning the number written.
    pub fn upsert_aodp_prices(&self, records: &[AodpPriceRecord]) -> Result<usize> {
        let tx = self.conn.unchecked_transaction()?;
        let mut written = 0usize;
        {
            let mut statement = tx.prepare(
                "INSERT INTO aodp_prices (
                    server_id, item_type_id, quality_level, location_id,
                    sell_price_min, sell_price_min_date, buy_price_max, buy_price_max_date, fetched_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                ON CONFLICT(server_id, item_type_id, quality_level, location_id)
                DO UPDATE SET sell_price_min = excluded.sell_price_min,
                              sell_price_min_date = excluded.sell_price_min_date,
                              buy_price_max = excluded.buy_price_max,
                              buy_price_max_date = excluded.buy_price_max_date,
                              fetched_at = excluded.fetched_at",
            )?;
            for record in records {
                written += statement.execute(params![
                    record.server_id,
                    record.item_type_id,
                    record.quality_level,
                    record.location_id,
                    record.sell_price_min,
                    record.sell_price_min_date,
                    record.buy_price_max,
                    record.buy_price_max_date,
                    record.fetched_at,
                ])?;
            }
        }
        tx.commit()?;
        Ok(written)
    }

    /// Cached AODP price rows for one item identity on one server.
    pub fn aodp_prices(
        &self,
        server_id: i64,
        item_type_id: &str,
        quality_level: i64,
    ) -> Result<Vec<AodpPriceRecord>> {
        let mut statement = self.conn.prepare(
            "SELECT server_id, item_type_id, quality_level, location_id, sell_price_min,
                    sell_price_min_date, buy_price_max, buy_price_max_date, fetched_at
             FROM aodp_prices
             WHERE server_id = ?1 AND item_type_id = ?2 AND quality_level = ?3
             ORDER BY location_id",
        )?;
        let rows = statement.query_map(params![server_id, item_type_id, quality_level], |row| {
            Ok(AodpPriceRecord {
                server_id: row.get(0)?,
                item_type_id: row.get(1)?,
                quality_level: row.get(2)?,
                location_id: row.get(3)?,
                sell_price_min: row.get(4)?,
                sell_price_min_date: row.get(5)?,
                buy_price_max: row.get(6)?,
                buy_price_max_date: row.get(7)?,
                fetched_at: row.get(8)?,
            })
        })?;
        let mut records = Vec::new();
        for row in rows {
            records.push(row?);
        }
        Ok(records)
    }

    /// Latest orders for an exact `(item, quality, enchantment)` identity, one per
    /// order id, across all locations.
    pub fn latest_orders_scoped(
        &self,
        item_type_id: &str,
        quality_level: i64,
        enchantment_level: i64,
    ) -> Result<Vec<StoredOrder>> {
        let base = split_enchanted(item_type_id).0;
        let pattern = item_match_pattern(item_type_id);
        let sql = latest_orders_query(
            ITEM_FILTER,
            "AND quality_level = ?2 AND enchantment_level = ?3",
            "o.location_id ASC, o.unit_price_silver ASC",
        );
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![
                base,
                quality_level,
                enchantment_level,
                item_type_id,
                pattern
            ],
            map_order_row,
        )?;
        collect_orders(rows)
    }

    /// Distinct item ids in the local store matching an optional name substring
    /// (case-insensitive `LIKE`), an optional tier and an optional enchantment.
    ///
    /// Tier is matched against the `T<n>_` prefix of the item id, so `Some(4)`
    /// keeps `T4_SOUL` but not `T5_SOUL`.
    pub fn search_item_ids(
        &self,
        item_query: Option<&str>,
        tier: Option<i64>,
        enchantment_level: Option<i64>,
        limit: i64,
    ) -> Result<Vec<String>> {
        let item_pattern = item_query.map(like_pattern);
        let tier_pattern = tier.map(|tier| format!("T{tier}\\_%"));
        let mut statement = self.conn.prepare(
            "SELECT DISTINCT item_type_id FROM observed_orders
             WHERE (?1 IS NULL OR item_type_id LIKE ?1 ESCAPE '\\')
               AND (?2 IS NULL OR item_type_id LIKE ?2 ESCAPE '\\')
               AND (?3 IS NULL OR enchantment_level = ?3)
             ORDER BY item_type_id
             LIMIT ?4",
        )?;
        let rows = statement.query_map(
            params![item_pattern, tier_pattern, enchantment_level, limit],
            |row| row.get::<_, String>(0),
        )?;
        let mut items = Vec::new();
        for row in rows {
            items.push(row?);
        }
        Ok(items)
    }

    /// Latest order per order id for one item id, optionally narrowed to a
    /// quality and/or enchantment, across all locations.
    pub fn latest_orders_for_item(
        &self,
        item_type_id: &str,
        quality_level: Option<i64>,
        enchantment_level: Option<i64>,
    ) -> Result<Vec<StoredOrder>> {
        let (base, inline) = split_enchanted(item_type_id);
        let pattern = item_match_pattern(item_type_id);
        let enchantment = enchantment_level.or(inline);
        let sql = latest_orders_query(
            ITEM_FILTER,
            "AND (?2 IS NULL OR quality_level = ?2)
             AND (?3 IS NULL OR enchantment_level = ?3)",
            "o.location_id ASC, o.unit_price_silver ASC",
        );
        let mut statement = self.conn.prepare(&sql)?;
        let rows = statement.query_map(
            params![base, quality_level, enchantment, item_type_id, pattern],
            map_order_row,
        )?;
        collect_orders(rows)
    }

    /// Save a price-checker favorite (idempotent).
    pub fn add_favorite(
        &self,
        server_id: i64,
        item_type_id: &str,
        quality_level: i64,
        enchantment_level: i64,
        created_at: i64,
    ) -> Result<()> {
        self.conn.execute(
            "INSERT OR IGNORE INTO price_favorites (
                server_id, item_type_id, quality_level, enchantment_level, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                server_id,
                item_type_id,
                quality_level,
                enchantment_level,
                created_at
            ],
        )?;
        Ok(())
    }

    /// Remove a price-checker favorite.
    pub fn remove_favorite(
        &self,
        server_id: i64,
        item_type_id: &str,
        quality_level: i64,
        enchantment_level: i64,
    ) -> Result<()> {
        self.conn.execute(
            "DELETE FROM price_favorites
             WHERE server_id = ?1 AND item_type_id = ?2
               AND quality_level = ?3 AND enchantment_level = ?4",
            params![server_id, item_type_id, quality_level, enchantment_level],
        )?;
        Ok(())
    }

    /// All price-checker favorites, newest first.
    pub fn favorites(&self) -> Result<Vec<Favorite>> {
        let mut statement = self.conn.prepare(
            "SELECT server_id, item_type_id, quality_level, enchantment_level, created_at
             FROM price_favorites
             ORDER BY created_at DESC, item_type_id ASC",
        )?;
        let rows = statement.query_map([], |row| {
            Ok(Favorite {
                server_id: row.get(0)?,
                item_type_id: row.get(1)?,
                quality_level: row.get(2)?,
                enchantment_level: row.get(3)?,
                created_at: row.get(4)?,
            })
        })?;
        let mut favorites = Vec::new();
        for row in rows {
            favorites.push(row?);
        }
        Ok(favorites)
    }

    /// Whether an item identity is already a favorite.
    pub fn is_favorite(
        &self,
        server_id: i64,
        item_type_id: &str,
        quality_level: i64,
        enchantment_level: i64,
    ) -> Result<bool> {
        let count: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM price_favorites
             WHERE server_id = ?1 AND item_type_id = ?2
               AND quality_level = ?3 AND enchantment_level = ?4",
            params![server_id, item_type_id, quality_level, enchantment_level],
            |row| row.get(0),
        )?;
        Ok(count > 0)
    }
}

/// One local row as the cloud sync needs it: the same columns the shared
/// tables store, including the `server_id`/`snapshot_hash` that
/// [`StoredOrder`] deliberately omits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudPushOrder {
    pub server_id: i64,
    pub order_id: i64,
    pub item_type_id: String,
    pub item_group_type_id: Option<String>,
    pub location_id: String,
    pub quality_level: i64,
    pub enchantment_level: i64,
    pub unit_price_silver: i64,
    pub amount: i64,
    pub auction_type: String,
    pub expires: Option<String>,
    pub source: String,
    pub observed_at: i64,
    pub snapshot_hash: String,
}

/// One local history row as the cloud sync needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudPushHistory {
    pub server_id: i64,
    pub albion_id: i64,
    pub location_id: String,
    pub quality_level: i64,
    pub timescale: i64,
    pub item_amount: i64,
    pub silver_amount: i64,
    pub timestamp: i64,
    pub snapshot_hash: String,
    pub observed_at: i64,
}

/// One local gold row as the cloud sync needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CloudPushGold {
    pub server_id: i64,
    pub timestamp: i64,
    pub price: i64,
    pub observed_at: i64,
}

/// Rows pulled from the shared cloud and written into the local store.
///
/// `inserted` counts rows that were new to the local store; `updated` counts
/// rows that already existed and whose freshness was advanced by the pull
/// (Phase 2). `orders` / `histories` / `gold` are the per-table `inserted`
/// counts, kept so existing callers and the status line keep working.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CloudPulled {
    pub orders: usize,
    pub histories: usize,
    pub gold: usize,
    pub orders_updated: usize,
    pub histories_updated: usize,
    pub gold_updated: usize,
}

impl CloudPulled {
    #[must_use]
    pub fn inserted(&self) -> usize {
        self.orders + self.histories + self.gold
    }

    #[must_use]
    pub fn updated(&self) -> usize {
        self.orders_updated + self.histories_updated + self.gold_updated
    }

    #[must_use]
    pub fn total(&self) -> usize {
        self.inserted() + self.updated()
    }
}

/// Local rows that a cloud push has not yet covered, per table.
///
/// Counts local rows with `observed_at > since` (the push watermark) using the
/// same filters as [`Store::cloud_push_rows`], so "0 pushed" can be told apart
/// from "0 pending" in the status line and diagnostics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CloudPending {
    pub orders: i64,
    pub histories: i64,
    pub gold: i64,
}

impl CloudPending {
    #[must_use]
    pub fn total(&self) -> i64 {
        self.orders + self.histories + self.gold
    }
}

const CLOUD_PUSH_LIMIT: i64 = 5000;

impl Store {
    /// Local rows with `observed_at > since` for the given server, ready to
    /// push. Ordered oldest-first so the watermark advances monotonically.
    ///
    /// Rows whose `source` starts with `cloud` are excluded: those came from
    /// the shared table and pushing them back would echo the partner's own
    /// data around forever. Histories and gold have no `source` column, so
    /// [`Self::insert_cloud_rows`] records which of them were pulled in the
    /// `cloud_pulled_histories` / `cloud_pulled_gold` marker tables and those
    /// are skipped here too.
    pub fn cloud_push_rows(
        &self,
        server_id: i64,
        since: i64,
    ) -> Result<(
        Vec<CloudPushOrder>,
        Vec<CloudPushHistory>,
        Vec<CloudPushGold>,
    )> {
        let mut orders = Vec::new();
        let mut statement = self.conn.prepare(
            "SELECT server_id, order_id, item_type_id, item_group_type_id, location_id,
                    quality_level, enchantment_level, unit_price_silver, amount,
                    auction_type, expires, source, observed_at, snapshot_hash
             FROM observed_orders
             WHERE server_id IN (?1, 0) AND observed_at > ?2 AND source NOT LIKE 'cloud%'
             ORDER BY observed_at ASC
             LIMIT ?3",
        )?;
        let rows = statement.query_map(params![server_id, since, CLOUD_PUSH_LIMIT], |row| {
            let stored: i64 = row.get(0)?;
            Ok(CloudPushOrder {
                server_id: if stored == 0 { server_id } else { stored },
                order_id: row.get(1)?,
                item_type_id: row.get(2)?,
                item_group_type_id: row.get(3)?,
                location_id: row.get(4)?,
                quality_level: row.get(5)?,
                enchantment_level: row.get(6)?,
                unit_price_silver: row.get(7)?,
                amount: row.get(8)?,
                auction_type: row.get(9)?,
                expires: row.get(10)?,
                source: row.get(11)?,
                observed_at: row.get(12)?,
                snapshot_hash: row.get(13)?,
            })
        })?;
        for row in rows {
            orders.push(row?);
        }

        let mut histories = Vec::new();
        let mut statement = self.conn.prepare(
            "SELECT h.server_id, h.albion_id, h.location_id, h.quality_level, h.timescale,
                    h.item_amount, h.silver_amount, h.ts, h.snapshot_hash, h.observed_at
             FROM observed_histories h
             WHERE h.server_id IN (?1, 0) AND h.observed_at > ?2
               AND NOT EXISTS (
                   SELECT 1 FROM cloud_pulled_histories p
                   WHERE p.server_id = h.server_id AND p.albion_id = h.albion_id
                     AND p.location_id = h.location_id AND p.quality_level = h.quality_level
                     AND p.timescale = h.timescale AND p.ts = h.ts
               )
             ORDER BY h.observed_at ASC
             LIMIT ?3",
        )?;
        let rows = statement.query_map(params![server_id, since, CLOUD_PUSH_LIMIT], |row| {
            let stored: i64 = row.get(0)?;
            Ok(CloudPushHistory {
                server_id: if stored == 0 { server_id } else { stored },
                albion_id: row.get(1)?,
                location_id: row.get(2)?,
                quality_level: row.get(3)?,
                timescale: row.get(4)?,
                item_amount: row.get(5)?,
                silver_amount: row.get(6)?,
                timestamp: row.get(7)?,
                snapshot_hash: row.get(8)?,
                observed_at: row.get(9)?,
            })
        })?;
        for row in rows {
            histories.push(row?);
        }

        let mut gold = Vec::new();
        let mut statement = self.conn.prepare(
            "SELECT g.server_id, g.ts, g.price, g.observed_at
             FROM observed_gold g
             WHERE g.server_id IN (?1, 0) AND g.observed_at > ?2
               AND NOT EXISTS (
                   SELECT 1 FROM cloud_pulled_gold p
                   WHERE p.server_id = g.server_id AND p.ts = g.ts
               )
             ORDER BY g.observed_at ASC
             LIMIT ?3",
        )?;
        let rows = statement.query_map(params![server_id, since, CLOUD_PUSH_LIMIT], |row| {
            let stored: i64 = row.get(0)?;
            Ok(CloudPushGold {
                server_id: if stored == 0 { server_id } else { stored },
                timestamp: row.get(1)?,
                price: row.get(2)?,
                observed_at: row.get(3)?,
            })
        })?;
        for row in rows {
            gold.push(row?);
        }

        Ok((orders, histories, gold))
    }

    /// Count local rows the next push will still send for `server_id`: local
    /// orders with `observed_at > since` (excluding pulled `cloud%` rows),
    /// histories and gold not already pulled. Same predicates as
    /// [`Self::cloud_push_rows`], so the count matches what a pass would select.
    pub fn cloud_pending_counts(&self, server_id: i64, since: i64) -> Result<CloudPending> {
        let orders: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM observed_orders
             WHERE server_id IN (?1, 0) AND observed_at > ?2 AND source NOT LIKE 'cloud%'",
            params![server_id, since],
            |row| row.get(0),
        )?;
        let histories: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM observed_histories h
             WHERE h.server_id IN (?1, 0) AND h.observed_at > ?2
               AND NOT EXISTS (
                   SELECT 1 FROM cloud_pulled_histories p
                   WHERE p.server_id = h.server_id AND p.albion_id = h.albion_id
                     AND p.location_id = h.location_id AND p.quality_level = h.quality_level
                     AND p.timescale = h.timescale AND p.ts = h.ts
               )",
            params![server_id, since],
            |row| row.get(0),
        )?;
        let gold: i64 = self.conn.query_row(
            "SELECT COUNT(*) FROM observed_gold g
             WHERE g.server_id IN (?1, 0) AND g.observed_at > ?2
               AND NOT EXISTS (
                   SELECT 1 FROM cloud_pulled_gold p
                   WHERE p.server_id = g.server_id AND p.ts = g.ts
               )",
            params![server_id, since],
            |row| row.get(0),
        )?;
        Ok(CloudPending {
            orders,
            histories,
            gold,
        })
    }

    /// Insert or refresh rows pulled from the shared cloud.
    ///
    /// **Phase 2 (RC-5 / RC-11) — an upsert, not an insert-ignore.**
    ///
    /// - Orders: unique on `(server_id, snapshot_hash, order_id)`. On conflict
    ///   the existing row is refreshed: `last_seen_at = MAX(last_seen_at,
    ///   excluded.last_seen_at)` and `observed_at = MIN(observed_at,
    ///   excluded.observed_at)` (freshness moves forward, the first-seen
    ///   capture time is kept). The existing row's `source` is **never**
    ///   rewritten, so a local capture keeps its `offers` source and a pulled
    ///   copy stays `cloud:<device>:<orig>` (excluded from future pushes).
    /// - Histories: unique on `(server_id, snapshot_hash, ts)`; on conflict
    ///   `observed_at = MAX(observed_at, excluded.observed_at)`.
    /// - Gold: unique on `(server_id, ts)`; on conflict
    ///   `observed_at = MAX(observed_at, excluded.observed_at)` and the price is
    ///   kept from the row with the newer observation (`E3.7`), so a partner's
    ///   fresher gold is not hidden behind a stale local one.
    ///
    /// Rows pulled from the cloud are recorded in `cloud_pulled_histories` /
    /// `cloud_pulled_gold` so they are not pushed back.
    ///
    /// Returns [`CloudPulled`] with `inserted` and `updated` tracked
    /// separately per table.
    ///
    /// Rows are written in chunks of [`CLOUD_PULL_CHUNK`] per transaction so a
    /// first sync (tens of thousands of partner rows) never holds SQLite's
    /// single writer lock long enough for live capture to hit `SQLITE_BUSY`.
    /// Each chunk is its own committed transaction: a later chunk failing
    /// leaves earlier ones ingested and the (idempotent) re-pull finishes the
    /// rest.
    pub fn insert_cloud_rows(
        &mut self,
        orders: &[CloudPushOrder],
        histories: &[CloudPushHistory],
        gold: &[CloudPushGold],
    ) -> Result<CloudPulled> {
        let mut pulled = CloudPulled::default();
        for chunk in orders.chunks(CLOUD_PULL_CHUNK) {
            let tx = self.conn.transaction()?;
            {
                let mut statement = tx.prepare(
                    "INSERT INTO observed_orders (
                        observed_at, server_id, order_id, item_type_id, item_group_type_id,
                        location_id, quality_level, enchantment_level, unit_price_silver,
                        amount, auction_type, expires, source, snapshot_hash, last_seen_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?1)
                    ON CONFLICT(server_id, snapshot_hash, order_id) DO UPDATE SET
                        last_seen_at = MAX(observed_orders.last_seen_at, excluded.last_seen_at),
                        observed_at = MIN(observed_orders.observed_at, excluded.observed_at)",
                )?;
                for order in chunk {
                    // Before this row lands, check whether the pull actually
                    // raises the existing row's freshness. A re-pull of the
                    // same snapshot is a no-op (not counted); `INSERT OR
                    // IGNORE`'s `changes()` convention does not distinguish
                    // "inserted" from "updated", so we look up first.
                    let existing: Option<i64> = tx
                        .query_row(
                            "SELECT last_seen_at FROM observed_orders
                             WHERE server_id = ?1 AND snapshot_hash = ?2 AND order_id = ?3",
                            params![order.server_id, order.snapshot_hash, order.order_id],
                            |row| row.get(0),
                        )
                        .optional()?;
                    match existing {
                        None => {
                            statement.execute(params![
                                order.observed_at,
                                order.server_id,
                                order.order_id,
                                order.item_type_id,
                                order.item_group_type_id,
                                order.location_id,
                                order.quality_level,
                                order.enchantment_level,
                                order.unit_price_silver,
                                order.amount,
                                order.auction_type,
                                order.expires,
                                order.source,
                                order.snapshot_hash,
                            ])?;
                            pulled.orders += 1;
                        }
                        Some(last_seen_at) => {
                            // This is the same order + snapshot already local.
                            // The pull refreshes its freshness only when it is
                            // genuinely newer; an identical re-pull is a no-op
                            // and must not be counted as an update.
                            if order.observed_at > last_seen_at {
                                statement.execute(params![
                                    order.observed_at,
                                    order.server_id,
                                    order.order_id,
                                    order.item_type_id,
                                    order.item_group_type_id,
                                    order.location_id,
                                    order.quality_level,
                                    order.enchantment_level,
                                    order.unit_price_silver,
                                    order.amount,
                                    order.auction_type,
                                    order.expires,
                                    order.source,
                                    order.snapshot_hash,
                                ])?;
                                pulled.orders_updated += 1;
                            }
                        }
                    }
                }
            }
            tx.commit()?;
        }
        for chunk in histories.chunks(CLOUD_PULL_CHUNK) {
            let tx = self.conn.transaction()?;
            {
                let mut history_statement = tx.prepare(
                    "INSERT INTO observed_histories (
                        observed_at, server_id, albion_id, location_id, quality_level,
                        timescale, item_amount, silver_amount, ts, snapshot_hash
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                    ON CONFLICT(server_id, snapshot_hash, ts) DO UPDATE SET
                        observed_at = MAX(observed_histories.observed_at, excluded.observed_at)",
                )?;
                let mut marker_statement = tx.prepare(
                    "INSERT OR IGNORE INTO cloud_pulled_histories (
                        server_id, albion_id, location_id, quality_level, timescale, ts
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )?;
                for history in chunk {
                    let existing: Option<i64> = tx
                        .query_row(
                            "SELECT observed_at FROM observed_histories
                             WHERE server_id = ?1 AND snapshot_hash = ?2 AND ts = ?3",
                            params![history.server_id, history.snapshot_hash, history.timestamp],
                            |row| row.get(0),
                        )
                        .optional()?;
                    match existing {
                        None => {
                            history_statement.execute(params![
                                history.observed_at,
                                history.server_id,
                                history.albion_id,
                                history.location_id,
                                history.quality_level,
                                history.timescale,
                                history.item_amount,
                                history.silver_amount,
                                history.timestamp,
                                history.snapshot_hash,
                            ])?;
                            pulled.histories += 1;
                        }
                        Some(observed_at) => {
                            if history.observed_at > observed_at {
                                history_statement.execute(params![
                                    history.observed_at,
                                    history.server_id,
                                    history.albion_id,
                                    history.location_id,
                                    history.quality_level,
                                    history.timescale,
                                    history.item_amount,
                                    history.silver_amount,
                                    history.timestamp,
                                    history.snapshot_hash,
                                ])?;
                                pulled.histories_updated += 1;
                            }
                        }
                    }
                    marker_statement.execute(params![
                        history.server_id,
                        history.albion_id,
                        history.location_id,
                        history.quality_level,
                        history.timescale,
                        history.timestamp,
                    ])?;
                }
            }
            tx.commit()?;
        }
        for chunk in gold.chunks(CLOUD_PULL_CHUNK) {
            let tx = self.conn.transaction()?;
            {
                let mut gold_statement = tx.prepare(
                    "INSERT INTO observed_gold (observed_at, server_id, ts, price)
                     VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(server_id, ts) DO UPDATE SET
                        observed_at = MAX(observed_gold.observed_at, excluded.observed_at),
                        price = CASE
                            WHEN excluded.observed_at > observed_gold.observed_at
                            THEN excluded.price
                            ELSE observed_gold.price
                        END",
                )?;
                let mut marker_statement = tx.prepare(
                    "INSERT OR IGNORE INTO cloud_pulled_gold (server_id, ts) VALUES (?1, ?2)",
                )?;
                for point in chunk {
                    let existing: Option<(i64, i64)> = tx
                        .query_row(
                            "SELECT observed_at, price FROM observed_gold
                             WHERE server_id = ?1 AND ts = ?2",
                            params![point.server_id, point.timestamp],
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .optional()?;
                    match existing {
                        None => {
                            gold_statement.execute(params![
                                point.observed_at,
                                point.server_id,
                                point.timestamp,
                                point.price,
                            ])?;
                            pulled.gold += 1;
                        }
                        Some((observed_at, price)) => {
                            if point.observed_at > observed_at
                                || (point.observed_at == observed_at && point.price != price)
                            {
                                gold_statement.execute(params![
                                    point.observed_at,
                                    point.server_id,
                                    point.timestamp,
                                    point.price,
                                ])?;
                                pulled.gold_updated += 1;
                            }
                        }
                    }
                    marker_statement.execute(params![point.server_id, point.timestamp])?;
                }
            }
            tx.commit()?;
        }
        if pulled.orders > 0 || pulled.orders_updated > 0 {
            self.conn.execute(
                "INSERT INTO meta (key, value) VALUES ('orders_revision', '1')
                 ON CONFLICT(key) DO UPDATE SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT)",
                [],
            )?;
        }
        if pulled.total() > 0 {
            let tx = self.conn.transaction()?;
            bump_data_version(&tx, true)?;
            tx.commit()?;
        }
        Ok(pulled)
    }
}

/// Marker used by `albion-rust-app`'s `self-check`.
pub fn self_check() {
    let _ = albion_rust_core::ServerId::Asia;
    let _ = count_market_orders(&[]);
}

fn count_market_orders(observations: &[Observation]) -> usize {
    observations.iter().map(Observation::record_count).sum()
}

fn map_order_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredOrder> {
    Ok(StoredOrder {
        order_id: row.get(0)?,
        item_type_id: row.get(1)?,
        item_group_type_id: row.get(2)?,
        location_id: row.get(3)?,
        quality_level: row.get(4)?,
        enchantment_level: row.get(5)?,
        unit_price_silver: row.get(6)?,
        amount: row.get(7)?,
        auction_type: row.get(8)?,
        expires: row.get(9)?,
        source: row.get(10)?,
        observed_at: row.get(11)?,
        last_seen_at: row.get(12)?,
    })
}

/// Bump the EF-1 monotonic `data_version` counter inside the caller's
/// transaction. Takes `&Connection` (a `Transaction` derefs to it) so the
/// increment commits atomically with the rows it describes — a poll can never
/// observe new rows with an unchanged version.
fn bump_data_version(conn: &Connection, touch: bool) -> Result<()> {
    if !touch {
        return Ok(());
    }
    conn.execute(
        "INSERT INTO meta (key, value) VALUES ('data_version', '1')
         ON CONFLICT(key) DO UPDATE SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT)",
        [],
    )?;
    Ok(())
}

/// Shared additive slice resolution for the latest-order queries (Phase 1.5 /
/// RC-9).
///
/// One row per `(item, location, side, quality, enchantment, order_id)`: the
/// newest `last_seen_at` observation of that order, local winning a tie. A
/// snapshot from a partner therefore **adds** its rows to the slice instead of
/// replacing the whole slice — a narrow single-item query cannot erase a
/// broader listing, and two players capturing the same market at nearly the
/// same time both contribute.
///
/// The trade-off (1.5b): an order a later snapshot dropped (sold/delisted) is
/// not removed from the slice; it ages out at the shared freshness bound
/// (`albion_rust_market::DEFAULT_MAX_LOCAL_AGE`), which is also what
/// `local_quotes_detailed` enforces.
///
/// `item_filter` is a SQL predicate over `observed_orders` (using only the
/// named parameters it is given); it must constrain the `item_type_id` so the
/// `ix_observed_orders_slice_rank` range scan can be used.
fn latest_orders_query(item_filter: &str, extra_filter: &str, order_by: &str) -> String {
    format!(
        "SELECT o.order_id, o.item_type_id, o.item_group_type_id, o.location_id,
                o.quality_level, o.enchantment_level, o.unit_price_silver, o.amount,
                o.auction_type, o.expires, o.source, o.observed_at, o.last_seen_at
         FROM (
             SELECT order_id, item_type_id, item_group_type_id, location_id, quality_level,
                    enchantment_level, unit_price_silver, amount, auction_type, expires,
                    source, observed_at, last_seen_at,
                    ROW_NUMBER() OVER (
                        PARTITION BY item_type_id, location_id, auction_type,
                                     quality_level, enchantment_level, order_id
                        ORDER BY last_seen_at DESC,
                                 CASE WHEN source LIKE 'cloud%' THEN 1 ELSE 0 END ASC,
                                 observed_at DESC
                    ) AS order_rank
             FROM observed_orders
             WHERE {item_filter}
               {extra_filter}
         ) o
         WHERE o.order_rank = 1
         ORDER BY {order_by}"
    )
}

/// Filters shared by [`Store::latest_orders`], [`Store::latest_orders_scoped`]
/// and [`Store::latest_orders_for_item`]: base id, `@N` form, or any `@N`
/// variant of the base.
const ITEM_FILTER: &str =
    "(item_type_id = ?1 OR item_type_id = ?4 OR item_type_id LIKE ?5 ESCAPE '\\')";

fn collect_orders(
    rows: rusqlite::MappedRows<'_, impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<StoredOrder>>,
) -> Result<Vec<StoredOrder>> {
    let mut orders = Vec::new();
    for row in rows {
        orders.push(row?);
    }
    Ok(orders)
}

/// Split an item id into its base id and optional `@N` enchantment suffix.
///
/// Captured orders keep the game's `@N` suffix (`T6_CAPEITEM_MORGANA@3`) while
/// callers address the base id plus a separate enchantment level. Only a
/// numeric suffix counts as an enchantment; anything else stays part of the id.
#[must_use]
pub fn split_enchanted(item_type_id: &str) -> (&str, Option<i64>) {
    match item_type_id.rsplit_once('@') {
        Some((base, suffix)) if !base.is_empty() => match suffix.parse::<i64>() {
            Ok(level) => (base, Some(level)),
            Err(_) => (item_type_id, None),
        },
        _ => (item_type_id, None),
    }
}

/// `LIKE` pattern matching every `@N` variant of the item id's base.
///
/// Capture stores enchanted orders under the game's `@N` form (`T6_X@3`)
/// while callers address the base id plus a separate enchantment level, so a
/// lookup matches the id given as well as its `@N` variants. The returned
/// pattern is `%`-escaped for `LIKE ... ESCAPE '\'`.
fn item_match_pattern(item_type_id: &str) -> String {
    let (base, _) = split_enchanted(item_type_id);
    let mut pattern = String::with_capacity(base.len() + 3);
    for ch in base.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            pattern.push('\\');
        }
        pattern.push(ch);
    }
    pattern.push_str("@%");
    pattern
}

/// Wrap `query` in `%…%` and escape SQL `LIKE` metacharacters (`\`, `%`, `_`).
fn like_pattern(query: &str) -> String {
    let mut pattern = String::with_capacity(query.len() + 2);
    pattern.push('%');
    for ch in query.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            pattern.push('\\');
        }
        pattern.push(ch);
    }
    pattern.push('%');
    pattern
}

#[cfg(test)]
mod tests {
    use super::*;
    use albion_rust_albion::{
        AuctionSource, GoldPricesObservation, MarketHistoriesObservation, MarketHistoryEntry,
        MarketOrder, MarketOrdersObservation, RequestContext,
    };

    fn sample(source: AuctionSource, hash: &str) -> Observation {
        Observation::MarketOrders(MarketOrdersObservation {
            source,
            server_id: None,
            location_id: "3005".to_string(),
            context: Some(RequestContext::default()),
            snapshot_hash: hash.to_string(),
            orders: vec![
                MarketOrder {
                    id: 1,
                    item_type_id: "T4_BAG".to_string(),
                    location_id: Some("3005".to_string()),
                    unit_price_silver: 100,
                    amount: 5,
                    auction_type: "offer".to_string(),
                    ..MarketOrder::default()
                },
                MarketOrder {
                    id: 2,
                    item_type_id: "T4_BAG".to_string(),
                    location_id: Some("3005".to_string()),
                    unit_price_silver: 50,
                    amount: 3,
                    auction_type: "offer".to_string(),
                    ..MarketOrder::default()
                },
            ],
        })
    }

    #[test]
    fn inserts_and_queries_latest_orders() {
        let mut store = Store::open_in_memory().expect("open");
        assert_eq!(store.schema_version(), SCHEMA_VERSION);
        let inserted = store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        assert_eq!(inserted, 2);
        assert_eq!(store.order_count(), 2);

        let orders = store.latest_orders("T4_BAG", None).unwrap();
        assert_eq!(orders.len(), 2);
        assert_eq!(orders[0].unit_price_silver, 50);
        assert_eq!(orders[1].unit_price_silver, 100);
    }

    #[test]
    fn duplicate_snapshot_advances_freshness_without_new_rows() {
        let mut store = Store::open_in_memory().expect("open");
        let sample = sample(AuctionSource::Offers, "h1");
        assert_eq!(
            store
                .insert_observations(std::slice::from_ref(&sample), 1000)
                .unwrap(),
            2
        );
        let orders = store.latest_orders("T4_BAG", None).unwrap();
        assert_eq!(orders.len(), 2);
        assert!(orders.iter().all(|order| order.observed_at == 1000));
        assert!(orders.iter().all(|order| order.last_seen_at == 1000));

        let revision = store.orders_revision().unwrap();
        assert_eq!(
            store
                .insert_observations(std::slice::from_ref(&sample), 2000)
                .unwrap(),
            2
        );
        assert_eq!(store.order_count(), 2, "no duplicate rows");
        let orders = store.latest_orders("T4_BAG", None).unwrap();
        assert_eq!(orders.len(), 2);
        assert!(
            orders
                .iter()
                .all(|order| order.observed_at == 1000 && order.last_seen_at == 2000),
            "re-observation advances freshness but keeps the first capture time"
        );
        assert_eq!(
            store.orders_revision().unwrap(),
            revision + 1,
            "advancing freshness must notify the UI"
        );

        // A replay stamped earlier never moves freshness backwards.
        store
            .insert_observations(std::slice::from_ref(&sample), 1500)
            .unwrap();
        let orders = store.latest_orders("T4_BAG", None).unwrap();
        assert!(orders.iter().all(|order| order.last_seen_at == 2000));
    }

    /// One order id can appear in a cloud row and in a local capture for the
    /// same slice (Phase 1.5: the slice is additive). A cloud row and a local
    /// row for the *same* order id resolve to the newer observation (local
    /// winning a tie); a cloud row for a different order id adds to the slice
    /// instead of replacing it.
    #[test]
    fn cloud_row_never_supersedes_a_newer_local_row() {
        let mut store = Store::open_in_memory().expect("open");
        // Same order id 1 in a cloud row (5 000) and a newer local capture
        // (9 000): the local observation wins on every query path.
        let mut cloud = push_order(1, 5_000, "cloud:abc:offers");
        cloud.item_type_id = "T4_BAG".to_string();
        cloud.location_id = "4002".to_string();
        cloud.quality_level = 0;
        cloud.enchantment_level = 0;
        cloud.unit_price_silver = 100;
        cloud.snapshot_hash = "cloud-same-order".to_string();
        store.insert_cloud_rows(&[cloud], &[], &[]).unwrap();
        let mut local = sample(AuctionSource::Offers, "h-local");
        let Observation::MarketOrders(snapshot) = &mut local else {
            panic!("expected orders");
        };
        snapshot.orders.truncate(1);
        snapshot.orders[0].id = 1;
        snapshot.orders[0].location_id = Some("4002".to_string());
        snapshot.orders[0].quality_level = Some(0);
        snapshot.orders[0].enchantment_level = Some(0);
        store.insert_observations(&[local], 9_000).unwrap();

        for orders in [
            store.latest_orders("T4_BAG", Some("4002")).unwrap(),
            store.latest_orders_scoped("T4_BAG", 0, 0).unwrap(),
            store
                .latest_orders_for_item("T4_BAG", Some(0), Some(0))
                .unwrap(),
        ] {
            assert_eq!(
                orders
                    .iter()
                    .map(|order| (order.order_id, order.source.as_str(), order.last_seen_at))
                    .collect::<Vec<_>>(),
                vec![(1, "offers", 9_000)],
                "the newer local observation of the same order wins"
            );
        }
        let filtered = store
            .latest_orders_filtered(Some("T4_BAG"), Some("4002"), 100)
            .unwrap();
        assert_eq!(
            filtered
                .iter()
                .map(|order| (order.order_id, order.source.as_str()))
                .collect::<Vec<_>>(),
            vec![(1, "offers")],
            "the Live snapshot uses the same collision rule"
        );

        // A cloud order id the local capture never saw is *added* to the slice
        // (additive, RC-9), not hidden behind the local one.
        let mut other_cloud = push_order(3, 12_000, "cloud:abc:offers");
        other_cloud.item_type_id = "T4_BAG".to_string();
        other_cloud.location_id = "4002".to_string();
        other_cloud.quality_level = 0;
        other_cloud.enchantment_level = 0;
        other_cloud.snapshot_hash = "cloud-other-order".to_string();
        store.insert_cloud_rows(&[other_cloud], &[], &[]).unwrap();
        let orders = store.latest_orders_scoped("T4_BAG", 0, 0).unwrap();
        assert_eq!(
            orders
                .iter()
                .map(|order| (order.order_id, order.source.as_str(), order.last_seen_at))
                .collect::<Vec<_>>(),
            vec![(1, "offers", 9_000), (3, "cloud:abc:offers", 12_000)],
            "a partner's different order adds to the slice"
        );
    }

    /// Phase 4 regression lock: a cloud row and a local row for the same slice
    /// are the *same* slice, so when both are seen at the same time the local
    /// capture wins the tie and the cloud row is gone, on every query path.
    #[test]
    fn a_tied_cloud_row_loses_to_the_local_capture() {
        let mut store = Store::open_in_memory().expect("open");
        let mut cloud = push_order(1, 9_000, "cloud:abc:offers");
        cloud.item_type_id = "T4_BAG".to_string();
        cloud.location_id = "4002".to_string();
        cloud.quality_level = 0;
        cloud.enchantment_level = 0;
        cloud.snapshot_hash = "cloud-tie".to_string();
        cloud.unit_price_silver = 50;
        store.insert_cloud_rows(&[cloud], &[], &[]).unwrap();

        let mut local = sample(AuctionSource::Offers, "h-local-tie");
        let Observation::MarketOrders(snapshot) = &mut local else {
            panic!("expected orders");
        };
        snapshot.orders.truncate(1);
        snapshot.orders[0].location_id = Some("4002".to_string());
        snapshot.orders[0].quality_level = Some(0);
        snapshot.orders[0].enchantment_level = Some(0);
        snapshot.orders[0].unit_price_silver = 100;
        store.insert_observations(&[local], 9_000).unwrap();

        for orders in [
            store.latest_orders("T4_BAG", Some("4002")).unwrap(),
            store.latest_orders_scoped("T4_BAG", 0, 0).unwrap(),
            store
                .latest_orders_for_item("T4_BAG", Some(0), Some(0))
                .unwrap(),
            store
                .latest_orders_filtered(Some("T4_BAG"), Some("4002"), 100)
                .unwrap(),
        ] {
            assert_eq!(
                orders
                    .iter()
                    .map(|order| (order.order_id, order.source.as_str(), order.last_seen_at))
                    .collect::<Vec<_>>(),
                vec![(1, "offers", 9_000)],
                "local wins a last_seen_at tie over a cloud row"
            );
        }

        let with_cloud = store
            .latest_orders_filtered_with_cloud(Some("T4_BAG"), Some("4002"), 100, true)
            .unwrap();
        assert!(
            with_cloud
                .iter()
                .all(|order| !order.source.starts_with("cloud")),
            "include_cloud must not resurrect the superseded cloud row"
        );
    }

    /// A store upgraded from schema 5 gains `last_seen_at` backfilled from
    /// `observed_at`, so freshness starts at what it was before the migration.
    #[test]
    fn migration_backfills_last_seen_at() {
        let store = Store::open_in_memory().expect("open");
        store
            .conn
            .execute_batch(
                "DROP TABLE observed_orders;
                 CREATE TABLE observed_orders (
                     observed_at INTEGER NOT NULL,
                     server_id INTEGER NOT NULL DEFAULT 0,
                     order_id INTEGER NOT NULL,
                     item_type_id TEXT NOT NULL,
                     item_group_type_id TEXT,
                     location_id TEXT NOT NULL,
                     quality_level INTEGER NOT NULL,
                     enchantment_level INTEGER NOT NULL,
                     unit_price_silver INTEGER NOT NULL,
                     amount INTEGER NOT NULL,
                     auction_type TEXT NOT NULL,
                     expires TEXT,
                     source TEXT NOT NULL,
                     snapshot_hash TEXT NOT NULL
                 );
                 CREATE UNIQUE INDEX ux_observed_orders_snapshot
                     ON observed_orders (server_id, snapshot_hash, order_id);
                 INSERT INTO observed_orders (observed_at, server_id, order_id, item_type_id,
                     location_id, quality_level, enchantment_level, unit_price_silver,
                     amount, auction_type, source, snapshot_hash)
                 VALUES (1234, 0, 1, 'T4_BAG', '3005', 0, 0, 500000, 1, 'offer', 'offers', 'h1');
                 DELETE FROM meta WHERE key = 'schema_version';",
            )
            .unwrap();
        store.migrate().unwrap();
        assert_eq!(store.schema_version(), SCHEMA_VERSION);
        let orders = store.latest_orders("T4_BAG", None).unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].observed_at, 1234);
        assert_eq!(orders[0].last_seen_at, 1234);
    }

    #[test]
    fn changed_price_records_a_new_observation() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        let mut updated = sample(AuctionSource::Offers, "h2");
        let Observation::MarketOrders(snapshot) = &mut updated else {
            panic!("expected market orders");
        };
        snapshot.orders[0].unit_price_silver = 80;
        store.insert_observations(&[updated], 2000).unwrap();
        let orders = store.latest_orders("T4_BAG", None).unwrap();
        // Order 1 now reports the newer price, order 2 is unchanged.
        let order1 = orders.iter().find(|o| o.order_id == 1).unwrap();
        assert_eq!(order1.unit_price_silver, 80);
    }

    #[test]
    fn location_filter_is_applied() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        assert_eq!(
            store.latest_orders("T4_BAG", Some("9999")).unwrap().len(),
            0
        );
        assert_eq!(
            store.latest_orders("T4_BAG", Some("3005")).unwrap().len(),
            2
        );
    }

    #[test]
    fn inserts_and_queries_histories() {
        let mut store = Store::open_in_memory().expect("open");
        let observation = Observation::MarketHistories(MarketHistoriesObservation {
            server_id: None,
            location_id: "3005".to_string(),
            albion_id: 2006,
            quality_level: 1,
            timescale: 2,
            snapshot_hash: "hh1".to_string(),
            entries: vec![
                MarketHistoryEntry {
                    item_amount: 10,
                    silver_amount: 1000,
                    timestamp: 100,
                },
                MarketHistoryEntry {
                    item_amount: 20,
                    silver_amount: 2000,
                    timestamp: 200,
                },
            ],
        });
        assert_eq!(
            store
                .insert_observations(std::slice::from_ref(&observation), 1000)
                .unwrap(),
            2
        );
        assert_eq!(store.history_count(), 2);
        // Re-inserting the same snapshot is idempotent.
        assert_eq!(store.insert_observations(&[observation], 2000).unwrap(), 0);
        assert_eq!(store.history_count(), 2);

        let histories = store.histories_for(2006).unwrap();
        assert_eq!(histories.len(), 2);
        assert_eq!(histories[0].timestamp, 200);
    }

    #[test]
    fn inserts_and_queries_gold() {
        let mut store = Store::open_in_memory().expect("open");
        let observation = Observation::GoldPrices(GoldPricesObservation {
            server_id: None,
            prices: vec![3000, 3050],
            timestamps: vec![100, 200],
            snapshot_hash: "g1".to_string(),
        });
        assert_eq!(
            store
                .insert_observations(std::slice::from_ref(&observation), 1000)
                .unwrap(),
            2
        );
        assert_eq!(store.gold_count(), 2);
        // A repeated timestamp is ignored (unique on server_id/ts).
        assert_eq!(store.insert_observations(&[observation], 2000).unwrap(), 0);
        assert_eq!(store.gold_count(), 2);

        let gold = store.gold_prices().unwrap();
        assert_eq!(gold.len(), 2);
        assert_eq!(gold[0].timestamp, 200);
        assert_eq!(gold[0].price, 3050);
    }

    #[test]
    fn meta_round_trips_and_overwrites() {
        let store = Store::open_in_memory().expect("open");
        assert_eq!(store.get_meta("last_character").unwrap(), None);
        store.set_meta("last_character", "Hero").unwrap();
        assert_eq!(
            store.get_meta("last_character").unwrap().as_deref(),
            Some("Hero")
        );
        store.set_meta("last_character", "Villain").unwrap();
        assert_eq!(
            store.get_meta("last_character").unwrap().as_deref(),
            Some("Villain")
        );
        store
            .set_session_meta(Some(albion_rust_core::ServerId::Europe), "Hero", "3005")
            .unwrap();
        assert_eq!(
            store.get_meta("last_server").unwrap().as_deref(),
            Some("europe")
        );
        assert_eq!(
            store.get_meta("last_location").unwrap().as_deref(),
            Some("3005")
        );
    }

    #[test]
    fn session_meta_keeps_last_known_location() {
        let store = Store::open_in_memory().expect("open");
        store
            .set_session_meta(Some(albion_rust_core::ServerId::Europe), "Hero", "4002")
            .unwrap();
        // A later capture that has not yet learned a location/character must not
        // wipe the previously stored session.
        store.set_session_meta(None, "", "").unwrap();
        assert_eq!(
            store.get_meta("last_location").unwrap().as_deref(),
            Some("4002")
        );
        assert_eq!(
            store.get_meta("last_character").unwrap().as_deref(),
            Some("Hero")
        );
        assert_eq!(
            store.get_meta("last_server").unwrap().as_deref(),
            Some("europe")
        );
    }

    #[test]
    fn filtered_latest_orders_support_item_and_location_search() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        let mut other = sample(AuctionSource::Offers, "h2");
        let Observation::MarketOrders(snapshot) = &mut other else {
            panic!("expected market orders");
        };
        snapshot.orders[0].item_type_id = "T5_BAG".to_string();
        snapshot.orders[0].location_id = Some("4002".to_string());
        snapshot.orders.truncate(1);
        store.insert_observations(&[other], 2000).unwrap();

        assert_eq!(
            store.latest_orders_filtered(None, None, 100).unwrap().len(),
            3
        );
        assert_eq!(
            store
                .latest_orders_filtered(Some("T4"), None, 100)
                .unwrap()
                .len(),
            2
        );
        let fort = store
            .latest_orders_filtered(None, Some("4002"), 100)
            .unwrap();
        assert_eq!(fort.len(), 1);
        assert_eq!(fort[0].item_type_id, "T5_BAG");
        assert!(
            store
                .latest_orders_filtered(Some("NOPE"), None, 100)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store.latest_orders_filtered(None, None, 1).unwrap().len(),
            1
        );
    }

    #[test]
    fn distinct_locations_lists_observed_markets() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        assert_eq!(
            store.distinct_locations().unwrap(),
            vec!["3005".to_string()]
        );
    }

    #[test]
    fn like_pattern_escapes_wildcards() {
        assert_eq!(like_pattern("abc"), "%abc%");
        assert_eq!(like_pattern("a%b_c\\d"), "%a\\%b\\_c\\\\d%");
    }

    #[test]
    fn aodp_cache_upserts_and_reads_back() {
        let store = Store::open_in_memory().expect("open");
        let record = AodpPriceRecord {
            server_id: 2,
            item_type_id: "T4_SOUL".to_string(),
            quality_level: 1,
            location_id: "Thetford".to_string(),
            sell_price_min: 92,
            sell_price_min_date: Some("2026-12-22T13:40:00".to_string()),
            buy_price_max: 83,
            buy_price_max_date: Some("2026-12-22T13:40:00".to_string()),
            fetched_at: 1000,
        };
        assert_eq!(
            store
                .upsert_aodp_prices(std::slice::from_ref(&record))
                .unwrap(),
            1
        );
        // Upsert replaces the same key.
        let updated = AodpPriceRecord {
            sell_price_min: 90,
            fetched_at: 2000,
            ..record.clone()
        };
        store.upsert_aodp_prices(&[updated]).unwrap();
        let rows = store.aodp_prices(2, "T4_SOUL", 1).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].sell_price_min, 90);
        assert_eq!(rows[0].fetched_at, 2000);
        assert!(store.aodp_prices(1, "T4_SOUL", 1).unwrap().is_empty());
    }

    #[test]
    fn latest_orders_scoped_filters_by_quality_and_enchant() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        // The sample defaults to quality 0, enchant 0.
        assert_eq!(store.latest_orders_scoped("T4_BAG", 0, 0).unwrap().len(), 2);
        assert!(
            store
                .latest_orders_scoped("T4_BAG", 1, 0)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn relabel_location_moves_rows_and_reports_count() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        assert_eq!(store.distinct_locations().unwrap(), vec!["3005"]);

        let changed = store.relabel_location("3005", "0007").unwrap();
        assert_eq!(changed, 2);
        assert_eq!(store.distinct_locations().unwrap(), vec!["0007"]);
        assert!(
            store
                .latest_orders_scoped("T4_BAG", 0, 0)
                .unwrap()
                .iter()
                .all(|order| order.location_id == "0007")
        );
    }

    #[test]
    fn search_and_fetch_orders_for_item() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        assert_eq!(
            store.search_item_ids(None, None, None, 100).unwrap(),
            vec!["T4_BAG".to_string()]
        );
        assert_eq!(
            store.search_item_ids(Some("BAG"), None, None, 100).unwrap(),
            vec!["T4_BAG".to_string()]
        );
        assert_eq!(
            store
                .search_item_ids(Some("BAG"), Some(4), None, 100)
                .unwrap(),
            vec!["T4_BAG".to_string()]
        );
        // Tier 5 has no captured rows.
        assert!(
            store
                .search_item_ids(None, Some(5), None, 100)
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .search_item_ids(Some("NOPE"), None, None, 100)
                .unwrap()
                .is_empty()
        );

        let orders = store.latest_orders_for_item("T4_BAG", None, None).unwrap();
        assert_eq!(orders.len(), 2);
    }

    #[test]
    fn favorites_round_trip() {
        let store = Store::open_in_memory().expect("open");
        assert!(store.favorites().unwrap().is_empty());
        assert!(!store.is_favorite(2, "T4_SOUL", 1, 0).unwrap());

        store.add_favorite(2, "T4_SOUL", 1, 0, 1_000).unwrap();
        // Idempotent.
        store.add_favorite(2, "T4_SOUL", 1, 0, 2_000).unwrap();
        assert!(store.is_favorite(2, "T4_SOUL", 1, 0).unwrap());
        let favorites = store.favorites().unwrap();
        assert_eq!(favorites.len(), 1);
        assert_eq!(favorites[0].item_type_id, "T4_SOUL");
        assert_eq!(favorites[0].quality_level, 1);

        store.remove_favorite(2, "T4_SOUL", 1, 0).unwrap();
        assert!(store.favorites().unwrap().is_empty());
    }

    /// One observation holding a single enchanted order, as capture stores it.
    fn enchanted_offer(id: i64, item_type_id: &str, enchant: i64, hash: &str) -> Observation {
        Observation::MarketOrders(MarketOrdersObservation {
            source: AuctionSource::Offers,
            server_id: None,
            location_id: "4002".to_string(),
            context: None,
            snapshot_hash: hash.to_string(),
            orders: vec![MarketOrder {
                id,
                item_type_id: item_type_id.to_string(),
                location_id: Some("4002".to_string()),
                quality_level: Some(4),
                enchantment_level: Some(enchant),
                unit_price_silver: 9_000_000,
                amount: 1,
                auction_type: "offer".to_string(),
                ..MarketOrder::default()
            }],
        })
    }

    /// Capture keeps the game's `@N` suffix on `item_type_id`; callers address
    /// the bare id (plus a separate enchantment level) and must still find it.
    #[test]
    fn enchanted_orders_match_base_and_suffixed_item_ids() {
        let mut store = Store::open_in_memory().expect("open");
        let item = "T6_CAPEITEM_MORGANA@3";
        store
            .insert_observations(&[enchanted_offer(1, item, 3, "h1")], 1_000)
            .unwrap();

        for query in [item, "T6_CAPEITEM_MORGANA", "T6_CAPEITEM_MORGANA@3"] {
            assert_eq!(
                store.latest_orders(query, None).unwrap().len(),
                1,
                "latest_orders({query})"
            );
            assert_eq!(
                store
                    .latest_orders_for_item(query, Some(4), Some(3))
                    .unwrap()
                    .len(),
                1,
                "latest_orders_for_item({query})"
            );
        }
        // The bare id also resolves the enchantment level from the suffix.
        assert_eq!(
            store
                .latest_orders_for_item(item, Some(4), None)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            store
                .latest_orders_scoped("T6_CAPEITEM_MORGANA", 4, 3)
                .unwrap()
                .len(),
            1
        );
        // A different enchantment must not match.
        assert!(
            store
                .latest_orders_for_item("T6_CAPEITEM_MORGANA", Some(4), Some(2))
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn data_version_changes_only_when_rows_change() {
        let mut store = Store::open_in_memory().expect("open");
        let empty = store.data_version().unwrap();
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1000)
            .unwrap();
        let first = store.data_version().unwrap();
        assert_ne!(first, empty);
        assert_eq!(store.data_version().unwrap(), first);
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h2")], 2000)
            .unwrap();
        assert_ne!(store.data_version().unwrap(), first);
    }

    /// A new row whose `observed_at` reuses an earlier timestamp must still
    /// bump `data_version`: the UI polls only that fingerprint, so a stale
    /// timestamp would otherwise leave the visible tables behind.
    #[test]
    fn data_version_bumps_when_rows_reuse_an_older_timestamp() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 5_000)
            .unwrap();
        let first = store.data_version().unwrap();
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h2")], 1_000)
            .unwrap();
        assert_ne!(store.data_version().unwrap(), first);
    }

    #[test]
    fn item_match_pattern_escapes_like_wildcards() {
        // `_` is also a LIKE wildcard, so it is escaped like `%` and `\`.
        assert_eq!(item_match_pattern("T6_A@3"), "T6\\_A@%");
        assert_eq!(item_match_pattern("T6_A"), "T6\\_A@%");
        assert_eq!(item_match_pattern("T6_%A"), "T6\\_\\%A@%");
        // A non-numeric suffix is part of the id, not an enchantment.
        assert_eq!(item_match_pattern("T6_A@x"), "T6\\_A@x@%");
    }

    /// Phase 1.5 / RC-9: two observations of the same slice are additive. A
    /// later snapshot does not erase an order it no longer lists (the trade-off
    /// is a bounded-staleness window at
    /// `albion_rust_market::DEFAULT_MAX_LOCAL_AGE`); each order id keeps its
    /// newest `last_seen_at`, so an order still listed is refreshed while a
    /// dropped one is kept at its old age until the bound hides it.
    #[test]
    fn additive_slice_keeps_every_order_and_refreshes_the_still_listed_ones() {
        let snapshot = |hash: &str, orders: Vec<MarketOrder>| {
            Observation::MarketOrders(MarketOrdersObservation {
                source: AuctionSource::Offers,
                server_id: None,
                location_id: "1002".to_string(),
                context: None,
                snapshot_hash: hash.to_string(),
                orders,
            })
        };
        let offer = |id: i64, price: i64| MarketOrder {
            id,
            item_type_id: "T4_RELIC".to_string(),
            location_id: Some("1002".to_string()),
            quality_level: Some(1),
            enchantment_level: Some(0),
            unit_price_silver: price,
            amount: 1,
            auction_type: "offer".to_string(),
            ..MarketOrder::default()
        };
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(
                &[snapshot(
                    "old",
                    vec![offer(1, 2_660_000), offer(2, 2_700_000)],
                )],
                1_000,
            )
            .unwrap();
        store
            .insert_observations(
                &[snapshot(
                    "new",
                    vec![offer(2, 2_700_000), offer(3, 3_840_000)],
                )],
                2_000,
            )
            .unwrap();

        let orders = store
            .latest_orders_for_item("T4_RELIC", Some(1), Some(0))
            .unwrap();
        assert_eq!(
            orders
                .iter()
                .map(|order| (order.order_id, order.unit_price_silver, order.last_seen_at))
                .collect::<Vec<_>>(),
            vec![
                (1, 2_660_000, 1_000),
                (2, 2_700_000, 2_000),
                (3, 3_840_000, 2_000)
            ],
            "the slice is additive: order 1 stays, order 2 is refreshed by the newer snapshot"
        );
        assert_eq!(
            store
                .latest_orders_for_item("T4_RELIC", Some(1), Some(0))
                .unwrap()
                .len(),
            store.latest_orders("T4_RELIC", None).unwrap().len()
        );
        assert_eq!(
            store.latest_orders_scoped("T4_RELIC", 1, 0).unwrap().len(),
            3
        );
    }

    /// Phase 1.5b: the bounded-staleness trade-off is enforced by the market
    /// layer's age cutoff on `last_seen_at` (the store slice is additive).
    #[test]
    fn a_dropped_order_keeps_its_old_last_seen_at_for_the_age_cutoff() {
        let snapshot = |hash: &str, orders: Vec<MarketOrder>| {
            Observation::MarketOrders(MarketOrdersObservation {
                source: AuctionSource::Offers,
                server_id: None,
                location_id: "1002".to_string(),
                context: None,
                snapshot_hash: hash.to_string(),
                orders,
            })
        };
        let offer = |id: i64, price: i64| MarketOrder {
            id,
            item_type_id: "T4_RELIC".to_string(),
            location_id: Some("1002".to_string()),
            quality_level: Some(1),
            enchantment_level: Some(0),
            unit_price_silver: price,
            amount: 1,
            auction_type: "offer".to_string(),
            ..MarketOrder::default()
        };
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_observations(&[snapshot("old", vec![offer(1, 100)])], 1_000)
            .unwrap();
        store
            .insert_observations(&[snapshot("new", vec![offer(2, 200)])], 2_000)
            .unwrap();

        let orders = store.latest_orders_scoped("T4_RELIC", 1, 0).unwrap();
        assert_eq!(
            orders
                .iter()
                .map(|order| (order.order_id, order.last_seen_at))
                .collect::<Vec<_>>(),
            vec![(1, 1_000), (2, 2_000)],
            "the dropped order keeps the age the freshness cutoff uses to hide it"
        );
    }

    fn push_order(order_id: i64, observed_at: i64, source: &str) -> CloudPushOrder {
        CloudPushOrder {
            server_id: 2,
            order_id,
            item_type_id: "T4_BAG".to_string(),
            item_group_type_id: Some("T4_BAG".to_string()),
            location_id: "3005".to_string(),
            quality_level: 1,
            enchantment_level: 0,
            unit_price_silver: 100,
            amount: 5,
            auction_type: "offer".to_string(),
            expires: None,
            source: source.to_string(),
            observed_at,
            snapshot_hash: format!("h{order_id}"),
        }
    }

    #[test]
    fn cloud_push_rows_skips_pulled_and_older_rows() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_cloud_rows(
                &[
                    push_order(1, 100, "cloud:abc:offers"),
                    push_order(2, 200, "cloud:abc:offers"),
                ],
                &[],
                &[],
            )
            .unwrap();
        let (orders, _, _) = store.cloud_push_rows(2, 0).unwrap();
        assert!(orders.is_empty(), "pulled rows must not be pushed back");

        let mut local = sample(AuctionSource::Offers, "local-1");
        let Observation::MarketOrders(snapshot) = &mut local else {
            panic!("expected orders");
        };
        snapshot.server_id = Some(albion_rust_core::ServerId::Asia);
        store.insert_observations(&[local], 5000).unwrap();

        let (orders, _, _) = store.cloud_push_rows(2, 0).unwrap();
        assert_eq!(orders.len(), 2);
        assert!(orders.iter().all(|order| order.source == "offers"));
        assert_eq!(orders[0].observed_at, 5000);

        let (orders, _, _) = store.cloud_push_rows(2, 5000).unwrap();
        assert!(orders.is_empty(), "watermark excludes older rows");
    }

    #[test]
    fn cloud_pending_counts_matches_what_a_push_would_select() {
        let mut store = Store::open_in_memory().expect("open");
        assert_eq!(
            store.cloud_pending_counts(2, 0).unwrap(),
            CloudPending::default()
        );

        store
            .insert_cloud_rows(&[push_order(1, 100, "cloud:abc:offers")], &[], &[])
            .unwrap();
        let mut local = sample(AuctionSource::Offers, "local-1");
        let Observation::MarketOrders(snapshot) = &mut local else {
            panic!("expected orders");
        };
        snapshot.server_id = Some(albion_rust_core::ServerId::Asia);
        store.insert_observations(&[local], 5000).unwrap();

        let pending = store.cloud_pending_counts(2, 0).unwrap();
        assert_eq!(pending.orders, 2, "pulled rows are never pending");
        assert_eq!(pending.total(), 2);
        assert_eq!(
            pending.orders as usize,
            store.cloud_push_rows(2, 0).unwrap().0.len()
        );

        let pending = store.cloud_pending_counts(2, 5000).unwrap();
        assert_eq!(pending.orders, 0, "rows at the watermark are covered");
    }

    #[test]
    fn store_error_classifies_sqlite_busy_as_transient() {
        let busy = StoreError::Sqlite(rusqlite::Error::SqliteFailure(
            rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
            None,
        ));
        assert!(busy.is_busy());
        let io = StoreError::Io(std::io::Error::other("disk"));
        assert!(!io.is_busy());
    }

    #[test]
    fn insert_cloud_rows_is_idempotent_and_does_not_echo() {
        let mut store = Store::open_in_memory().expect("open");
        let rows = vec![push_order(7, 900, "cloud:abc:offers")];
        let first = store.insert_cloud_rows(&rows, &[], &[]).unwrap();
        assert_eq!(first.orders, 1);
        let second = store.insert_cloud_rows(&rows, &[], &[]).unwrap();
        assert_eq!(second.orders, 0, "re-pull is a no-op");

        let orders = store.latest_orders("T4_BAG", None).unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].source, "cloud:abc:offers");

        let (pushable, _, _) = store.cloud_push_rows(2, 0).unwrap();
        assert!(pushable.is_empty());
    }

    #[test]
    fn insert_cloud_rows_bumps_data_version_for_the_ui() {
        let mut store = Store::open_in_memory().expect("open");
        let before = store.data_version().unwrap();
        let pulls = store
            .insert_cloud_rows(&[push_order(9, 1234, "cloud:abc:offers")], &[], &[])
            .unwrap();
        assert_eq!(pulls.orders, 1);
        assert_ne!(store.data_version().unwrap(), before);
    }

    #[test]
    fn orders_revision_only_moves_forward_for_order_writes() {
        let mut store = Store::open_in_memory().expect("open");
        assert_eq!(store.orders_revision().unwrap(), 0);

        store
            .set_meta("last_character", "Tester")
            .expect("meta write");
        assert_eq!(
            store.orders_revision().unwrap(),
            0,
            "meta writes never touch the orders revision"
        );

        let pull = |store: &mut Store| {
            store
                .insert_cloud_rows(
                    &[],
                    &[CloudPushHistory {
                        server_id: 1,
                        albion_id: 1,
                        location_id: "4002".to_string(),
                        quality_level: 1,
                        timescale: 1,
                        item_amount: 3,
                        silver_amount: 300,
                        timestamp: 1_000,
                        snapshot_hash: "history-hash".to_string(),
                        observed_at: 2_000,
                    }],
                    &[],
                )
                .unwrap()
        };
        assert_eq!(pull(&mut store).histories, 1);
        assert_eq!(
            store.orders_revision().unwrap(),
            0,
            "a history-only pull leaves the orders revision alone"
        );

        let pulls = store
            .insert_cloud_rows(&[push_order(1, 1_000, "cloud:abc:offers")], &[], &[])
            .unwrap();
        assert_eq!(pulls.orders, 1);
        let after_pull = store.orders_revision().unwrap();
        assert_eq!(after_pull, 1);

        let pulls = store
            .insert_cloud_rows(&[push_order(1, 1_000, "cloud:abc:offers")], &[], &[])
            .unwrap();
        assert_eq!(pulls.orders, 0, "a re-pull adds no rows");
        assert_eq!(
            store.orders_revision().unwrap(),
            after_pull,
            "a pull that adds no orders does not move the revision"
        );
    }

    #[test]
    fn orders_revision_bumps_when_local_observations_store() {
        let mut store = Store::open_in_memory().expect("open");
        assert_eq!(store.orders_revision().unwrap(), 0);
        store
            .insert_observations(
                &[sample(AuctionSource::Offers, "hash-1")],
                1_700_000_000_000,
            )
            .expect("insert");
        assert_eq!(store.orders_revision().unwrap(), 1);
    }

    #[test]
    fn orders_revision_returns_err_when_the_read_fails() {
        let store = Store::open_in_memory().expect("open");
        store.conn.execute_batch("DROP TABLE meta").unwrap();
        assert!(
            store.orders_revision().is_err(),
            "a failed read must surface as Err, never as a bogus 0"
        );
    }

    #[test]
    fn connections_set_a_busy_timeout() {
        let store = Store::open_in_memory().expect("open");
        assert_eq!(store.busy_timeout_ms(), BUSY_TIMEOUT_MS);
    }

    /// EF-1 / 1.8: `data_version` is a single `meta` row read, so a dropped
    /// observation table no longer affects it; a store whose `meta` table is
    /// gone (or unreadable) must still surface as `Err`, never a bogus 0.
    #[test]
    fn data_version_returns_err_instead_of_zero_when_the_read_fails() {
        let store = Store::open_in_memory().expect("open");
        store.conn.execute_batch("DROP TABLE meta").unwrap();
        assert!(
            store.data_version().is_err(),
            "a failed read must surface as Err, never as a bogus 0"
        );
    }

    /// EF-1 / 1.8: `data_version` reads one `meta` row; `EXPLAIN QUERY PLAN`
    /// for the fast path must be a `SEARCH meta USING INDEX` and touch no
    /// observation table.
    #[test]
    fn data_version_is_a_single_row_read() {
        let mut store = Store::open_in_memory().expect("open");
        let plan = explain_query_plan(&store, "SELECT value FROM meta WHERE key = 'data_version'");
        assert!(
            plan.iter()
                .any(|step| step.contains("USING INDEX") || step.contains("USING PRIMARY KEY")),
            "data_version must be an index lookup, got {plan:?}"
        );
        assert!(
            !plan.iter().any(|step| step.contains("observed_")),
            "data_version must not touch an observation table: {plan:?}"
        );
        // And it moves when a write happens (both a capture and a pull).
        let before = store.data_version().unwrap();
        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1_000)
            .unwrap();
        let after_capture = store.data_version().unwrap();
        assert!(after_capture > before);
        store
            .insert_cloud_rows(&[push_order(1, 2_000, "cloud:abc:offers")], &[], &[])
            .unwrap();
        assert!(store.data_version().unwrap() > after_capture);
        // An unrelated meta write does not move the counter.
        let steady = store.data_version().unwrap();
        store.set_meta("last_character", "Hero").unwrap();
        assert_eq!(store.data_version().unwrap(), steady);
    }

    /// EF-7 / 1.9: `change_versions` returns both counters in one read, and
    /// they stay in step with the individual accessors.
    #[test]
    fn change_versions_returns_both_counters_in_one_read() {
        let mut store = Store::open_in_memory().expect("open");
        let (version, revision) = store.change_versions().unwrap();
        assert_eq!(version, store.data_version().unwrap());
        assert_eq!(revision, store.orders_revision().unwrap());

        store
            .insert_observations(&[sample(AuctionSource::Offers, "h1")], 1_000)
            .unwrap();
        let (version_after, revision_after) = store.change_versions().unwrap();
        assert!(version_after > version);
        assert!(revision_after > revision);
        assert_eq!(version_after, store.data_version().unwrap());
        assert_eq!(revision_after, store.orders_revision().unwrap());

        // The combined read is one statement over `meta`, no observation scan.
        let plan = explain_query_plan(
            &store,
            "SELECT key, value FROM meta WHERE key IN ('data_version', 'orders_revision')",
        );
        assert!(
            !plan.iter().any(|step| step.contains("observed_")),
            "change_versions must not scan observation tables: {plan:?}"
        );
    }

    /// EF-2 / 1.8: the push select and the pending count use the
    /// `(server_id, observed_at)` index instead of scanning/temp-sorting.
    #[test]
    fn a_push_select_uses_the_server_time_index() {
        let store = Store::open_in_memory().expect("open");
        let push_plan = explain_query_plan(
            &store,
            "SELECT server_id, order_id, item_type_id, item_group_type_id, location_id,
                    quality_level, enchantment_level, unit_price_silver, amount,
                    auction_type, expires, source, observed_at, snapshot_hash
             FROM observed_orders
             WHERE server_id IN (2, 0) AND observed_at > 0 AND source NOT LIKE 'cloud%'
             ORDER BY observed_at ASC LIMIT 5000",
        );
        assert!(
            push_plan
                .iter()
                .any(|step| step.contains("ix_observed_orders_server_time")),
            "push select must use the server/time index, got {push_plan:?}"
        );
        let pending_plan = explain_query_plan(
            &store,
            "SELECT COUNT(*) FROM observed_orders
             WHERE server_id IN (2, 0) AND observed_at > 0 AND source NOT LIKE 'cloud%'",
        );
        assert!(
            pending_plan
                .iter()
                .any(|step| step.contains("ix_observed_orders_server_time")),
            "pending count must use the server/time index, got {pending_plan:?}"
        );
    }

    /// EF-3 / 1.7: the additive slice query uses the rank index as a range
    /// scan for an item id (the leading key of `ix_observed_orders_slice_rank`)
    /// and no longer scans every order row.
    #[test]
    fn a_slice_query_uses_the_rank_index() {
        let store = Store::open_in_memory().expect("open");
        let sql = latest_orders_query(
            "item_type_id = 'T4_BAG'",
            "",
            "o.unit_price_silver ASC, o.order_id ASC",
        );
        let plan = explain_query_plan(&store, &sql);
        assert!(
            plan.iter()
                .any(|step| step.contains("SEARCH")
                    && step.contains("ix_observed_orders_slice_rank")),
            "slice query must range-scan the rank index, got {plan:?}"
        );
        assert!(
            !plan
                .iter()
                .any(|step| step.contains("SCAN observed_orders") && !step.contains("USING INDEX")),
            "slice query must not full-scan observed_orders, got {plan:?}"
        );
    }

    fn explain_query_plan(store: &Store, sql: &str) -> Vec<String> {
        let mut statement = store
            .conn
            .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .expect("prepare explain");
        let rows = statement
            .query_map([], |row| row.get::<_, String>(3))
            .expect("query plan");
        rows.map(|row| row.expect("plan row")).collect()
    }

    #[test]
    fn insert_cloud_rows_chunks_into_multiple_transactions() {
        let mut store = Store::open_in_memory().expect("open");
        let count = CLOUD_PULL_CHUNK * 2 + 5;
        let rows: Vec<CloudPushOrder> = (0..count)
            .map(|index| push_order(index as i64, 1_000 + index as i64, "cloud:abc:offers"))
            .collect();
        let pulled = store.insert_cloud_rows(&rows, &[], &[]).unwrap();
        assert_eq!(pulled.orders, count);
        let stored: i64 = store
            .conn
            .query_row("SELECT COUNT(*) FROM observed_orders", [], |row| row.get(0))
            .unwrap();
        assert_eq!(stored, count as i64);
        // A chunk boundary mid-stream must not lose the earlier chunks.
        let more: Vec<CloudPushOrder> = (count..count + CLOUD_PULL_CHUNK + 3)
            .map(|index| push_order(index as i64, 10_000 + index as i64, "cloud:abc:offers"))
            .collect();
        let pulled = store.insert_cloud_rows(&more, &[], &[]).unwrap();
        assert_eq!(pulled.orders, more.len());
        let stored: i64 = store
            .conn
            .query_row("SELECT COUNT(*) FROM observed_orders", [], |row| row.get(0))
            .unwrap();
        assert_eq!(stored, (count + more.len()) as i64);
    }

    #[test]
    fn pulled_histories_and_gold_are_not_pushed_back() {
        let mut store = Store::open_in_memory().expect("open");
        let history = CloudPushHistory {
            server_id: 2,
            albion_id: 5,
            location_id: "3005".to_string(),
            quality_level: 1,
            timescale: 1,
            item_amount: 3,
            silver_amount: 900,
            timestamp: 42,
            snapshot_hash: "hh".to_string(),
            observed_at: 700,
        };
        let point = CloudPushGold {
            server_id: 2,
            timestamp: 7,
            price: 5_000,
            observed_at: 800,
        };
        let pulled = store
            .insert_cloud_rows(
                &[push_order(1, 900, "cloud:abc:offers")],
                std::slice::from_ref(&history),
                std::slice::from_ref(&point),
            )
            .unwrap();
        assert_eq!((pulled.orders, pulled.histories, pulled.gold), (1, 1, 1));

        let (_, histories, gold) = store.cloud_push_rows(2, 0).unwrap();
        assert!(
            histories.is_empty(),
            "pulled histories must not be pushed back"
        );
        assert!(gold.is_empty(), "pulled gold must not be pushed back");

        // A genuinely local history/gold point still pushes.
        let local_history = CloudPushHistory {
            albion_id: 6,
            ..history.clone()
        };
        store
            .conn
            .execute(
                "INSERT INTO observed_histories (observed_at, server_id, albion_id, location_id,
                    quality_level, timescale, item_amount, silver_amount, ts, snapshot_hash)
                 VALUES (1000, 2, 6, '3005', 1, 1, 3, 900, 43, 'local')",
                [],
            )
            .unwrap();
        store
            .conn
            .execute(
                "INSERT INTO observed_gold (observed_at, server_id, ts, price)
                 VALUES (1100, 2, 8, 5_100)",
                [],
            )
            .unwrap();
        let (_, histories, gold) = store.cloud_push_rows(2, 0).unwrap();
        assert_eq!(histories.len(), 1);
        assert_eq!(histories[0].albion_id, local_history.albion_id);
        assert_eq!(gold.len(), 1);
        assert_eq!(gold[0].timestamp, 8);
    }

    #[test]
    fn latest_orders_filtered_can_exclude_cloud_rows() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_cloud_rows(&[push_order(1, 5_000, "cloud:abc:offers")], &[], &[])
            .unwrap();
        let mut local = sample(AuctionSource::Offers, "h-local");
        let Observation::MarketOrders(snapshot) = &mut local else {
            panic!("expected orders");
        };
        snapshot.orders[0].location_id = Some("4002".to_string());
        store.insert_observations(&[local], 4_000).unwrap();

        let all = store.latest_orders_filtered(None, None, 100).unwrap();
        assert_eq!(all.len(), 3);
        assert!(!all[0].source.starts_with("cloud"), "local rows sort first");
        assert!(
            all.last()
                .is_some_and(|order| order.source.starts_with("cloud"))
        );

        let local = store
            .latest_orders_filtered_with_cloud(None, None, 100, false)
            .unwrap();
        assert!(
            local.iter().all(|order| !order.source.starts_with("cloud")),
            "include_cloud=false excludes pulled rows"
        );
        assert_eq!(local.len(), 2);
    }

    /// Phase 2 / 2.1: a re-pull of the same snapshot refreshes `last_seen_at`
    /// on the existing row instead of inserting a duplicate, and reports the
    /// row as `updated` (not `inserted`).
    #[test]
    fn a_re_pulled_row_advances_last_seen_at_without_duplicating() {
        let mut store = Store::open_in_memory().expect("open");
        let first = store
            .insert_cloud_rows(&[push_order(7, 900, "cloud:abc:offers")], &[], &[])
            .unwrap();
        assert_eq!((first.orders, first.orders_updated), (1, 0));

        let mut later = push_order(7, 1_500, "cloud:abc:offers");
        later.snapshot_hash = "h7".to_string();
        let second = store.insert_cloud_rows(&[later], &[], &[]).unwrap();
        assert_eq!(
            (second.orders, second.orders_updated),
            (0, 1),
            "an existing snapshot with a newer stamp is an update, not an insert"
        );

        let rows: Vec<(i64, i64)> = store
            .conn
            .prepare("SELECT COUNT(*), MAX(last_seen_at) FROM observed_orders")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .map(|row| row.unwrap())
            .collect();
        assert_eq!(rows, vec![(1, 1_500)], "no duplicate, freshness moved");
        let observed: i64 = store
            .conn
            .query_row("SELECT observed_at FROM observed_orders", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(
            observed, 900,
            "observed_at keeps the first-seen capture time (MIN)"
        );
    }

    /// Phase 2 / 2.2 (RC-11): a pulled row that collides with a local row
    /// keeps the local row's `source`; it never rewrites it to `cloud:*`.
    #[test]
    fn a_pulled_row_never_rewrites_a_local_rows_source() {
        let mut store = Store::open_in_memory().expect("open");
        let mut local = sample(AuctionSource::Offers, "h-local");
        let Observation::MarketOrders(snapshot) = &mut local else {
            panic!("expected orders");
        };
        snapshot.server_id = Some(albion_rust_core::ServerId::Asia);
        snapshot.orders[0].id = 42;
        snapshot.orders.truncate(1);
        store.insert_observations(&[local], 1_000).unwrap();
        let local_source: String = store
            .conn
            .query_row(
                "SELECT source FROM observed_orders WHERE order_id = 42",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(local_source, "offers");

        let partner = CloudPushOrder {
            server_id: 2,
            order_id: 42,
            item_type_id: "T4_BAG".to_string(),
            item_group_type_id: Some("T4_BAG".to_string()),
            location_id: "3005".to_string(),
            quality_level: 1,
            enchantment_level: 0,
            unit_price_silver: 100,
            amount: 5,
            auction_type: "offer".to_string(),
            expires: None,
            source: "cloud:def:offers".to_string(),
            observed_at: 2_000,
            snapshot_hash: "h-local".to_string(),
        };
        store.insert_cloud_rows(&[partner], &[], &[]).unwrap();
        let kept_source: String = store
            .conn
            .query_row(
                "SELECT source FROM observed_orders WHERE order_id = 42",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            kept_source, "offers",
            "the existing local row keeps its own source"
        );
    }

    /// Phase 2 / 2.4: a partner row for a city we never visited lands
    /// unchanged (E2.6) and shows up in `latest_orders` for that city.
    #[test]
    fn a_partner_row_for_a_city_we_never_visited_lands_unchanged() {
        let mut store = Store::open_in_memory().expect("open");
        let mut partner = push_order(1, 900, "cloud:abc:offers");
        partner.location_id = "4002".to_string();
        partner.item_type_id = "T8_RELIC".to_string();
        partner.item_group_type_id = Some("T8_RELIC".to_string());
        partner.unit_price_silver = 9_900;
        store.insert_cloud_rows(&[partner], &[], &[]).unwrap();

        let orders = store.latest_orders("T8_RELIC", Some("4002")).unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].unit_price_silver, 9_900);
        assert_eq!(orders[0].location_id, "4002");
    }

    /// Phase 2 / E3.7: re-pulling a gold point updates `observed_at` (and the
    /// price when the pull is newer) instead of colliding with the unique
    /// `(server, ts)` index.
    #[test]
    fn gold_re_pull_updates_observed_at_not_a_duplicate() {
        let mut store = Store::open_in_memory().expect("open");
        let first = CloudPushGold {
            server_id: 2,
            timestamp: 7,
            price: 5_000,
            observed_at: 800,
        };
        let inserted = store
            .insert_cloud_rows(&[], &[], std::slice::from_ref(&first))
            .unwrap();
        assert_eq!((inserted.gold, inserted.gold_updated), (1, 0));

        let newer = CloudPushGold {
            observed_at: 1_200,
            price: 5_200,
            ..first
        };
        let updated = store
            .insert_cloud_rows(&[], &[], std::slice::from_ref(&newer))
            .unwrap();
        assert_eq!((updated.gold, updated.gold_updated), (0, 1));

        assert_eq!(store.gold_count(), 1, "no duplicate gold row");
        let prices = store.gold_prices().unwrap();
        assert_eq!(prices.len(), 1);
        assert_eq!(prices[0].observed_at, 1_200, "freshness advanced");
        assert_eq!(prices[0].price, 5_200, "the newer observation wins");

        let older = CloudPushGold {
            observed_at: 600,
            price: 4_800,
            ..first
        };
        let stale = store
            .insert_cloud_rows(&[], &[], std::slice::from_ref(&older))
            .unwrap();
        assert_eq!(
            (stale.gold, stale.gold_updated),
            (0, 0),
            "an older gold point is not an update"
        );
        let prices = store.gold_prices().unwrap();
        assert_eq!(prices[0].observed_at, 1_200);
        assert_eq!(prices[0].price, 5_200);
    }

    /// Phase 2 / E3.7: the same upsert rule for histories.
    #[test]
    fn history_re_pull_updates_observed_at_not_a_duplicate() {
        let mut store = Store::open_in_memory().expect("open");
        let history = CloudPushHistory {
            server_id: 2,
            albion_id: 5,
            location_id: "3005".to_string(),
            quality_level: 1,
            timescale: 1,
            item_amount: 3,
            silver_amount: 900,
            timestamp: 42,
            snapshot_hash: "hh".to_string(),
            observed_at: 700,
        };
        let first = store
            .insert_cloud_rows(&[], std::slice::from_ref(&history), &[])
            .unwrap();
        assert_eq!((first.histories, first.histories_updated), (1, 0));

        let newer = CloudPushHistory {
            observed_at: 900,
            ..history
        };
        let second = store
            .insert_cloud_rows(&[], std::slice::from_ref(&newer), &[])
            .unwrap();
        assert_eq!((second.histories, second.histories_updated), (0, 1));
        assert_eq!(store.history_count(), 1);
        let history_rows = store.histories_for(5).unwrap();
        assert_eq!(history_rows.len(), 1);
        assert_eq!(history_rows[0].observed_at, 900);
    }

    /// Phase 2 / 2.3: a pulled row newer than the local capture wins the
    /// additive slice for the same order id, while the local row stays in the
    /// store (and in Live).
    #[test]
    fn a_newer_pulled_row_supersedes_an_older_local_row_in_the_slice() {
        let mut store = Store::open_in_memory().expect("open");
        let mut local = sample(AuctionSource::Offers, "h-local");
        let Observation::MarketOrders(snapshot) = &mut local else {
            panic!("expected orders");
        };
        snapshot.server_id = Some(albion_rust_core::ServerId::Asia);
        snapshot.orders[0].id = 42;
        snapshot.orders.truncate(1);
        store.insert_observations(&[local], 1_000).unwrap();

        let partner = CloudPushOrder {
            server_id: 2,
            order_id: 42,
            item_type_id: "T4_BAG".to_string(),
            item_group_type_id: Some("T4_BAG".to_string()),
            location_id: "3005".to_string(),
            quality_level: 0,
            enchantment_level: 0,
            unit_price_silver: 77,
            amount: 9,
            auction_type: "offer".to_string(),
            expires: None,
            source: "cloud:def:offers".to_string(),
            observed_at: 2_000,
            snapshot_hash: "h-partner".to_string(),
        };
        store.insert_cloud_rows(&[partner], &[], &[]).unwrap();

        let orders = store.latest_orders("T4_BAG", Some("3005")).unwrap();
        assert_eq!(orders.len(), 1, "one row per order id in the slice");
        assert!(
            orders[0].source.starts_with("cloud"),
            "the newer partner row wins the slice, got {}",
            orders[0].source
        );
        assert_eq!(orders[0].unit_price_silver, 77);

        let local_only = store
            .latest_orders_filtered_with_cloud(None, None, 100, false)
            .unwrap();
        assert_eq!(
            local_only.len(),
            1,
            "the local capture is still in the DB and visible in Live"
        );
        assert_eq!(local_only[0].source, "offers");
    }

    /// Phase 2 / 2.1: `updated` is counted separately from `inserted` in a
    /// mixed pull (one new order, one refreshed order).
    #[test]
    fn updated_counts_are_reported_separately_from_inserted() {
        let mut store = Store::open_in_memory().expect("open");
        store
            .insert_cloud_rows(&[push_order(1, 500, "cloud:abc:offers")], &[], &[])
            .unwrap();
        let fresh = push_order(2, 600, "cloud:abc:offers");
        let refreshed = push_order(1, 900, "cloud:abc:offers");
        let pulled = store
            .insert_cloud_rows(&[fresh, refreshed], &[], &[])
            .unwrap();
        assert_eq!(pulled.orders, 1, "only order 2 was new");
        assert_eq!(pulled.orders_updated, 1, "order 1 was refreshed");
        assert_eq!(pulled.inserted(), 1);
        assert_eq!(pulled.updated(), 1);
        assert_eq!(pulled.total(), 2);
    }

    /// Phase 5.4 / E4.9: the schema-6 index recreation runs in one transaction,
    /// so a database whose `ix_observed_orders_slice` still references
    /// `observed_at` migrates to the `last_seen_at` definition and both indexes
    /// exist afterwards (no `no such index: ix_observed_orders_slice`).
    #[test]
    fn schema_6_index_recreation_is_atomic_and_leaves_both_indexes() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "albion-rust-store-schema6-{}-{}.sqlite",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = std::fs::remove_file(&path);
        // Build the schema-5 shape directly: `observed_orders` without
        // `last_seen_at`, and both indexes on `observed_at` — exactly the state
        // a partner's DB was in when the worker hit `no such index`.
        {
            let conn = Connection::open(&path).expect("create raw");
            conn.execute_batch(
                "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                 CREATE TABLE observed_orders (
                     observed_at INTEGER NOT NULL,
                     server_id INTEGER NOT NULL DEFAULT 0,
                     order_id INTEGER NOT NULL,
                     item_type_id TEXT NOT NULL,
                     item_group_type_id TEXT,
                     location_id TEXT NOT NULL,
                     quality_level INTEGER NOT NULL,
                     enchantment_level INTEGER NOT NULL,
                     unit_price_silver INTEGER NOT NULL,
                     amount INTEGER NOT NULL,
                     auction_type TEXT NOT NULL,
                     expires TEXT,
                     source TEXT NOT NULL,
                     snapshot_hash TEXT NOT NULL
                 );
                 CREATE UNIQUE INDEX ux_observed_orders_snapshot
                     ON observed_orders (server_id, snapshot_hash, order_id);
                 CREATE INDEX ix_observed_orders_order
                     ON observed_orders (server_id, item_type_id, order_id, observed_at DESC);
                 CREATE INDEX ix_observed_orders_item
                     ON observed_orders (server_id, item_type_id, location_id, observed_at DESC);
                 CREATE INDEX ix_observed_orders_slice
                     ON observed_orders (server_id, location_id, source, auction_type,
                                         quality_level, enchantment_level, item_type_id, observed_at DESC);
                 INSERT INTO observed_orders (observed_at, server_id, order_id, item_type_id,
                     location_id, quality_level, enchantment_level, unit_price_silver,
                     amount, auction_type, source, snapshot_hash)
                 VALUES (1234, 0, 1, 'T4_BAG', '3005', 0, 0, 500000, 1, 'offer', 'offers', 'h1');",
            )
            .unwrap();
        }
        let store = Store::open(&path).expect("migration must succeed");
        assert_eq!(store.schema_version(), SCHEMA_VERSION);
        for name in [
            "ix_observed_orders_item",
            "ix_observed_orders_slice",
            "ix_observed_orders_slice_rank",
        ] {
            let sql: Option<String> = store
                .conn
                .query_row(
                    "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1",
                    params![name],
                    |row| row.get(0),
                )
                .optional()
                .unwrap()
                .flatten();
            let sql = sql.unwrap_or_else(|| panic!("index {name} must exist after migration"));
            assert!(
                !sql.contains("observed_at"),
                "{name} must be recreated on last_seen_at, got {sql}"
            );
        }
        // The schema-7 push/pending index legitimately keys on `observed_at`.
        let server_time: Option<String> = store
            .conn
            .query_row(
                "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1",
                params!["ix_observed_orders_server_time"],
                |row| row.get(0),
            )
            .optional()
            .unwrap()
            .flatten();
        assert!(
            server_time
                .as_deref()
                .is_some_and(|sql| sql.contains("observed_at")),
            "the server/time index must exist after migration"
        );
        // The backfill ran: the row's freshness is its observation stamp.
        let orders = store.latest_orders("T4_BAG", None).unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].last_seen_at, 1234);
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    /// Phase 5.4 / E4.10: a database migrated by a newer build (schema version
    /// above ours) is refused clearly instead of running older SQL against it.
    #[test]
    fn a_newer_schema_version_is_refused_clearly() {
        let dir = std::env::temp_dir().join(format!(
            "albion-rust-store-schema-newer-{}-{}.sqlite",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        let _ = std::fs::remove_file(&dir);
        {
            let store = Store::open(&dir).expect("open");
            store
                .conn
                .execute_batch(&format!(
                    "UPDATE meta SET value = '{}' WHERE key = 'schema_version';",
                    SCHEMA_VERSION + 1
                ))
                .unwrap();
        }
        let error = Store::open(&dir).expect_err("a newer schema must be refused");
        match error {
            StoreError::SchemaNewer { found, expected } => {
                assert_eq!(found, SCHEMA_VERSION + 1);
                assert_eq!(expected, SCHEMA_VERSION);
            }
            other => panic!("expected SchemaNewer, got {other:?}"),
        }
        // The refusal must not have written anything: the version stays newer.
        let conn = Connection::open(&dir).expect("reopen raw");
        let stored: String = conn
            .query_row(
                "SELECT value FROM meta WHERE key = 'schema_version'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stored, (SCHEMA_VERSION + 1).to_string());
        drop(conn);
        let _ = std::fs::remove_file(&dir);
    }
}
