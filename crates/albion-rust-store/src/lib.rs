//! SQLite schema, migrations, and queries for Albion Rust.
//!
//! M3 stores observed market orders locally with a snapshot-based dedup index so
//! replaying the same capture does not duplicate floods.

use std::path::Path;

use albion_rust_albion::Observation;
use rusqlite::{Connection, OptionalExtension, params};
use serde::Serialize;
use thiserror::Error;

const SCHEMA_VERSION: i64 = 6;
/// How long a connection waits for another writer (capture vs sync vs UI)
/// before returning `SQLITE_BUSY` instead of failing immediately.
const BUSY_TIMEOUT_MS: i64 = 5000;
/// Rows inserted per transaction when pulling from the shared cloud, so a
/// first sync never holds SQLite's single writer lock for the whole download.
const CLOUD_PULL_CHUNK: usize = 2000;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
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
            let has_table: bool = self.conn.query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master
                                WHERE type = 'table' AND name = 'observed_orders')",
                [],
                |row| row.get(0),
            )?;
            if has_table {
                // `ADD COLUMN` is one statement, so a concurrent `Store::open`
                // that already added it just fails here and is ignored.
                let _ = self.conn.execute(
                    "ALTER TABLE observed_orders
                         ADD COLUMN last_seen_at INTEGER NOT NULL DEFAULT 0",
                    [],
                );
                self.conn.execute(
                    "UPDATE observed_orders SET last_seen_at = observed_at
                      WHERE last_seen_at = 0",
                    [],
                )?;
            }
            // A schema-5 index of the same name still references `observed_at`;
            // drop and recreate when that is the definition we find.
            for name in ["ix_observed_orders_item", "ix_observed_orders_slice"] {
                let stale = self
                    .conn
                    .query_row(
                        "SELECT sql FROM sqlite_master WHERE type = 'index' AND name = ?1",
                        params![name],
                        |row| row.get::<_, Option<String>>(0),
                    )
                    .optional()?
                    .flatten()
                    .is_some_and(|sql| sql.contains("observed_at"));
                if stale {
                    self.conn.execute_batch(&format!("DROP INDEX {name}"))?;
                }
            }
            self.conn.execute_batch(
                "CREATE INDEX IF NOT EXISTS ix_observed_orders_item
                     ON observed_orders (server_id, item_type_id, location_id, last_seen_at DESC);
                 CREATE INDEX IF NOT EXISTS ix_observed_orders_slice
                     ON observed_orders (server_id, location_id, source, auction_type,
                                         quality_level, enchantment_level, item_type_id, last_seen_at DESC);",
            )?;
        }
        // Only write `schema_version` when it differs: every `Store::open` (each
        // Best fetch, each sync pass) would otherwise take a write lock just to
        // upsert an unchanged value, contending with live capture.
        if self.schema_version() != SCHEMA_VERSION {
            self.conn.execute(
                "INSERT INTO meta (key, value) VALUES ('schema_version', ?1)
                 ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                params![SCHEMA_VERSION.to_string()],
            )?;
        }
        Ok(())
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
        tx.commit()?;
        Ok(inserted)
    }

    /// Latest order for each order id for `item_type_id`, optionally filtered by
    /// location, sorted by ascending unit price.
    ///
    /// Accepts both the bare item id (`T6_X`) and the enchanted form stored for
    /// captured orders (`T6_X@3`); see [`item_match_pattern`].
    ///
    /// Each `(location, side, quality, enchantment)` slice resolves to its
    /// newest snapshot by `last_seen_at` (local and cloud rows compete in the
    /// same slice, local winning ties; see [`Self::latest_orders_filtered`]). A market
    /// query returns the whole listing for that slice, so rows the newest
    /// snapshot dropped (sold/delisted) are gone — taking the per-order maximum
    /// instead kept them alive as the cheapest price forever.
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
    /// This and [`Self::latest_orders_scoped`] are the same slice resolution
    /// (see [`Self::latest_orders`]): a cloud row never supersedes a newer
    /// local row for the same slice, and freshness is `last_seen_at`.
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

    /// Cheap fingerprint of the data the desktop view reads: newest observed
    /// timestamp and row count per table.
    ///
    /// A poll can compare this against its previous value and skip the
    /// `latest_orders_*` / `price_check` / search queries when nothing changed.
    ///
    /// `Err` means the read itself failed (typically `SQLITE_BUSY` while sync
    /// holds the writer lock). Callers must treat that as "unchanged" and keep
    /// their last good fingerprint — never as `0`, which would flip the version
    /// and force a full recompute on every poll.
    pub fn data_version(&self) -> Result<i64> {
        let version = self.conn.query_row(
            "SELECT 31 * COALESCE((SELECT CAST(value AS INTEGER) FROM meta WHERE key = 'orders_revision'), 0)
                  + COALESCE((SELECT MAX(observed_at) FROM observed_orders), 0)
                  + COALESCE((SELECT MAX(last_seen_at) FROM observed_orders), 0)
                  + COALESCE((SELECT COUNT(*) FROM observed_orders), 0) * 7
                  + COALESCE((SELECT COUNT(*) FROM observed_histories), 0) * 131
                  + COALESCE((SELECT COUNT(*) FROM observed_gold), 0) * 3",
            [],
            |row| row.get(0),
        )?;
        Ok(version)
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
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CloudPulled {
    pub orders: usize,
    pub histories: usize,
    pub gold: usize,
}

impl CloudPulled {
    #[must_use]
    pub fn total(&self) -> usize {
        self.orders + self.histories + self.gold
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

    /// Insert rows pulled from the shared cloud into the local tables.
    ///
    /// Idempotent: the existing unique snapshot indexes turn a re-pull into a
    /// no-op, so a replayed pull (or a pull overlapping a push) never
    /// duplicates. `source` is namespaced `cloud:<device>` so pulled rows are
    /// distinguishable from local captures and excluded from future pushes.
    ///
    /// Returns the number of rows actually written per table.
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
                    "INSERT OR IGNORE INTO observed_orders (
                        observed_at, server_id, order_id, item_type_id, item_group_type_id,
                        location_id, quality_level, enchantment_level, unit_price_silver,
                        amount, auction_type, expires, source, snapshot_hash, last_seen_at
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?1)",
                )?;
                for order in chunk {
                    pulled.orders += statement.execute(params![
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
                }
            }
            tx.commit()?;
        }
        for chunk in histories.chunks(CLOUD_PULL_CHUNK) {
            let tx = self.conn.transaction()?;
            {
                let mut history_statement = tx.prepare(
                    "INSERT OR IGNORE INTO observed_histories (
                        observed_at, server_id, albion_id, location_id, quality_level,
                        timescale, item_amount, silver_amount, ts, snapshot_hash
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                )?;
                let mut marker_statement = tx.prepare(
                    "INSERT OR IGNORE INTO cloud_pulled_histories (
                        server_id, albion_id, location_id, quality_level, timescale, ts
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                )?;
                for history in chunk {
                    pulled.histories += history_statement.execute(params![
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
                    "INSERT OR IGNORE INTO observed_gold (observed_at, server_id, ts, price)
                     VALUES (?1, ?2, ?3, ?4)",
                )?;
                let mut marker_statement = tx.prepare(
                    "INSERT OR IGNORE INTO cloud_pulled_gold (server_id, ts) VALUES (?1, ?2)",
                )?;
                for point in chunk {
                    pulled.gold += gold_statement.execute(params![
                        point.observed_at,
                        point.server_id,
                        point.timestamp,
                        point.price,
                    ])?;
                    marker_statement.execute(params![point.server_id, point.timestamp])?;
                }
            }
            tx.commit()?;
        }
        if pulled.orders > 0 {
            self.conn.execute(
                "INSERT INTO meta (key, value) VALUES ('orders_revision', '1')
                 ON CONFLICT(key) DO UPDATE SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT)",
                [],
            )?;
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

/// Shared snapshot-slice resolution for the latest-order queries.
///
/// One "latest" slice per `(server, item, location, side, quality, enchant)`
/// — deliberately **without** `source`, so a local capture and a cloud row for
/// the same slice are the same slice and the newest `last_seen_at` wins instead
/// of an older cloud row surviving beside a newer local one. Local rows win a
/// tie (same `last_seen_at`), then the newer first capture.
///
/// `item_filter` is a SQL predicate over `observed_orders` aliased as `o`
/// (using only the named parameters it is given); it must constrain the
/// `item_type_id` so callers can pass a base id, its `@N` form, or a pattern.
fn latest_orders_query(item_filter: &str, extra_filter: &str, order_by: &str) -> String {
    format!(
        "SELECT o.order_id, o.item_type_id, o.item_group_type_id, o.location_id,
                o.quality_level, o.enchantment_level, o.unit_price_silver, o.amount,
                o.auction_type, o.expires, o.source, o.observed_at, o.last_seen_at
         FROM (
             SELECT order_id, item_type_id, item_group_type_id, location_id, quality_level,
                    enchantment_level, unit_price_silver, amount, auction_type, expires,
                    source, observed_at, last_seen_at,
                    DENSE_RANK() OVER (
                        PARTITION BY item_type_id, location_id, auction_type,
                                     quality_level, enchantment_level
                        ORDER BY last_seen_at DESC,
                                 CASE WHEN source LIKE 'cloud%' THEN 1 ELSE 0 END ASC,
                                 observed_at DESC
                    ) AS slice_rank
             FROM observed_orders
             WHERE {item_filter}
               {extra_filter}
         ) o
         WHERE o.slice_rank = 1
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
    /// same slice. The slice is resolved as a whole: when the local row is newer
    /// the cloud row is gone (never shown beside it), and vice versa.
    #[test]
    fn cloud_row_never_supersedes_a_newer_local_row() {
        let mut store = Store::open_in_memory().expect("open");
        let mut cloud = push_order(1, 5_000, "cloud:abc:offers");
        cloud.item_type_id = "T4_BAG".to_string();
        cloud.location_id = "4002".to_string();
        cloud.quality_level = 0;
        cloud.enchantment_level = 0;
        store.insert_cloud_rows(&[cloud], &[], &[]).unwrap();
        let mut local = sample(AuctionSource::Offers, "h-local");
        let Observation::MarketOrders(snapshot) = &mut local else {
            panic!("expected orders");
        };
        snapshot.orders.truncate(1);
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
                "the newer local slice replaces the older cloud one"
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

        // Now a fresher cloud observation of the same slice wins everywhere.
        let mut newer_cloud = push_order(3, 12_000, "cloud:abc:offers");
        newer_cloud.item_type_id = "T4_BAG".to_string();
        newer_cloud.location_id = "4002".to_string();
        newer_cloud.quality_level = 0;
        newer_cloud.enchantment_level = 0;
        newer_cloud.snapshot_hash = "cloud-newer".to_string();
        store.insert_cloud_rows(&[newer_cloud], &[], &[]).unwrap();
        let orders = store.latest_orders_scoped("T4_BAG", 0, 0).unwrap();
        assert_eq!(orders.len(), 1);
        assert_eq!(orders[0].source, "cloud:abc:offers");
        assert_eq!(orders[0].order_id, 3);
        assert_eq!(orders[0].last_seen_at, 12_000);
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

    /// A market snapshot lists the whole city listing for one side, so the
    /// newest snapshot replaces the previous one: offers it no longer contains
    /// (sold or delisted) must not survive as the cheapest price.
    #[test]
    fn newest_snapshot_replaces_the_previous_listing() {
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
                .map(|order| (order.order_id, order.unit_price_silver))
                .collect::<Vec<_>>(),
            vec![(2, 2_700_000), (3, 3_840_000)]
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
            2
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

    #[test]
    fn data_version_returns_err_instead_of_zero_when_the_read_fails() {
        let store = Store::open_in_memory().expect("open");
        store
            .conn
            .execute_batch("DROP TABLE observed_histories")
            .unwrap();
        assert!(
            store.data_version().is_err(),
            "a failed read must surface as Err, never as a bogus 0"
        );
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
}
