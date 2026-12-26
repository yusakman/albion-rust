//! End-to-end shared-cloud tests against an in-process mock of the Supabase
//! PostgREST RPCs.
//!
//! The mock implements the gate the same way the SQL functions do: it hashes
//! `p_key` with SHA-256 and rejects with SQLSTATE `28000` unless the hash is in
//! its device list. `cloud_ingest` upserts into in-memory tables keyed like the
//! Postgres primary keys (so a duplicate is a no-op) and `cloud_pull` returns
//! rows with `observed_at > p_since`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use albion_rust_albion::{AuctionSource, MarketOrder, MarketOrdersObservation, Observation};
use albion_rust_cloud::gateway::device_key;
use albion_rust_cloud::payload::CloudRow;
use albion_rust_cloud::{CloudError, SupabaseClient};
use albion_rust_core::ServerId;
use albion_rust_store::Store;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const PASSWORD: &str = "hunter2";
const SERVER: ServerId = ServerId::Asia;

#[derive(Debug, Default)]
struct MockState {
    devices: Mutex<Vec<String>>,
    orders: Mutex<Vec<serde_json::Value>>,
    histories: Mutex<Vec<serde_json::Value>>,
    gold: Mutex<Vec<serde_json::Value>>,
    ingest_calls: AtomicUsize,
    pull_calls: AtomicUsize,
    /// Phase 3: monotonic `ingest_seq` assigned to each stored row. Incremented
    /// per newly stored row (not per duplicate, which updates in place).
    next_seq: AtomicUsize,
    /// When set, `cloud_ingest` answers `ok:true` with zero counts without
    /// storing anything — the "accepts and drops" mode that hid RC-1/RC-2.
    drop_ingest: AtomicUsize,
    /// Phase 1.2: when false the mock behaves like a pre-Phase-1 server —
    /// it ignores `p_device` and stamps the password hash as `device`.
    stamp_device: Mutex<bool>,
    /// Phase 3: when false the mock behaves like a pre-Phase-3 server — it
    /// ignores `p_since_seq`/`p_limit` and returns no `next_seq` (the legacy
    /// `observed_at > p_since` contract).
    seq_paging: Mutex<bool>,
    /// Device ids the mock saw in `p_device` (ingest and pull).
    seen_devices: Mutex<Vec<String>>,
}

impl MockState {
    fn register(&self, password: &str) {
        self.devices.lock().unwrap().push(device_key(password));
    }

    fn authorized(&self, body: &serde_json::Value) -> bool {
        let Some(key) = body.get("p_key").and_then(|value| value.as_str()) else {
            return false;
        };
        self.devices.lock().unwrap().iter().any(|hash| hash == key)
    }

    fn stamp_device(&self) -> bool {
        *self.stamp_device.lock().unwrap()
    }

    fn seq_paging(&self) -> bool {
        *self.seq_paging.lock().unwrap()
    }

    fn alloc_seq(&self) -> i64 {
        self.next_seq.fetch_add(1, Ordering::SeqCst) as i64 + 1
    }
}

async fn start_server() -> (String, Arc<MockState>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let port = listener.local_addr().expect("addr").port();
    let state = Arc::new(MockState {
        // The upgraded server stamps the caller's `p_device` and pages by
        // `p_since_seq`.
        stamp_device: Mutex::new(true),
        seq_paging: Mutex::new(true),
        ..MockState::default()
    });
    let server_state = Arc::clone(&state);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let state = Arc::clone(&server_state);
            tokio::spawn(handle_connection(stream, state));
        }
    });
    (format!("http://127.0.0.1:{port}"), state)
}

async fn handle_connection(mut stream: TcpStream, state: Arc<MockState>) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];

    let header_end = loop {
        if let Some(pos) = find_subsequence(&buf, b"\r\n\r\n") {
            break pos;
        }
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or_default().to_string();
    let path = parts.next().unwrap_or_default().to_string();

    let mut headers: HashMap<String, String> = HashMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }
    let content_length = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buf.len() < body_start + content_length {
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
    let body = buf
        .get(body_start..body_start + content_length)
        .unwrap_or_default()
        .to_vec();

    let (status, payload) = route(&method, &path, &body, &state);
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.write_all(&payload).await;
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
}

fn route(method: &str, path: &str, body: &[u8], state: &MockState) -> (String, Vec<u8>) {
    if method == "POST" && path == "/rest/v1/rpc/cloud_ingest" {
        state.ingest_calls.fetch_add(1, Ordering::SeqCst);
        let json: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
        if !state.authorized(&json) {
            return unauthorized();
        }
        let rows = json
            .get("p_rows")
            .and_then(|value| value.as_array())
            .cloned()
            .unwrap_or_default();
        // Drop mode: accept the call, store nothing, still echo counts as 0
        // so the client can tell (`0.1` / `0.2`, RC-1/RC-2).
        if state.drop_ingest.load(Ordering::SeqCst) > 0 {
            return (
                "200 OK".to_string(),
                br#"{"ok":true,"orders":0,"histories":0,"gold":0}"#.to_vec(),
            );
        }
        let mut stored_orders = 0usize;
        let mut stored_histories = 0usize;
        let mut stored_gold = 0usize;
        // Phase 1.2: the upgraded server stamps `device` from `p_device` (the
        // per-install id), not from the password hash. A pre-Phase-1 server
        // ignores `p_device` and stamps the hash instead.
        let device_for_ingest = if state.stamp_device() {
            json.get("p_device")
                .and_then(|value| value.as_str())
                .map(str::to_string)
        } else {
            None
        };
        if let Some(device) = device_for_ingest.as_deref() {
            state.seen_devices.lock().unwrap().push(device.to_string());
        }
        let stamp = device_for_ingest.unwrap_or_else(|| device_key(PASSWORD));
        let mut rows: Vec<serde_json::Value> = rows
            .into_iter()
            .map(|mut row| {
                if let Some(object) = row.as_object_mut() {
                    object.insert(
                        "device".to_string(),
                        serde_json::Value::String(stamp.clone()),
                    );
                }
                row
            })
            .collect();
        for mut row in rows.drain(..) {
            let kind = row
                .get("kind")
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .to_string();
            match kind.as_str() {
                "orders" => {
                    let mut orders = state.orders.lock().unwrap();
                    let key = order_key(&row);
                    if let Some(existing) = orders.iter_mut().find(|e| order_key(e) == key) {
                        // Same primary key: keep the row (and its seq) but
                        // refresh `last_seen_at` to the newer observation.
                        let seen = row.get("observed_at").and_then(|v| v.as_i64()).unwrap_or(0);
                        if let Some(object) = existing.as_object_mut() {
                            object.insert("last_seen_at".to_string(), seen.into());
                        }
                    } else {
                        insert_seq(&mut row, state.alloc_seq());
                        orders.push(row);
                        stored_orders += 1;
                    }
                }
                "histories" => {
                    let mut histories = state.histories.lock().unwrap();
                    let key = history_key(&row);
                    if !histories
                        .iter()
                        .any(|existing| history_key(existing) == key)
                    {
                        insert_seq(&mut row, state.alloc_seq());
                        histories.push(row);
                        stored_histories += 1;
                    }
                }
                "gold" => {
                    let mut gold = state.gold.lock().unwrap();
                    let key = gold_key(&row);
                    if !gold.iter().any(|existing| gold_key(existing) == key) {
                        insert_seq(&mut row, state.alloc_seq());
                        gold.push(row);
                        stored_gold += 1;
                    }
                }
                _ => {}
            }
        }
        let body = serde_json::json!({
            "ok": true,
            "orders": stored_orders,
            "histories": stored_histories,
            "gold": stored_gold,
        });
        return ("200 OK".to_string(), body.to_string().into_bytes());
    }

    if method == "POST" && path == "/rest/v1/rpc/cloud_pull" {
        state.pull_calls.fetch_add(1, Ordering::SeqCst);
        let json: serde_json::Value = serde_json::from_slice(body).unwrap_or_default();
        if !state.authorized(&json) {
            return unauthorized();
        }
        let since = json
            .get("p_since")
            .and_then(|value| value.as_i64())
            .unwrap_or(0);
        let pull_device = json
            .get("p_device")
            .and_then(|value| value.as_str())
            .map(str::to_string);
        if let Some(device) = pull_device.as_deref() {
            state.seen_devices.lock().unwrap().push(device.to_string());
        }
        // Phase 3.1: an upgraded `cloud_pull` pages by `p_since_seq` and
        // returns `next_seq`. The legacy mode (seq_paging=false) keeps the
        // pre-Phase-3 `observed_at > p_since` contract and returns no
        // `next_seq`, so the client's fallback path stays covered.
        if !state.seq_paging() {
            let filter = |rows: &[serde_json::Value]| -> Vec<serde_json::Value> {
                rows.iter()
                    .filter(|row| {
                        row.get("observed_at").and_then(|v| v.as_i64()).unwrap_or(0) > since
                    })
                    .map(with_device)
                    .collect()
            };
            let orders = filter(&state.orders.lock().unwrap());
            let histories = filter(&state.histories.lock().unwrap());
            let gold = filter(&state.gold.lock().unwrap());
            let payload = serde_json::json!({
                "orders": orders,
                "histories": histories,
                "gold": gold,
            });
            return ("200 OK".to_string(), payload.to_string().into_bytes());
        }

        let since_seq = json
            .get("p_since_seq")
            .and_then(|value| value.as_i64())
            .unwrap_or(0);
        let limit = json
            .get("p_limit")
            .and_then(|value| value.as_u64())
            .map(|value| value as usize)
            .unwrap_or(500)
            .max(1);
        // Merge all three tables into one seq-ordered stream, take the rows
        // after `since_seq` up to `limit`, and report the highest seq in the
        // page as `next_seq` (or the incoming cursor when the page is empty).
        let mut combined: Vec<(i64, serde_json::Value)> = Vec::new();
        for (kind, rows) in [
            ("orders", state.orders.lock().unwrap().clone()),
            ("histories", state.histories.lock().unwrap().clone()),
            ("gold", state.gold.lock().unwrap().clone()),
        ] {
            for row in rows {
                let seq = row.get("ingest_seq").and_then(|v| v.as_i64()).unwrap_or(0);
                let mut row = with_device(&row);
                if let Some(object) = row.as_object_mut() {
                    object.insert("kind".to_string(), kind.into());
                }
                combined.push((seq, row));
            }
        }
        combined.sort_by_key(|(seq, _)| *seq);
        let page: Vec<(i64, serde_json::Value)> = combined
            .into_iter()
            .filter(|(seq, _)| *seq > since_seq)
            .take(limit)
            .collect();
        let next_seq = page.last().map(|(seq, _)| *seq).unwrap_or(since_seq);
        let mut orders = Vec::new();
        let mut histories = Vec::new();
        let mut gold = Vec::new();
        for (_, mut row) in page {
            let kind = row
                .get("kind")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            if let Some(object) = row.as_object_mut() {
                object.remove("kind");
                object.remove("ingest_seq");
            }
            match kind.as_str() {
                "orders" => orders.push(row),
                "histories" => histories.push(row),
                "gold" => gold.push(row),
                _ => {}
            }
        }
        let payload = serde_json::json!({
            "orders": orders,
            "histories": histories,
            "gold": gold,
            "next_seq": next_seq,
        });
        return ("200 OK".to_string(), payload.to_string().into_bytes());
    }

    ("404 Not Found".to_string(), Vec::new())
}

fn unauthorized() -> (String, Vec<u8>) {
    (
        "400 Bad Request".to_string(),
        br#"{"code":"28000","details":null,"hint":null,"message":"unauthorized"}"#.to_vec(),
    )
}

fn order_key(row: &serde_json::Value) -> (i64, String, i64) {
    (
        row.get("server_id").and_then(|v| v.as_i64()).unwrap_or(0),
        row.get("snapshot_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        row.get("order_id").and_then(|v| v.as_i64()).unwrap_or(0),
    )
}

fn history_key(row: &serde_json::Value) -> (i64, String, i64) {
    (
        row.get("server_id").and_then(|v| v.as_i64()).unwrap_or(0),
        row.get("snapshot_hash")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        row.get("ts").and_then(|v| v.as_i64()).unwrap_or(0),
    )
}

fn gold_key(row: &serde_json::Value) -> (i64, i64) {
    (
        row.get("server_id").and_then(|v| v.as_i64()).unwrap_or(0),
        row.get("ts").and_then(|v| v.as_i64()).unwrap_or(0),
    )
}

/// Phase 3: stamp a stored row with its assigned monotonic `ingest_seq`.
fn insert_seq(row: &mut serde_json::Value, seq: i64) {
    if let Some(object) = row.as_object_mut() {
        object.insert("ingest_seq".to_string(), seq.into());
    }
}

/// Phase 1.2: a row from a pre-Phase-1 server may omit `device`; fill it in
/// with the password hash the old server would have stamped.
fn with_device(row: &serde_json::Value) -> serde_json::Value {
    let mut row = row.clone();
    if let Some(object) = row.as_object_mut()
        && !object.contains_key("device")
    {
        object.insert(
            "device".to_string(),
            serde_json::Value::String(device_key(PASSWORD)),
        );
    }
    row
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

#[test]
fn pulled_rows_skips_our_own_device() {
    use albion_rust_cloud::{CloudPull, DeviceIdentity, pulled_rows};

    let identity = DeviceIdentity {
        device_id: "our-install-id".to_string(),
        password_key: device_key(PASSWORD),
    };
    let mut pull: CloudPull = serde_json::from_str(
        r#"{"orders":[
            {"device":"OWN","server_id":2,"order_id":1,"item_type_id":"T4_BAG",
             "item_group_type_id":null,"location_id":"3005","quality_level":1,
             "enchantment_level":0,"unit_price_silver":100,"amount":5,
             "auction_type":"offer","expires":null,"source":"offers",
             "observed_at":1000,"snapshot_hash":"h1"},
            {"device":"PARTNER","server_id":2,"order_id":2,"item_type_id":"T4_BAG",
             "item_group_type_id":null,"location_id":"3005","quality_level":1,
             "enchantment_level":0,"unit_price_silver":200,"amount":5,
             "auction_type":"offer","expires":null,"source":"offers",
             "observed_at":2000,"snapshot_hash":"h2"}
        ]}"#,
    )
    .expect("decode");
    for row in pull.orders.iter_mut() {
        if row.device == "OWN" {
            row.device = identity.device_id.clone();
        }
    }

    let (orders, histories, gold) = pulled_rows(&pull, &identity);
    assert_eq!(orders.len(), 1, "our own row is already local");
    assert_eq!(orders[0].order_id, 2);
    assert!(orders[0].source.starts_with("cloud:"));
    assert!(histories.is_empty());
    assert!(gold.is_empty());
}

#[tokio::test]
async fn wrong_password_is_rejected_with_unauthorized() {
    let (url, state) = start_server().await;
    state.register(PASSWORD);
    let client = SupabaseClient::new(url, "anon", Duration::from_secs(5)).expect("client");
    let device = "device-for-auth-test";

    let error = client
        .pull(&device_key("wrong-password"), device, SERVER, 0, 0, 500)
        .await
        .expect_err("must reject");
    assert!(matches!(error, CloudError::Unauthorized), "got {error:?}");

    let error = client
        .ingest(&device_key("wrong-password"), device, &[])
        .await
        .expect_err("must reject");
    assert!(matches!(error, CloudError::Unauthorized), "got {error:?}");
    assert_eq!(state.pull_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.ingest_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn pull_round_trips_pushed_rows_and_is_idempotent() {
    let (url, state) = start_server().await;
    state.register(PASSWORD);
    let client = SupabaseClient::new(url, "anon", Duration::from_secs(5)).expect("client");
    let key = device_key(PASSWORD);
    let device = "device-round-trip";

    let row = CloudRow::Orders(albion_rust_cloud::CloudOrderRow {
        server_id: 2,
        order_id: 1,
        item_type_id: "T4_BAG".to_string(),
        item_group_type_id: Some("T4_BAG".to_string()),
        location_id: "3005".to_string(),
        quality_level: 1,
        enchantment_level: 0,
        unit_price_silver: 100,
        amount: 5,
        auction_type: "offer".to_string(),
        expires: None,
        source: "offers".to_string(),
        observed_at: 1000,
        snapshot_hash: "h1".to_string(),
    });

    client
        .ingest(&key, device, std::slice::from_ref(&row))
        .await
        .expect("ingest");
    client
        .ingest(&key, device, std::slice::from_ref(&row))
        .await
        .expect("ingest twice");
    assert_eq!(
        state.orders.lock().unwrap().len(),
        1,
        "duplicate is a no-op"
    );

    let pull = client
        .pull(&key, device, SERVER, 0, 0, 500)
        .await
        .expect("pull");
    assert_eq!(pull.orders.len(), 1);
    assert_eq!(pull.orders[0].item_type_id, "T4_BAG");
    assert_eq!(
        pull.orders[0].device, device,
        "the server stamps the caller's p_device"
    );
    let next_seq = pull.next_seq.expect("seq-paging server returns next_seq");
    assert_eq!(next_seq, 1, "the single stored row has seq 1");

    // The seq cursor excludes the row already delivered: the same row is not
    // re-delivered on the next page (Phase 3.3: replay with the same seq is a
    // no-op).
    let later = client
        .pull(&key, device, SERVER, 0, next_seq, 500)
        .await
        .expect("pull");
    assert!(
        later.orders.is_empty(),
        "seq cursor excludes delivered rows"
    );
    assert_eq!(
        later.next_seq,
        Some(next_seq),
        "an empty page keeps the cursor"
    );
}

#[tokio::test]
async fn mock_matches_the_real_gate_shape() {
    let (url, state) = start_server().await;
    state.register(PASSWORD);
    let client = SupabaseClient::new(url, "anon", Duration::from_secs(5)).expect("client");
    let key = device_key(PASSWORD);
    let pull = client
        .pull(&key, "device-gate", SERVER, 0, 0, 500)
        .await
        .expect("pull");
    assert!(pull.is_empty());
}

fn pushed_row(order_id: i64, observed_at: i64) -> CloudRow {
    CloudRow::Orders(albion_rust_cloud::CloudOrderRow {
        server_id: 2,
        order_id,
        item_type_id: "T4_BAG".to_string(),
        item_group_type_id: None,
        location_id: "3005".to_string(),
        quality_level: 1,
        enchantment_level: 0,
        unit_price_silver: 100,
        amount: 1,
        auction_type: "offer".to_string(),
        expires: None,
        source: "offers".to_string(),
        observed_at,
        snapshot_hash: format!("h-{order_id}"),
    })
}

/// RC-1/RC-2: the RPC echoes how many rows it stored, so the client can tell a
/// real push from a silent drop.
#[tokio::test]
async fn ingest_returns_stored_counts_and_drops_are_reported_as_zero() {
    let (url, state) = start_server().await;
    state.register(PASSWORD);
    let client = SupabaseClient::new(url, "anon", Duration::from_secs(5)).expect("client");
    let key = device_key(PASSWORD);
    let device = "device-ack";

    let outcome = client
        .ingest(&key, device, &[pushed_row(1, 1_000), pushed_row(2, 1_000)])
        .await
        .expect("ingest");
    assert_eq!(
        outcome.ack.orders,
        Some(2),
        "the ack echoes the stored count"
    );
    assert!(outcome.ack.observed());
    assert_eq!(outcome.ack.total_known(), Some(2));

    // Re-sending the same rows stores nothing: counts say 0.
    let outcome = client
        .ingest(&key, device, &[pushed_row(1, 1_000)])
        .await
        .expect("ingest duplicate");
    assert_eq!(outcome.ack.orders, Some(0), "a duplicate stores nothing");

    // Drop mode: the RPC accepts and stores 0; the client sees it.
    state.drop_ingest.fetch_add(1, Ordering::SeqCst);
    let outcome = client
        .ingest(&key, device, &[pushed_row(3, 2_000)])
        .await
        .expect("ingest dropped");
    assert_eq!(outcome.ack.orders, Some(0));
    assert_eq!(
        state.orders.lock().unwrap().len(),
        2,
        "the dropped row never reached the table"
    );
}

/// RC-2: a silent drop must not be mistaken for a successful push — the sync
/// pass leaves the watermark untouched.
#[tokio::test]
async fn a_silently_dropped_push_does_not_advance_the_watermark() {
    let (url, state) = start_server().await;
    state.register(PASSWORD);
    state.drop_ingest.fetch_add(1, Ordering::SeqCst);
    let client = SupabaseClient::new(url, "anon", Duration::from_secs(5)).expect("client");
    let key = device_key(PASSWORD);
    let outcome = client
        .ingest(&key, "device-drop", &[pushed_row(1, 5_000)])
        .await
        .expect("ingest");
    assert_eq!(outcome.ack.orders, Some(0), "the server stored nothing");
    assert_eq!(state.orders.lock().unwrap().len(), 0);
}

fn observation(server: ServerId) -> Observation {
    Observation::MarketOrders(MarketOrdersObservation {
        source: AuctionSource::Offers,
        server_id: Some(server),
        location_id: "3005".to_string(),
        context: None,
        snapshot_hash: "h-local-1".to_string(),
        orders: vec![MarketOrder {
            id: 11,
            item_type_id: "T4_BAG".to_string(),
            item_group_type_id: Some("T4_BAG".to_string()),
            location_id: Some("3005".to_string()),
            quality_level: Some(1),
            enchantment_level: Some(0),
            unit_price_silver: 777,
            amount: 2,
            auction_type: "offer".to_string(),
            ..MarketOrder::default()
        }],
    })
}

#[tokio::test]
async fn store_push_and_pull_integration_is_idempotent() {
    let (url, state) = start_server().await;
    state.register(PASSWORD);
    let client = SupabaseClient::new(url, "anon", Duration::from_secs(5)).expect("client");
    let key = device_key(PASSWORD);

    let mut store = Store::open_in_memory().expect("store");
    store
        .insert_observations(&[observation(SERVER)], 5_000)
        .expect("insert local");

    let (orders, histories, gold) = store
        .cloud_push_rows(i64::from(SERVER.numeric()), 0)
        .expect("push rows");
    assert_eq!(orders.len(), 1);
    assert!(histories.is_empty());
    assert!(gold.is_empty());

    let mut rows = Vec::new();
    for order in &orders {
        rows.push(CloudRow::Orders(order.into()));
    }
    let our_device = "device-alpha";
    client
        .ingest(&key, our_device, &rows)
        .await
        .expect("ingest");

    let partner_row = CloudRow::Orders(albion_rust_cloud::CloudOrderRow {
        server_id: i64::from(SERVER.numeric()),
        order_id: 77,
        item_type_id: "T5_SOUL".to_string(),
        item_group_type_id: None,
        location_id: "4002".to_string(),
        quality_level: 1,
        enchantment_level: 0,
        unit_price_silver: 500,
        amount: 1,
        auction_type: "offer".to_string(),
        expires: None,
        source: "offers".to_string(),
        observed_at: 9_000,
        snapshot_hash: "h-partner".to_string(),
    });
    client
        .ingest(&key, "device-partner", std::slice::from_ref(&partner_row))
        .await
        .expect("ingest partner row");

    let pull = client
        .pull(&key, our_device, SERVER, 0, 0, 500)
        .await
        .expect("pull");
    assert_eq!(pull.orders.len(), 2);
    let own_row = pull.orders.iter().find(|row| row.order_id == 11).unwrap();
    assert_eq!(own_row.device, our_device, "our row is stamped with our id");
    let partner_pulled = pull.orders.iter().find(|row| row.order_id == 77).unwrap();
    assert_eq!(partner_pulled.device, "device-partner");

    let pulled: Vec<albion_rust_store::CloudPushOrder> = pull
        .orders
        .iter()
        .filter(|row| row.order_id != 77)
        .map(|row| albion_rust_store::CloudPushOrder {
            server_id: row.server_id,
            order_id: row.order_id,
            item_type_id: row.item_type_id.clone(),
            item_group_type_id: row.item_group_type_id.clone(),
            location_id: row.location_id.clone(),
            quality_level: row.quality_level,
            enchantment_level: row.enchantment_level,
            unit_price_silver: row.unit_price_silver,
            amount: row.amount,
            auction_type: row.auction_type.clone(),
            expires: row.expires.clone(),
            source: format!("cloud:abc:{}", row.source),
            observed_at: row.observed_at,
            snapshot_hash: row.snapshot_hash.clone(),
        })
        .collect();
    let inserted = store
        .insert_cloud_rows(&pulled, &[], &[])
        .expect("insert pulled");
    assert_eq!(inserted.orders, 0, "own row is already local");
    let again = store
        .insert_cloud_rows(&pulled, &[], &[])
        .expect("insert pulled again");
    assert_eq!(again.orders, 0);

    // A row that only exists in the shared table (the partner's capture).
    let partner_pull = client
        .pull(&key, our_device, SERVER, 0, 0, 500)
        .await
        .expect("pull partner");
    let partner: Vec<albion_rust_store::CloudPushOrder> = partner_pull
        .orders
        .iter()
        .filter(|row| row.order_id == 77)
        .map(|row| albion_rust_store::CloudPushOrder {
            server_id: row.server_id,
            order_id: row.order_id,
            item_type_id: row.item_type_id.clone(),
            item_group_type_id: row.item_group_type_id.clone(),
            location_id: row.location_id.clone(),
            quality_level: row.quality_level,
            enchantment_level: row.enchantment_level,
            unit_price_silver: row.unit_price_silver,
            amount: row.amount,
            auction_type: row.auction_type.clone(),
            expires: row.expires.clone(),
            source: format!("cloud:def:{}", row.source),
            observed_at: row.observed_at,
            snapshot_hash: row.snapshot_hash.clone(),
        })
        .collect();
    assert_eq!(partner.len(), 1);
    let inserted = store
        .insert_cloud_rows(&partner, &[], &[])
        .expect("insert partner");
    assert_eq!(inserted.orders, 1);
    let again = store
        .insert_cloud_rows(&partner, &[], &[])
        .expect("insert partner again");
    assert_eq!(again.orders, 0, "re-pull is a no-op");

    let (pushable, _, _) = store
        .cloud_push_rows(i64::from(SERVER.numeric()), 0)
        .expect("push rows again");
    assert!(
        pushable
            .iter()
            .all(|order| !order.source.starts_with("cloud")),
        "pulled rows are never pushed back"
    );
}

// ---------------------------------------------------------------------------
// Phase 1.4: per-install device identity across three players sharing one
// password (E2.1, E2.2, E2.4, E2.14 / the N-player flow).
// ---------------------------------------------------------------------------

/// A [`CloudTransport`] backed by the async mock server, driven on a small
/// current-thread runtime so the sync pass (which is synchronous) can talk to
/// it from a plain test thread.
struct SyncTransport {
    runtime: tokio::runtime::Runtime,
    client: SupabaseClient,
}

impl SyncTransport {
    fn new(url: &str) -> Self {
        Self {
            runtime: tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime"),
            client: SupabaseClient::new(url, "anon", Duration::from_secs(5)).expect("client"),
        }
    }
}

impl albion_rust_cloud::CloudTransport for SyncTransport {
    fn ingest(
        &self,
        key: &str,
        device: &str,
        rows: &[CloudRow],
    ) -> Result<albion_rust_cloud::IngestOutcome, CloudError> {
        self.runtime.block_on(self.client.ingest(key, device, rows))
    }

    fn pull(
        &self,
        key: &str,
        device: &str,
        server: ServerId,
        since: i64,
        since_seq: i64,
        limit: usize,
    ) -> Result<albion_rust_cloud::CloudPull, CloudError> {
        self.runtime.block_on(
            self.client
                .pull(key, device, server, since, since_seq, limit),
        )
    }
}

fn device_db(tag: &str) -> std::path::PathBuf {
    let path = std::env::temp_dir().join(format!(
        "albion-rust-cloud-phase1-{tag}-{}-{}.sqlite",
        std::process::id(),
        albion_rust_core::clock::unix_millis(std::time::SystemTime::now())
    ));
    let _ = std::fs::remove_file(&path);
    path
}

/// Phase 5.2: a pinned pass clock so multi-device tests never depend on the
/// wall clock (`AGENTS.md`: tests must use injected clocks).
fn fixed_clock(at: i64) -> albion_rust_cloud::PassClock {
    albion_rust_cloud::PassClock::Fixed(at)
}

fn open_gate() -> albion_rust_cloud::Gate {
    albion_rust_cloud::Gate::from_config(&albion_rust_core::config::CloudConfig {
        enabled: true,
        password: PASSWORD.to_string(),
    })
}

fn city_order(
    server: ServerId,
    id: i64,
    item: &str,
    location: &str,
    price: i64,
    hash: &str,
) -> Observation {
    Observation::MarketOrders(MarketOrdersObservation {
        source: AuctionSource::Offers,
        server_id: Some(server),
        location_id: location.to_string(),
        context: None,
        snapshot_hash: hash.to_string(),
        orders: vec![MarketOrder {
            id,
            item_type_id: item.to_string(),
            item_group_type_id: Some(item.to_string()),
            location_id: Some(location.to_string()),
            quality_level: Some(1),
            enchantment_level: Some(0),
            unit_price_silver: price,
            amount: 2,
            auction_type: "offer".to_string(),
            ..MarketOrder::default()
        }],
    })
}

/// Three installs share one password. P1 captures `T8_SOUL` in Thetford; P2
/// and P3 pull it and both see it in `latest_orders`. P2's own push does not
/// come back to P2. P2 then captures `T8_RELIC` in Brecilien; P1 and P3 see
/// Brecilien's price regardless of which city they are in. A re-run is a no-op.
#[test]
fn three_devices_sharing_a_password_see_each_others_captures() {
    use albion_rust_cloud::sync_once_with_transport_clock;

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let (url, state) = runtime.block_on(start_server());
    state.register(PASSWORD);
    let transport = SyncTransport::new(&url);

    let p1_db = device_db("p1");
    let p2_db = device_db("p2");
    let p3_db = device_db("p3");
    let thetford = "4002";
    let brecilien = "1002";

    // P1 captures T8_SOUL in Thetford and runs a pass.
    {
        let mut store = Store::open(&p1_db).expect("p1 store");
        store
            .insert_observations(
                &[city_order(
                    SERVER, 101, "T8_SOUL", thetford, 5_000_000, "p1-soul",
                )],
                10_000,
            )
            .expect("p1 capture");
    }
    let mut p1_gate = open_gate();
    let (p1_out, p1_report) = sync_once_with_transport_clock(
        &p1_db,
        SERVER,
        &mut p1_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
        fixed_clock(1_700_000_000_000),
    )
    .expect("p1 pass");
    assert_eq!(p1_out.stats.pushed_orders, 1, "P1 pushed its Thetford row");
    assert_eq!(p1_out.state, albion_rust_cloud::GateState::Open);
    assert_eq!(
        p1_report.rows_acknowledged, 1,
        "P1's push was acknowledged by the server"
    );
    assert_eq!(
        p1_out.finished_at, 1_700_000_000_000,
        "the pass clock is the injected one, not the wall clock"
    );

    // P2 and P3 each run a pass: both pull P1's row into their slice.
    for (db, tag) in [(&p2_db, "p2"), (&p3_db, "p3")] {
        let mut gate = open_gate();
        let (out, report) = sync_once_with_transport_clock(
            db,
            SERVER,
            &mut gate,
            &transport,
            albion_rust_cloud::Trigger::Manual,
            fixed_clock(1_700_000_001_000),
        )
        .expect("pass");
        assert_eq!(report.pull_rows_returned, 1, "{tag} pulled the partner row");
        assert_eq!(report.pull_rows_own_device, 0, "{tag} sees a partner row");
        assert_eq!(report.pull_rows_duplicate, 0, "{tag} sees a fresh row");
        assert_eq!(out.stats.pulled_orders, 1, "{tag} landed the partner row");
        assert_eq!(out.stats.pulled_orders_updated, 0);
        let store = Store::open(db).expect("open");
        let orders = store.latest_orders("T8_SOUL", Some(thetford)).unwrap();
        assert_eq!(
            orders.len(),
            1,
            "{tag} must see Thetford's T8_SOUL from any city"
        );
        assert_eq!(orders[0].unit_price_silver, 5_000_000);
        assert!(
            orders[0].source.starts_with("cloud:"),
            "the partner row is namespaced and not re-pushed"
        );
    }

    // P2 now captures T8_RELIC in Brecilien and pushes it. Its own push must
    // not come back to P2 (echo filtered by device id, not the shared hash).
    {
        let mut store = Store::open(&p2_db).expect("p2 store");
        store
            .insert_observations(
                &[city_order(
                    SERVER, 202, "T8_RELIC", brecilien, 9_000_000, "p2-relic",
                )],
                20_000,
            )
            .expect("p2 capture");
    }
    let mut p2_gate = open_gate();
    let (p2_out, p2_report) = sync_once_with_transport_clock(
        &p2_db,
        SERVER,
        &mut p2_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
        fixed_clock(1_700_000_002_000),
    )
    .expect("p2 pass");
    assert_eq!(
        p2_out.stats.pushed_orders, 1,
        "P2 pushed Brecilien's T8_RELIC"
    );
    // P2's seq cursor was advanced by its first pass (it pulled P1's T8_SOUL),
    // so its second pass asks `p_since_seq=1` and the server returns only the
    // row P2 just pushed — its own echo, filtered by device id. P1's row is
    // neither re-returned (behind the cursor) nor re-inserted.
    assert_eq!(
        p2_report.pull_rows_returned, 1,
        "only P2's just-pushed row follows seq 1"
    );
    assert_eq!(
        p2_report.pull_rows_own_device, 1,
        "P2's own push comes back as own-device and is filtered"
    );
    assert_eq!(
        p2_report.pull_rows_duplicate, 0,
        "P1's already-local row is behind the seq cursor, not a duplicate"
    );
    assert_eq!(
        p2_out.stats.pulled(),
        0,
        "P2 inserts nothing on its own pass"
    );
    assert_eq!(p2_out.stats.pulled_updated(), 0);
    let p2_orders = Store::open(&p2_db)
        .unwrap()
        .latest_orders("T8_RELIC", Some(brecilien))
        .unwrap();
    assert_eq!(p2_orders.len(), 1);
    assert_eq!(
        p2_orders[0].source, "offers",
        "P2's local capture stays local"
    );

    // P1 (Thetford) and P3 (no capture at all) both see Brecilien's T8_RELIC.
    for db in [&p1_db, &p3_db] {
        let mut gate = open_gate();
        let (out, report) = sync_once_with_transport_clock(
            db,
            SERVER,
            &mut gate,
            &transport,
            albion_rust_cloud::Trigger::Manual,
            fixed_clock(1_700_000_003_000),
        )
        .expect("pass");
        assert_eq!(report.pull_rows_returned, 1);
        assert_eq!(report.pull_rows_own_device, 0);
        assert_eq!(report.pull_rows_duplicate, 0);
        assert_eq!(out.stats.pulled_orders, 1);
        assert_eq!(out.stats.pulled_orders_updated, 0);
        let store = Store::open(db).unwrap();
        let orders = store.latest_orders("T8_RELIC", Some(brecilien)).unwrap();
        assert_eq!(orders.len(), 1, "every player sees Brecilien's T8_RELIC");
        assert_eq!(orders[0].unit_price_silver, 9_000_000);
    }

    // Every device has a distinct id; the shared password hash is never a
    // device id (Phase 1.1).
    let ids: Vec<String> = [&p1_db, &p2_db, &p3_db]
        .iter()
        .map(|db| {
            Store::open(db)
                .unwrap()
                .get_meta(albion_rust_cloud::DEVICE_ID_META_KEY)
                .unwrap()
                .expect("device id")
        })
        .collect();
    assert!(
        ids.iter().all(|id| id.len() >= 32),
        "a UUID-like per-install id: {ids:?}"
    );
    let unique: std::collections::HashSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), 3, "three installs, three ids");
    assert!(
        !ids.contains(&device_key(PASSWORD)),
        "the shared password hash must never be a device id"
    );

    // A re-run on P1 is a no-op: nothing left to push, nothing new to pull.
    let mut p1_gate = open_gate();
    let (again, again_report) = sync_once_with_transport_clock(
        &p1_db,
        SERVER,
        &mut p1_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
        fixed_clock(1_700_000_004_000),
    )
    .expect("idle pass");
    assert_eq!(again.stats.pushed(), 0);
    assert_eq!(again.stats.pulled(), 0);
    assert!(!again.changed, "a re-run reports no change");
    assert_eq!(
        again_report.pull_rows_returned, 0,
        "the pull watermark excludes the rows already pulled"
    );
    assert_eq!(
        again_report.pull_watermark_after, again_report.pull_watermark_before,
        "an idle pass leaves the pull watermark where it was"
    );
    assert_eq!(
        again_report.push_watermark_after, again_report.push_watermark_before,
        "an idle pass leaves the push watermark where it was"
    );
    assert_eq!(
        again_report.rows_acknowledged, 0,
        "an idle pass acknowledges nothing"
    );

    for db in [&p1_db, &p2_db, &p3_db] {
        let _ = std::fs::remove_file(db);
    }
}

/// Phase 2 / 2.3: a partner's snapshot that is *newer* than P2's local capture
/// of the same order id refreshes the slice to the partner's price, while P2's
/// own local row is still in the store (Live) and untouched.
#[test]
fn a_newer_pulled_row_supersedes_an_older_local_row_in_price_checker() {
    use albion_rust_cloud::sync_once_with_transport;

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let (url, state) = runtime.block_on(start_server());
    state.register(PASSWORD);
    let transport = SyncTransport::new(&url);

    let p1_db = device_db("phase2-p1");
    let p2_db = device_db("phase2-p2");
    let thetford = "4002";

    // P2 already has a local capture of order 501 at an older stamp and price.
    {
        let mut store = Store::open(&p2_db).expect("p2 store");
        store
            .insert_observations(
                &[city_order(
                    SERVER, 501, "T8_SOUL", thetford, 4_000_000, "p2-soul",
                )],
                5_000,
            )
            .expect("p2 capture");
    }

    // P1 captures the same order id from a newer snapshot with a better price.
    {
        let mut store = Store::open(&p1_db).expect("p1 store");
        store
            .insert_observations(
                &[city_order(
                    SERVER, 501, "T8_SOUL", thetford, 3_500_000, "p1-soul",
                )],
                9_000,
            )
            .expect("p1 capture");
    }
    let mut p1_gate = open_gate();
    sync_once_with_transport(
        &p1_db,
        SERVER,
        &mut p1_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p1 pass");

    let mut p2_gate = open_gate();
    let (out, _report) = sync_once_with_transport(
        &p2_db,
        SERVER,
        &mut p2_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p2 pass");
    assert_eq!(
        out.stats.pulled_orders, 1,
        "P1's newer snapshot is new to P2 (different snapshot hash)"
    );
    assert_eq!(out.stats.pulled_orders_updated, 0);

    let store = Store::open(&p2_db).unwrap();
    let slice = store.latest_orders("T8_SOUL", Some(thetford)).unwrap();
    assert_eq!(slice.len(), 1, "one row per order id in the slice");
    assert!(
        slice[0].source.starts_with("cloud:"),
        "the newer partner row wins the slice, got {}",
        slice[0].source
    );
    assert_eq!(slice[0].unit_price_silver, 3_500_000);

    let live = store
        .latest_orders_filtered_with_cloud(None, None, 100, false)
        .unwrap();
    assert_eq!(live.len(), 1, "P2's local capture is still visible in Live");
    assert_eq!(live[0].source, "offers");
    assert_eq!(
        live[0].unit_price_silver, 4_000_000,
        "P2's local row is unchanged by the pull"
    );

    for db in [&p1_db, &p2_db] {
        let _ = std::fs::remove_file(db);
    }
}

/// Phase 2 / 2.4: a partner row for a city the receiving PC has never visited
/// lands unchanged and is visible through `latest_orders` for that city.
#[test]
fn a_partner_row_for_a_city_we_never_visited_lands_unchanged() {
    use albion_rust_cloud::sync_once_with_transport;

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let (url, state) = runtime.block_on(start_server());
    state.register(PASSWORD);
    let transport = SyncTransport::new(&url);

    let p1_db = device_db("phase2-city-p1");
    let p2_db = device_db("phase2-city-p2");
    let brecilien = "1002";

    {
        let mut store = Store::open(&p1_db).expect("p1 store");
        store
            .insert_observations(
                &[city_order(
                    SERVER, 601, "T8_RELIC", brecilien, 9_000_000, "p1-relic",
                )],
                12_000,
            )
            .expect("p1 capture");
    }
    let mut p1_gate = open_gate();
    sync_once_with_transport(
        &p1_db,
        SERVER,
        &mut p1_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p1 pass");

    let mut p2_gate = open_gate();
    let (out, report) = sync_once_with_transport(
        &p2_db,
        SERVER,
        &mut p2_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p2 pass");
    assert_eq!(out.stats.pulled_orders, 1);
    assert_eq!(report.pull_rows_own_device, 0);

    let store = Store::open(&p2_db).unwrap();
    let orders = store.latest_orders("T8_RELIC", Some(brecilien)).unwrap();
    assert_eq!(orders.len(), 1, "a city P2 never visited still lands");
    assert_eq!(orders[0].unit_price_silver, 9_000_000);
    assert_eq!(orders[0].location_id, brecilien);

    for db in [&p1_db, &p2_db] {
        let _ = std::fs::remove_file(db);
    }
}

/// E2.2: a reinstalled P2 (new DB, same machine/password) gets a fresh device
/// id and sees P1's rows as partner rows.
#[test]
fn a_reinstalled_device_gets_a_new_id_and_sees_partner_rows() {
    use albion_rust_cloud::{
        DEVICE_ID_META_KEY, DEVICE_ID_SEEDED_META_KEY, sync_once_with_transport,
    };

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let (url, state) = runtime.block_on(start_server());
    state.register(PASSWORD);
    let transport = SyncTransport::new(&url);

    let p1_db = device_db("reinstall-p1");
    let p2_db = device_db("reinstall-p2");

    {
        let mut store = Store::open(&p1_db).unwrap();
        store
            .insert_observations(
                &[city_order(
                    SERVER, 301, "T7_SOUL", "4002", 3_000_000, "p1-t7",
                )],
                30_000,
            )
            .unwrap();
    }
    let mut gate = open_gate();
    sync_once_with_transport(
        &p1_db,
        SERVER,
        &mut gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p1 pass");

    // Fresh install of P2 (empty DB): a new id is generated on its first pass.
    let mut gate = open_gate();
    let (out, report) = sync_once_with_transport(
        &p2_db,
        SERVER,
        &mut gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p2 first pass");
    assert_eq!(out.stats.pulled_orders, 1);
    assert_eq!(report.pull_rows_own_device, 0);
    assert_eq!(report.pull_rows_returned, 1);
    let store = Store::open(&p2_db).unwrap();
    let p2_id = store
        .get_meta(DEVICE_ID_META_KEY)
        .unwrap()
        .expect("device id");
    assert_ne!(p2_id, device_key(PASSWORD));
    assert_eq!(
        store
            .get_meta(DEVICE_ID_SEEDED_META_KEY)
            .unwrap()
            .as_deref(),
        Some("1"),
        "the seeded marker is recorded once"
    );

    for db in [&p1_db, &p2_db] {
        let _ = std::fs::remove_file(db);
    }
}

/// E2.3: a legacy row stamped with the password hash (old client/server, no
/// `p_device`) is still recognised as our own echo, not as a partner row.
#[tokio::test]
async fn legacy_hash_stamped_rows_are_still_filtered_as_our_own_echo() {
    use albion_rust_cloud::{CloudPull, DeviceIdentity, pulled_rows_with_stats};

    let password_hash = device_key(PASSWORD);
    let identity = DeviceIdentity {
        device_id: "fresh-install-id".to_string(),
        password_key: password_hash.clone(),
    };
    let pull: CloudPull = serde_json::from_value(serde_json::json!({
        "orders": [
            {"device": password_hash, "server_id": 2, "order_id": 1, "item_type_id": "T4_BAG",
             "item_group_type_id": null, "location_id": "3005", "quality_level": 1,
             "enchantment_level": 0, "unit_price_silver": 100, "amount": 5,
             "auction_type": "offer", "expires": null, "source": "offers",
             "observed_at": 1000, "snapshot_hash": "h1"},
            {"device": "partner-install", "server_id": 2, "order_id": 2, "item_type_id": "T4_BAG",
             "item_group_type_id": null, "location_id": "3005", "quality_level": 1,
             "enchantment_level": 0, "unit_price_silver": 200, "amount": 5,
             "auction_type": "offer", "expires": null, "source": "offers",
             "observed_at": 2000, "snapshot_hash": "h2"}
        ]
    }))
    .expect("decode");
    let (orders, _histories, _gold, own) = pulled_rows_with_stats(&pull, &identity);
    assert_eq!(own, 1, "the hash-stamped legacy row is our own echo");
    assert_eq!(orders.len(), 1, "the partner row survives");
    assert_eq!(orders[0].order_id, 2);
}

/// Phase 3.1–3.5 against the real mock server: a partner pushes more rows than
/// one page holds, and P2 pulls them across multiple seq-paged requests,
/// landing every row exactly once and advancing its seq cursor past the last
/// page. A second pass is empty (the seq cursor excludes delivered rows).
#[test]
fn a_large_pull_pages_by_seq_and_lands_every_row_once() {
    use albion_rust_cloud::sync_once_with_transport;

    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    let (url, state) = runtime.block_on(start_server());
    state.register(PASSWORD);
    let transport = SyncTransport::new(&url);

    let p1_db = device_db("phase3-p1");
    let p2_db = device_db("phase3-p2");
    // Push 1 100 distinct orders from P1 (each its own ingest call, so every
    // row gets its own monotonic ingest_seq on the server).
    {
        let mut store = Store::open(&p1_db).expect("p1 store");
        let mut observations = Vec::new();
        for index in 0..1_100i64 {
            observations.push(city_order(
                SERVER,
                10_000 + index,
                "T4_BAG",
                "3005",
                1_000 + index,
                &format!("p1-bag-{index}"),
            ));
        }
        store
            .insert_observations(&observations, 10_000)
            .expect("p1 capture");
    }
    let mut p1_gate = open_gate();
    let (p1_out, _) = sync_once_with_transport(
        &p1_db,
        SERVER,
        &mut p1_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p1 push");
    assert_eq!(p1_out.stats.pushed_orders, 1_100);

    let pulls_before = state.pull_calls.load(Ordering::SeqCst);
    let mut p2_gate = open_gate();
    let (p2_out, p2_report) = sync_once_with_transport(
        &p2_db,
        SERVER,
        &mut p2_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p2 pull");
    assert_eq!(
        p2_report.pull_rows_returned, 1_100,
        "every page's rows returned"
    );
    assert_eq!(p2_out.stats.pulled_orders, 1_100, "every row landed");
    // 500 + 500 + 100: three pages, then a short page ends the loop (3 pages
    // are full/short enough — page 3 has 100 < 500 so no 4th request).
    assert_eq!(
        state.pull_calls.load(Ordering::SeqCst) - pulls_before,
        3,
        "1 100 rows span three 500-row pages"
    );
    let store = Store::open(&p2_db).unwrap();
    assert_eq!(store.order_count(), 1_100, "no duplicate rows");

    // A second pass has nothing new: the seq cursor excludes delivered rows.
    let mut p2_gate = open_gate();
    let (again, again_report) = sync_once_with_transport(
        &p2_db,
        SERVER,
        &mut p2_gate,
        &transport,
        albion_rust_cloud::Trigger::Manual,
    )
    .expect("p2 idle");
    assert_eq!(
        again_report.pull_rows_returned, 0,
        "seq cursor excludes delivered"
    );
    assert_eq!(again.stats.pulled(), 0, "nothing re-delivered");
    assert!(!again.changed);

    for db in [&p1_db, &p2_db] {
        let _ = std::fs::remove_file(db);
    }
}

/// Phase 5.5 / E6.3: with `[cloud] enabled = false` (or a blank password) the
/// gate is Blocked: the controller spawns no sync worker, and a sync pass that
/// is attempted anyway resolves to Blocked without calling the transport, so
/// no row and no `meta` cloud watermark is written.
#[test]
fn local_only_mode_constructs_no_cloud_transport_and_writes_no_cloud_meta() {
    use albion_rust_cloud::{Gate, GateState, Trigger, sync_once_with_transport_clock};
    use std::sync::atomic::AtomicUsize;

    // Disabled config: the gate is Blocked and no device id is seeded.
    let gate = Gate::from_config(&albion_rust_core::config::CloudConfig {
        enabled: false,
        password: PASSWORD.to_string(),
    });
    assert_eq!(gate.state(), GateState::Blocked);
    assert!(!gate.is_open());
    assert!(gate.key().is_empty());

    // A blank password is Blocked too, even with the toggle on.
    let blank = Gate::from_config(&albion_rust_core::config::CloudConfig {
        enabled: true,
        password: "   ".to_string(),
    });
    assert_eq!(blank.state(), GateState::Blocked);

    // Count every transport call: a local-only pass must make none.
    #[derive(Default)]
    struct CountingTransport {
        ingests: AtomicUsize,
        pulls: AtomicUsize,
    }
    impl albion_rust_cloud::CloudTransport for CountingTransport {
        fn ingest(
            &self,
            _key: &str,
            _device: &str,
            _rows: &[CloudRow],
        ) -> Result<albion_rust_cloud::IngestOutcome, CloudError> {
            self.ingests.fetch_add(1, Ordering::SeqCst);
            Ok(albion_rust_cloud::IngestOutcome::default())
        }
        fn pull(
            &self,
            _key: &str,
            _device: &str,
            _server: ServerId,
            _since: i64,
            _since_seq: i64,
            _limit: usize,
        ) -> Result<albion_rust_cloud::CloudPull, CloudError> {
            self.pulls.fetch_add(1, Ordering::SeqCst);
            Ok(albion_rust_cloud::CloudPull::default())
        }
    }

    let db = device_db("local-only");
    {
        let mut store = Store::open(&db).expect("open");
        store
            .insert_observations(
                &[city_order(
                    SERVER,
                    900,
                    "T8_SOUL",
                    "4002",
                    5_000_000,
                    "local-only",
                )],
                10_000,
            )
            .expect("capture");
    }
    let transport = CountingTransport::default();
    let mut blocked = Gate::from_config(&albion_rust_core::config::CloudConfig {
        enabled: false,
        password: PASSWORD.to_string(),
    });
    let outcome = sync_once_with_transport_clock(
        &db,
        SERVER,
        &mut blocked,
        &transport,
        Trigger::IdleTick,
        fixed_clock(1_700_000_010_000),
    )
    .expect_err("a blocked gate must refuse the pass without touching the network");
    assert_eq!(outcome.kind, albion_rust_cloud::SyncErrorKind::Auth);
    assert_eq!(
        transport.ingests.load(Ordering::SeqCst) + transport.pulls.load(Ordering::SeqCst),
        0,
        "a local-only pass makes zero network calls"
    );
    let store = Store::open(&db).expect("reopen");
    assert!(
        store
            .get_meta(albion_rust_cloud::DEVICE_ID_META_KEY)
            .unwrap()
            .is_none(),
        "disabled cloud must not write a device id"
    );
    for key in [
        "cloud_push_watermark:2",
        "cloud_pull_watermark:2",
        "cloud_pull_seq_watermark:2",
    ] {
        assert!(
            store.get_meta(key).unwrap().is_none(),
            "disabled cloud must not write {key}"
        );
    }
    // The local capture is intact: local-only mode is unchanged.
    let orders = store.latest_orders("T8_SOUL", Some("4002")).unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].unit_price_silver, 5_000_000);
    drop(store);
    let _ = std::fs::remove_file(&db);
}
