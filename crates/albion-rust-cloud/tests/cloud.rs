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
}

async fn start_server() -> (String, Arc<MockState>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let port = listener.local_addr().expect("addr").port();
    let state = Arc::new(MockState::default());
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
        for row in rows {
            let kind = row
                .get("kind")
                .and_then(|value| value.as_str())
                .unwrap_or("");
            match kind {
                "orders" => {
                    let mut orders = state.orders.lock().unwrap();
                    let key = order_key(&row);
                    if !orders.iter().any(|existing| order_key(existing) == key) {
                        orders.push(row);
                    }
                }
                "histories" => {
                    let mut histories = state.histories.lock().unwrap();
                    let key = history_key(&row);
                    if !histories
                        .iter()
                        .any(|existing| history_key(existing) == key)
                    {
                        histories.push(row);
                    }
                }
                "gold" => {
                    let mut gold = state.gold.lock().unwrap();
                    let key = gold_key(&row);
                    if !gold.iter().any(|existing| gold_key(existing) == key) {
                        gold.push(row);
                    }
                }
                _ => {}
            }
        }
        return ("200 OK".to_string(), br#"{"ok":true}"#.to_vec());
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
        let filter = |rows: &[serde_json::Value]| -> Vec<serde_json::Value> {
            rows.iter()
                .filter(|row| row.get("observed_at").and_then(|v| v.as_i64()).unwrap_or(0) > since)
                .map(|row| {
                    let mut row = row.clone();
                    if let Some(object) = row.as_object_mut() {
                        object.insert(
                            "device".to_string(),
                            serde_json::Value::String(device_key(PASSWORD)),
                        );
                    }
                    row
                })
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

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

#[test]
fn pulled_rows_skips_our_own_device() {
    use albion_rust_cloud::{CloudPull, pulled_rows};

    let own = device_key(PASSWORD);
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
            row.device = own.clone();
        }
    }

    let (orders, histories, gold) = pulled_rows(&pull, &own);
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

    let error = client
        .pull(&device_key("wrong-password"), SERVER, 0)
        .await
        .expect_err("must reject");
    assert!(matches!(error, CloudError::Unauthorized), "got {error:?}");

    let error = client
        .ingest(&device_key("wrong-password"), &[])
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
        .ingest(&key, std::slice::from_ref(&row))
        .await
        .expect("ingest");
    client
        .ingest(&key, std::slice::from_ref(&row))
        .await
        .expect("ingest twice");
    assert_eq!(
        state.orders.lock().unwrap().len(),
        1,
        "duplicate is a no-op"
    );

    let pull = client.pull(&key, SERVER, 0).await.expect("pull");
    assert_eq!(pull.orders.len(), 1);
    assert_eq!(pull.orders[0].item_type_id, "T4_BAG");

    let later = client.pull(&key, SERVER, 1000).await.expect("pull");
    assert!(later.orders.is_empty(), "watermark excludes older rows");
}

#[tokio::test]
async fn mock_matches_the_real_gate_shape() {
    let (url, state) = start_server().await;
    state.register(PASSWORD);
    let client = SupabaseClient::new(url, "anon", Duration::from_secs(5)).expect("client");
    let key = device_key(PASSWORD);
    let pull = client.pull(&key, SERVER, 0).await.expect("pull");
    assert!(pull.is_empty());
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
    client.ingest(&key, &rows).await.expect("ingest");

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
        .ingest(&key, std::slice::from_ref(&partner_row))
        .await
        .expect("ingest partner row");

    let pull = client.pull(&key, SERVER, 0).await.expect("pull");
    assert_eq!(pull.orders.len(), 2);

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
    let partner_pull = client.pull(&key, SERVER, 0).await.expect("pull partner");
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
