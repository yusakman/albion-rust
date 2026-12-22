//! Offline end-to-end upload tests against an in-process mock ingest server.
//!
//! The mock implements the two AODP endpoints the worker touches: `GET /pow`
//! (challenge) and `POST /pow/{topic}` (solved submission). It verifies the
//! uploaded solution with the same [`verify`] the worker uses, so an accepted
//! POST is real proof the handshake is correct.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use albion_rust_albion::{AuctionSource, MarketOrder, MarketOrdersObservation, Observation};
use albion_rust_core::{Clock, ServerId};
use albion_rust_upload::pow::{Challenge, ascii_bits, digest_hex, verify};
use albion_rust_upload::{EnqueueOutcome, Queue, Uploader, UploaderConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug)]
struct FixedClock(SystemTime);

impl Clock for FixedClock {
    fn now(&self) -> SystemTime {
        self.0
    }
}

fn fixed_clock() -> Arc<dyn Clock> {
    Arc::new(FixedClock(
        SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000),
    ))
}

#[derive(Debug, Clone)]
struct Submission {
    topic: String,
    key: String,
    solution: String,
    serverid: String,
    natsmsg: String,
    identifier: String,
}

#[derive(Debug)]
struct MockState {
    key: String,
    wanted: String,
    /// Upcoming POSTs to reject with `500` (set very high for permanent failure).
    fail_post: AtomicUsize,
    pow_requests: AtomicUsize,
    submissions: Mutex<Vec<Submission>>,
}

async fn start_server(key: &str, wanted: String) -> (String, Arc<MockState>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let port = listener.local_addr().expect("addr").port();
    let state = Arc::new(MockState {
        key: key.to_string(),
        wanted,
        fail_post: AtomicUsize::new(0),
        pow_requests: AtomicUsize::new(0),
        submissions: Mutex::new(Vec::new()),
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
    let mut request_parts = request_line.split_whitespace();
    let method = request_parts.next().unwrap_or_default().to_string();
    let path = request_parts.next().unwrap_or_default().to_string();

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

    let (status, payload, content_type) = route(&method, &path, &body, &state);
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes()).await;
    let _ = stream.write_all(&payload).await;
    let _ = stream.flush().await;
    let _ = stream.shutdown().await;
}

fn route(method: &str, path: &str, body: &[u8], state: &MockState) -> (String, Vec<u8>, String) {
    if method == "GET" && path == "/pow" {
        state.pow_requests.fetch_add(1, Ordering::SeqCst);
        let json = serde_json::json!({ "key": state.key, "wanted": state.wanted }).to_string();
        return (
            "200 OK".to_string(),
            json.into_bytes(),
            "application/json".to_string(),
        );
    }

    if method == "POST" && path.starts_with("/pow/") {
        let topic = path.trim_start_matches("/pow/").to_string();
        let form = parse_form(body);

        if state.fail_post.load(Ordering::SeqCst) > 0 {
            state.fail_post.fetch_sub(1, Ordering::SeqCst);
            return (
                "500 Internal Server Error".to_string(),
                b"rejected".to_vec(),
                "text/plain".to_string(),
            );
        }

        let challenge = Challenge {
            key: state.key.clone(),
            wanted: state.wanted.clone(),
        };
        let solution = form.get("solution").cloned().unwrap_or_default();
        let key_ok = form.get("key").map(String::as_str) == Some(state.key.as_str());
        if !key_ok || !verify(&challenge, &solution) {
            return (
                "400 Bad Request".to_string(),
                b"bad proof-of-work".to_vec(),
                "text/plain".to_string(),
            );
        }

        state.submissions.lock().unwrap().push(Submission {
            topic,
            key: form.get("key").cloned().unwrap_or_default(),
            solution,
            serverid: form.get("serverid").cloned().unwrap_or_default(),
            natsmsg: form.get("natsmsg").cloned().unwrap_or_default(),
            identifier: form.get("identifier").cloned().unwrap_or_default(),
        });
        return (
            "200 OK".to_string(),
            b"ok".to_vec(),
            "text/plain".to_string(),
        );
    }

    (
        "404 Not Found".to_string(),
        Vec::new(),
        "text/plain".to_string(),
    )
}

fn parse_form(body: &[u8]) -> HashMap<String, String> {
    let text = String::from_utf8_lossy(body);
    let mut map = HashMap::new();
    for pair in text.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        map.insert(percent_decode(key), percent_decode(value));
    }
    map
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' if index + 2 < bytes.len() => {
                match (hex_value(bytes[index + 1]), hex_value(bytes[index + 2])) {
                    (Some(high), Some(low)) => {
                        out.push(high * 16 + low);
                        index += 3;
                    }
                    _ => {
                        out.push(b'%');
                        index += 1;
                    }
                }
            }
            b'+' => {
                out.push(b' ');
                index += 1;
            }
            byte => {
                out.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn easy_challenge(key: &str) -> String {
    // A 12-bit prefix keeps the random search fast while still exercising the loop.
    ascii_bits(&digest_hex(&"0".repeat(32), key), 12)
}

fn config(base_url: String) -> UploaderConfig {
    UploaderConfig {
        server: ServerId::Asia,
        base_url: Some(base_url),
        topics: Vec::new(),
        enabled: true,
        max_concurrency: 2,
        max_attempts: 3,
        backoff_base: Duration::ZERO,
        backoff_max: Duration::ZERO,
        request_timeout: Duration::from_secs(5),
    }
}

fn observation() -> Observation {
    Observation::MarketOrders(MarketOrdersObservation {
        source: AuctionSource::Offers,
        server_id: Some(ServerId::Asia),
        location_id: "3005".to_string(),
        context: None,
        snapshot_hash: "h1".to_string(),
        orders: vec![MarketOrder {
            id: 1,
            item_type_id: "T4_BAG".to_string(),
            item_group_type_id: Some("T4_BAG".to_string()),
            location_id: Some("3005".to_string()),
            quality_level: Some(1),
            enchantment_level: Some(0),
            unit_price_silver: 999,
            amount: 3,
            auction_type: "offer".to_string(),
            ..MarketOrder::default()
        }],
    })
}

#[tokio::test]
async fn uploads_an_observation_to_the_mock_server() {
    let (url, state) = start_server("testkey", easy_challenge("testkey")).await;
    let uploader = Uploader::new(Queue::open_in_memory().expect("queue"), config(url))
        .expect("uploader")
        .with_clock(fixed_clock());

    let outcome = uploader
        .enqueue_observation(&observation(), 1_000)
        .expect("enqueue");
    assert!(matches!(outcome, Some(EnqueueOutcome::Enqueued(_))));

    let summary = uploader.run_once().await.expect("run");
    assert_eq!(summary.accepted, 1);
    assert_eq!(summary.failed, 0);
    assert_eq!(uploader.queue().lock().unwrap().stats().unwrap().done, 1);

    let submissions = state.submissions.lock().unwrap();
    assert_eq!(submissions.len(), 1);
    assert_eq!(submissions[0].topic, "marketorders.ingest");
    assert_eq!(submissions[0].serverid, "2");
    assert_eq!(submissions[0].key, "testkey");
    assert!(!submissions[0].identifier.is_empty());
    // The server only accepted because it verified this solution itself.
    assert!(verify(
        &Challenge {
            key: "testkey".to_string(),
            wanted: easy_challenge("testkey"),
        },
        &submissions[0].solution
    ));
    let payload: serde_json::Value =
        serde_json::from_str(&submissions[0].natsmsg).expect("payload json");
    assert_eq!(payload["Orders"][0]["ItemTypeId"], "T4_BAG");
    assert_eq!(payload["Orders"][0]["UnitPriceSilver"], 999);
}

#[tokio::test]
async fn transient_failure_is_retried_then_accepted() {
    let (url, state) = start_server("testkey", easy_challenge("testkey")).await;
    state.fail_post.store(1, Ordering::SeqCst);
    let uploader = Uploader::new(Queue::open_in_memory().expect("queue"), config(url))
        .expect("uploader")
        .with_clock(fixed_clock());

    uploader
        .enqueue_observation(&observation(), 0)
        .expect("enqueue");
    let summary = uploader.run_once().await.expect("run");
    assert_eq!(summary.retried, 1);
    assert_eq!(summary.accepted, 1);
    assert_eq!(uploader.queue().lock().unwrap().stats().unwrap().done, 1);
    assert_eq!(state.submissions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn permanent_failure_parks_the_job() {
    let (url, state) = start_server("testkey", easy_challenge("testkey")).await;
    state.fail_post.store(usize::MAX, Ordering::SeqCst);
    let mut cfg = config(url);
    cfg.max_attempts = 2;
    let uploader = Uploader::new(Queue::open_in_memory().expect("queue"), cfg)
        .expect("uploader")
        .with_clock(fixed_clock());

    uploader
        .enqueue_observation(&observation(), 0)
        .expect("enqueue");
    let summary = uploader.run_once().await.expect("run");
    assert_eq!(summary.retried, 1);
    assert_eq!(summary.failed, 1);
    assert_eq!(uploader.queue().lock().unwrap().stats().unwrap().failed, 1);

    // A parked job is never attempted again.
    let again = uploader.run_once().await.expect("run");
    assert_eq!(again.attempted(), 0);
}

#[tokio::test]
async fn duplicate_observation_is_not_uploaded_twice() {
    let (url, state) = start_server("testkey", easy_challenge("testkey")).await;
    let uploader = Uploader::new(Queue::open_in_memory().expect("queue"), config(url))
        .expect("uploader")
        .with_clock(fixed_clock());

    assert!(matches!(
        uploader
            .enqueue_observation(&observation(), 0)
            .expect("enqueue"),
        Some(EnqueueOutcome::Enqueued(_))
    ));
    assert_eq!(
        uploader
            .enqueue_observation(&observation(), 1)
            .expect("enqueue"),
        Some(EnqueueOutcome::Duplicate)
    );

    let summary = uploader.run_once().await.expect("run");
    assert_eq!(summary.accepted, 1);
    assert_eq!(state.submissions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn disabled_topic_is_not_enqueued() {
    let (url, _state) = start_server("testkey", easy_challenge("testkey")).await;
    let mut cfg = config(url);
    cfg.topics = vec!["goldprices.ingest".to_string()];
    let uploader = Uploader::new(Queue::open_in_memory().expect("queue"), cfg).expect("uploader");
    assert_eq!(
        uploader
            .enqueue_observation(&observation(), 0)
            .expect("enqueue"),
        None
    );
}

#[tokio::test]
async fn paused_uploader_leaves_the_queue_intact_then_resumes() {
    let (url, state) = start_server("testkey", easy_challenge("testkey")).await;
    let uploader = Uploader::new(Queue::open_in_memory().expect("queue"), config(url))
        .expect("uploader")
        .with_clock(fixed_clock());
    uploader
        .enqueue_observation(&observation(), 0)
        .expect("enqueue");

    uploader.pause();
    let paused = uploader.run_once().await.expect("run");
    assert_eq!(paused.attempted(), 0);
    assert_eq!(state.pow_requests.load(Ordering::SeqCst), 0);
    let stats = uploader.queue().lock().unwrap().stats().unwrap();
    assert_eq!(stats.pending, 1);
    assert_eq!(stats.done, 0);

    uploader.resume();
    let resumed = uploader.run_once().await.expect("run");
    assert_eq!(resumed.accepted, 1);
    assert_eq!(state.submissions.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn disabled_config_starts_paused() {
    let (url, state) = start_server("testkey", easy_challenge("testkey")).await;
    let mut cfg = config(url);
    cfg.enabled = false;
    let uploader = Uploader::new(Queue::open_in_memory().expect("queue"), cfg)
        .expect("uploader")
        .with_clock(fixed_clock());
    assert!(uploader.is_paused());
    uploader
        .enqueue_observation(&observation(), 0)
        .expect("enqueue");
    let summary = uploader.run_once().await.expect("run");
    assert_eq!(summary.attempted(), 0);
    assert_eq!(state.pow_requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn crash_recovery_requeues_inflight_uploads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("queue.sqlite");

    {
        let mut queue = Queue::open(&path).expect("open");
        queue
            .enqueue("marketorders.ingest", 2, "{}", "id-1", 0)
            .expect("enqueue");
        // Simulate a crash mid-upload: leave the row claimed/inflight.
        assert!(queue.claim_due(0).expect("claim").is_some());
    }

    let (url, state) = start_server("testkey", easy_challenge("testkey")).await;
    let uploader = Uploader::new(Queue::open(&path).expect("reopen"), config(url))
        .expect("uploader")
        .with_clock(fixed_clock());
    let summary = uploader.run_once().await.expect("run");
    assert_eq!(summary.accepted, 1);
    assert_eq!(state.submissions.lock().unwrap().len(), 1);
}
