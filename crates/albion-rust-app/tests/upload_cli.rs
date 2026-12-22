//! CLI end-to-end test for `albion-rust upload --dry-run`.
//!
//! Builds a synthetic Photon capture that establishes a session location and then
//! returns a real JSON market order, so the `upload` command exercises the full
//! decode -> dispatch -> enqueue path in offline mode.

use std::process::Command;

const CMD_SEND_RELIABLE: u8 = 6;
const MSG_REQUEST: u8 = 2;
const MSG_RESPONSE: u8 = 3;

const TYPE_STRING: u8 = 7;
const TYPE_SHORT: u8 = 4;
const TYPE_STRING_ARRAY: u8 = 0x40 | TYPE_STRING;

const OP_AUCTION_GET_OFFERS: u8 = 81;
const OP_CLUSTER_LOCATION: u16 = 372;
const PARAM_OPERATION_CODE: u8 = 253;

const ORDER_JSON: &str = r#"{"Id":1,"ItemTypeId":"T4_BAG","ItemGroupTypeId":"T4_BAG","LocationId":"3005","QualityLevel":1,"EnchantmentLevel":0,"UnitPriceSilver":999,"Amount":3,"AuctionType":"offer"}"#;

fn cluster_location_request() -> Vec<u8> {
    let params = table(&[
        param(
            PARAM_OPERATION_CODE,
            TYPE_SHORT,
            &OP_CLUSTER_LOCATION.to_le_bytes(),
        ),
        param(0, TYPE_STRING, &str_value("3005@2026")),
    ]);
    let mut data = vec![1u8];
    data.extend_from_slice(&params);
    reliable_command(MSG_REQUEST, &data)
}

fn market_orders_response() -> Vec<u8> {
    let mut body = vec![TYPE_STRING_ARRAY];
    body.extend_from_slice(&string_array_value(&[ORDER_JSON]));
    let mut data = vec![OP_AUCTION_GET_OFFERS];
    data.extend_from_slice(&0i16.to_le_bytes());
    data.extend_from_slice(&body);
    reliable_command(MSG_RESPONSE, &data)
}

fn write_capture(path: &std::path::Path) {
    let commands = [cluster_location_request(), market_orders_response()];
    // One Photon packet carrying both reliable commands, in order.
    let mut payload = vec![0u8; 12];
    payload[3] = u8::try_from(commands.len()).unwrap();
    payload[8..12].copy_from_slice(&0x1a2b_3c4du32.to_be_bytes());
    for command in &commands {
        payload.extend_from_slice(command);
    }
    std::fs::write(path, build_pcap(&[udp_frame(&payload)])).expect("write pcap");
}

fn reliable_command(message_type: u8, data: &[u8]) -> Vec<u8> {
    let mut payload = vec![0u8, message_type];
    payload.extend_from_slice(data);
    command(CMD_SEND_RELIABLE, &payload)
}

fn command(command_type: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![0u8; 12];
    out[0] = command_type;
    out[4..8].copy_from_slice(&u32::try_from(12 + payload.len()).unwrap().to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn table(params: &[Vec<u8>]) -> Vec<u8> {
    let mut out = varint(u32::try_from(params.len()).unwrap());
    for param in params {
        out.extend_from_slice(param);
    }
    out
}

fn param(key: u8, type_code: u8, value: &[u8]) -> Vec<u8> {
    let mut out = vec![key, type_code];
    out.extend_from_slice(value);
    out
}

fn string_array_value(items: &[&str]) -> Vec<u8> {
    let mut out = varint(u32::try_from(items.len()).unwrap());
    for item in items {
        out.extend_from_slice(&str_value(item));
    }
    out
}

fn str_value(value: &str) -> Vec<u8> {
    let mut out = varint(u32::try_from(value.len()).unwrap());
    out.extend_from_slice(value.as_bytes());
    out
}

fn varint(mut value: u32) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            out.push(byte);
            break;
        }
        out.push(byte | 0x80);
    }
    out
}

fn udp_frame(payload: &[u8]) -> Vec<u8> {
    let ip_total_len = 20 + 8 + payload.len() as u16;
    let mut frame = Vec::new();
    frame.extend_from_slice(&[0x02, 0, 0, 0, 0, 1]);
    frame.extend_from_slice(&[0x02, 0, 0, 0, 0, 2]);
    frame.extend_from_slice(&0x0800u16.to_be_bytes());
    frame.extend_from_slice(&[0x45, 0]);
    frame.extend_from_slice(&ip_total_len.to_be_bytes());
    frame.extend_from_slice(&[0, 0, 0, 0, 64, 17, 0, 0]);
    frame.extend_from_slice(&[10, 0, 0, 1]);
    frame.extend_from_slice(&[10, 0, 0, 2]);
    frame.extend_from_slice(&5056u16.to_be_bytes());
    frame.extend_from_slice(&5056u16.to_be_bytes());
    frame.extend_from_slice(&(8u16 + payload.len() as u16).to_be_bytes());
    frame.extend_from_slice(&[0, 0]);
    frame.extend_from_slice(payload);
    frame
}

fn build_pcap(frames: &[Vec<u8>]) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0xa1b2_c3d4u32.to_be_bytes());
    bytes.extend_from_slice(&2u16.to_be_bytes());
    bytes.extend_from_slice(&4u16.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&0u32.to_be_bytes());
    bytes.extend_from_slice(&65_535u32.to_be_bytes());
    bytes.extend_from_slice(&1u32.to_be_bytes());
    for (index, frame) in frames.iter().enumerate() {
        let timestamp = 1_700_000_000u32 + index as u32;
        let len = u32::try_from(frame.len()).unwrap();
        bytes.extend_from_slice(&timestamp.to_be_bytes());
        bytes.extend_from_slice(&0u32.to_be_bytes());
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(frame);
    }
    bytes
}

#[test]
fn upload_dry_run_decodes_and_enqueues_market_orders() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pcap = dir.path().join("orders.pcap");
    write_capture(&pcap);
    let db = dir.path().join("queue.sqlite");
    let json = dir.path().join("upload.json");

    let output = Command::new(env!("CARGO_BIN_EXE_albion-rust"))
        .args([
            "upload",
            pcap.to_str().unwrap(),
            "--dry-run",
            "--server",
            "east",
            "--db",
            db.to_str().unwrap(),
            "--json",
            json.to_str().unwrap(),
        ])
        .output()
        .expect("run binary");

    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("dry_run=true"), "stdout: {stdout}");
    assert!(stdout.contains("enqueued=1"), "stdout: {stdout}");

    let summary: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&json).expect("read json")).expect("json");
    assert_eq!(summary["server"], "east");
    assert_eq!(summary["dry_run"], true);
    assert_eq!(summary["observations"], 1);
    assert_eq!(summary["enqueued"], 1);
    assert_eq!(summary["duplicates"], 0);
    assert_eq!(summary["queue"]["pending"], 1);
}

#[test]
fn upload_dry_run_is_idempotent_across_runs() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pcap = dir.path().join("orders.pcap");
    write_capture(&pcap);
    let db = dir.path().join("queue.sqlite");

    let run = || {
        Command::new(env!("CARGO_BIN_EXE_albion-rust"))
            .args([
                "upload",
                pcap.to_str().unwrap(),
                "--dry-run",
                "--db",
                db.to_str().unwrap(),
            ])
            .output()
            .expect("run binary")
    };

    assert!(run().status.success());
    let second = run();
    assert!(second.status.success());
    let stdout = String::from_utf8_lossy(&second.stdout);
    assert!(stdout.contains("duplicates=1"), "stdout: {stdout}");
    assert!(stdout.contains("queue_pending=1"), "stdout: {stdout}");
}
