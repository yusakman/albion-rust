use std::process::Command;

fn write_pcap_with_payload(path: &std::path::Path, payload: &[u8]) {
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

    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0xa1b2_c3d4u32.to_be_bytes());
    bytes.extend_from_slice(&2u16.to_be_bytes());
    bytes.extend_from_slice(&4u16.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&0u32.to_be_bytes());
    bytes.extend_from_slice(&65_535u32.to_be_bytes());
    bytes.extend_from_slice(&1u32.to_be_bytes());
    bytes.extend_from_slice(&1_700_000_000u32.to_be_bytes());
    bytes.extend_from_slice(&0u32.to_be_bytes());
    bytes.extend_from_slice(&(frame.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&(frame.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&frame);
    std::fs::write(path, bytes).expect("write pcap");
}

fn write_sample_pcap(path: &std::path::Path) {
    write_pcap_with_payload(path, b"hello");
}

#[test]
fn replay_command_reports_datagrams_and_writes_json() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pcap = dir.path().join("sample.pcap");
    write_sample_pcap(&pcap);
    let json = dir.path().join("summary.json");
    let output = Command::new(env!("CARGO_BIN_EXE_albion-rust"))
        .args([
            "replay",
            pcap.to_str().unwrap(),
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
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("datagrams=1"),
        "stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let summary: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&json).expect("read json")).expect("json");
    assert_eq!(summary["datagrams"], 1);
    assert_eq!(summary["payload_bytes"], 5);
}

#[test]
fn dump_packet_command_decodes_photon_event() {
    let dir = tempfile::tempdir().expect("tempdir");
    let pcap = dir.path().join("photon.pcap");
    let mut packet = vec![0; 12];
    packet[3] = 1;
    let mut command = vec![0; 12];
    command[0] = 6;
    command[4..8].copy_from_slice(&16u32.to_be_bytes());
    packet.extend_from_slice(&command);
    packet.extend_from_slice(&[0, 4, 77, 0]);
    write_pcap_with_payload(&pcap, &packet);
    let json = dir.path().join("dump.json");
    let output = Command::new(env!("CARGO_BIN_EXE_albion-rust"))
        .args([
            "dump-packet",
            pcap.to_str().unwrap(),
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
    assert!(String::from_utf8_lossy(&output.stdout).contains("EventDataType: [77]"));
    let dump: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&json).expect("read json")).expect("json");
    assert_eq!(dump["decoded_frames"], 1);
    assert_eq!(dump["messages"][0]["operation_kind"], "event");
    assert_eq!(dump["messages"][0]["operation_code"], 77);
}

#[test]
fn replay_command_rejects_missing_file() {
    let output = Command::new(env!("CARGO_BIN_EXE_albion-rust"))
        .args(["replay", "does-not-exist.pcap"])
        .output()
        .expect("run binary");
    assert!(!output.status.success());
}
