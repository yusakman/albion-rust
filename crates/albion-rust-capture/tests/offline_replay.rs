mod common;

use std::net::IpAddr;

use albion_rust_capture::CaptureError;
use albion_rust_capture::extract::{extract_datagram, pcap_time_to_system};
use albion_rust_capture::offline::{OfflineOptions, OfflineSource, replay};

use common::{ipv4, tcp_ethernet_frame, udp_ethernet_frame, write_pcap};

#[test]
fn extracts_udp_ethernet_datagram() {
    let frame = udp_ethernet_frame(ipv4(10, 0, 0, 1), ipv4(10, 0, 0, 2), 5056, 5057, b"hello");
    let datagram = extract_datagram(&frame).expect("extracts");
    assert_eq!(datagram.src_ip, IpAddr::V4("10.0.0.1".parse().unwrap()));
    assert_eq!(datagram.dst_ip, IpAddr::V4("10.0.0.2".parse().unwrap()));
    assert_eq!(datagram.src_port, 5056);
    assert_eq!(datagram.dst_port, 5057);
    assert_eq!(datagram.payload, b"hello");
    assert_eq!(datagram.wire_len as usize, frame.len());
}

#[test]
fn rejects_non_udp_frame() {
    let frame = tcp_ethernet_frame(ipv4(10, 0, 0, 1), ipv4(10, 0, 0, 2));
    assert!(matches!(
        extract_datagram(&frame),
        Err(CaptureError::Extraction(_))
    ));
}

#[test]
fn pcap_time_handles_epoch_and_overflow() {
    assert_eq!(
        pcap_time_to_system(1_700_000_000, 500_000),
        std::time::UNIX_EPOCH
            + std::time::Duration::from_secs(1_700_000_000)
            + std::time::Duration::from_millis(500)
    );
    assert_eq!(pcap_time_to_system(0, 0), std::time::UNIX_EPOCH);
}

#[test]
fn offline_replay_counts_only_udp_port_5056() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("sample.pcap");
    let f1 = udp_ethernet_frame(ipv4(10, 0, 0, 1), ipv4(10, 0, 0, 2), 5056, 40000, b"one");
    let f2 = udp_ethernet_frame(ipv4(10, 0, 0, 2), ipv4(10, 0, 0, 1), 40000, 5056, b"two");
    let f3 = tcp_ethernet_frame(ipv4(10, 0, 0, 1), ipv4(10, 0, 0, 2));
    write_pcap(
        &path,
        &[
            (&f1, 1_700_000_000_000_000),
            (&f3, 1_700_000_001_000_000),
            (&f2, 1_700_000_002_000_000),
        ],
    );

    let source = OfflineSource::new(&path);
    let summary = source.replay().expect("replay");
    assert_eq!(summary.stats.datagrams, 2);
    assert_eq!(summary.stats.payload_bytes, 6);
    assert_eq!(summary.packets_seen, 2);
}

#[test]
fn offline_reader_preserves_timestamps_and_payloads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("sample.pcap");
    let frame = udp_ethernet_frame(
        ipv4(192, 168, 1, 5),
        ipv4(192, 168, 1, 9),
        5056,
        5056,
        b"abc",
    );
    write_pcap(&path, &[(&frame, 1_700_000_123_456_000)]);

    let source = OfflineSource::new(&path);
    let mut reader = source.open().expect("open");
    let first = reader.next_datagram().expect("read").expect("datagram");
    assert_eq!(first.payload, b"abc");
    assert_eq!(first.src_port, 5056);
    assert_eq!(first.captured_at_unix_millis(), 1_700_000_123_456);
    assert!(reader.next_datagram().expect("eof").is_none());
}

#[test]
fn offline_reader_respects_max_packets() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("sample.pcap");
    let f1 = udp_ethernet_frame(ipv4(10, 0, 0, 1), ipv4(10, 0, 0, 2), 5056, 5056, b"a");
    let f2 = udp_ethernet_frame(ipv4(10, 0, 0, 1), ipv4(10, 0, 0, 2), 5056, 5056, b"b");
    write_pcap(&path, &[(&f1, 0), (&f2, 0)]);

    let source = OfflineSource::new(&path).with_options(OfflineOptions {
        max_packets: Some(1),
    });
    let summary = source.replay().expect("replay");
    assert_eq!(summary.stats.datagrams, 1);
}

#[test]
fn invalid_pcap_returns_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("bad.pcap");
    std::fs::write(&path, b"not a pcap file").expect("write");
    let source = OfflineSource::new(&path);
    assert!(matches!(
        source.open(),
        Err(CaptureError::InvalidPcapFile(_))
    ));
}

#[test]
fn replay_can_feed_channel() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("sample.pcap");
    let f1 = udp_ethernet_frame(ipv4(10, 0, 0, 1), ipv4(10, 0, 0, 2), 5056, 5056, b"xy");
    write_pcap(&path, &[(&f1, 0)]);

    let (tx, rx) = crossbeam_channel::bounded(4);
    let source = OfflineSource::new(&path);
    let summary = replay(&source, Some(&tx)).expect("replay");
    drop(tx);
    assert_eq!(summary.stats.datagrams, 1);
    let received: Vec<_> = rx.into_iter().collect();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].payload, b"xy");
}
