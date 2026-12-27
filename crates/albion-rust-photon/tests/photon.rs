use std::collections::BTreeMap;

use albion_rust_photon::model::PhotonError;
use albion_rust_photon::parser::{PhotonParser, calculate_crc};
use albion_rust_photon::{MessageKind, Value, deserialize_parameter_table, format_params};

/// The capture interleaves the client's datagrams (`peer_id != 0`) with the
/// client's own replies (`peer_id == 0`) inside one connection, so the header
/// peer id is not a connection key: only the challenge is.
#[test]
fn connection_key_is_the_challenge_not_the_header_peer_id() {
    let mut parser = PhotonParser::new();
    let mut client_packet = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_EVENT, 1, &[0]),
    )]);
    client_packet[0..2].copy_from_slice(&9555i16.to_be_bytes());
    let mut reply = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_RESPONSE, 2, &[0]),
    )]);
    reply[0..2].copy_from_slice(&0i16.to_be_bytes());

    let first = parser
        .receive_packet(&client_packet)
        .expect("client packet");
    let second = parser.receive_packet(&reply).expect("peer_id=0 reply");
    let first_connection = first
        .identity
        .and_then(albion_rust_photon::PacketIdentity::connection)
        .expect("challenge 0x01020304 is a connection id");
    let second_connection = second
        .identity
        .and_then(albion_rust_photon::PacketIdentity::connection)
        .expect("challenge 0x01020304 is a connection id");
    assert_eq!(
        first_connection, second_connection,
        "a peer_id flip inside one challenge must not read as a new connection"
    );

    // The same reply with a zero challenge has no connection identity at all.
    let mut challenge_zero = reply.clone();
    challenge_zero[8..12].copy_from_slice(&0i32.to_be_bytes());
    let report = parser
        .receive_packet(&challenge_zero)
        .expect("zero challenge");
    assert_eq!(
        report
            .identity
            .and_then(albion_rust_photon::PacketIdentity::connection),
        None
    );
}

const TYPE_STRING: u8 = 7;
const TYPE_INT_ZERO: u8 = 30;
const TYPE_DICTIONARY: u8 = 20;
const TYPE_BOOL_TRUE: u8 = 28;
const MSG_REQUEST: u8 = 2;
const MSG_RESPONSE: u8 = 3;
const MSG_EVENT: u8 = 4;
const CMD_SEND_RELIABLE: u8 = 6;
const CMD_SEND_FRAGMENT: u8 = 8;
const FLAG_CRC_ENABLED: u8 = 0xCC;
const FLAG_ENCRYPTED: u8 = 1;

fn build_packet(commands: &[Vec<u8>]) -> Vec<u8> {
    let mut packet = vec![0; 12];
    packet[3] = u8::try_from(commands.len()).expect("command count");
    packet[8..12].copy_from_slice(&0x0102_0304u32.to_be_bytes());
    for command in commands {
        packet.extend_from_slice(command);
    }
    packet
}

fn build_command(command_type: u8, payload: &[u8]) -> Vec<u8> {
    let mut command = vec![0; 12];
    command[0] = command_type;
    command[4..8].copy_from_slice(
        &u32::try_from(12 + payload.len())
            .expect("command len")
            .to_be_bytes(),
    );
    command.extend_from_slice(payload);
    command
}

fn build_message(message_type: u8, identifier: u8, params: &[u8]) -> Vec<u8> {
    let mut message = vec![0, message_type, identifier];
    message.extend_from_slice(params);
    message
}

fn build_fragment_packet(
    start_sequence: u32,
    fragment_count: u32,
    fragment_number: u32,
    total_length: usize,
    fragment_offset: u32,
    data: &[u8],
) -> Vec<u8> {
    let mut fragment = Vec::with_capacity(20 + data.len());
    fragment.extend_from_slice(&start_sequence.to_be_bytes());
    fragment.extend_from_slice(&fragment_count.to_be_bytes());
    fragment.extend_from_slice(&fragment_number.to_be_bytes());
    fragment.extend_from_slice(
        &u32::try_from(total_length)
            .expect("total len")
            .to_be_bytes(),
    );
    fragment.extend_from_slice(&fragment_offset.to_be_bytes());
    fragment.extend_from_slice(data);
    build_packet(&[build_command(CMD_SEND_FRAGMENT, &fragment)])
}

#[test]
fn parses_request_event_and_response() {
    let mut parser = PhotonParser::new();
    let request = build_packet(&[
        build_command(CMD_SEND_RELIABLE, &build_message(MSG_REQUEST, 12, &[0])),
        build_command(CMD_SEND_RELIABLE, &build_message(MSG_EVENT, 34, &[0])),
        build_command(
            CMD_SEND_RELIABLE,
            &build_message(MSG_RESPONSE, 56, &[0, 0, TYPE_STRING, 2, b'o', b'k', 0]),
        ),
    ]);

    let report = parser.receive_packet(&request).expect("parse packet");
    assert_eq!(report.messages.len(), 3);
    assert_eq!(
        report.messages[0].kind,
        MessageKind::Request { operation_code: 12 }
    );
    assert_eq!(report.messages[1].kind, MessageKind::Event { code: 34 });
    assert_eq!(
        report.messages[2].kind,
        MessageKind::Response {
            operation_code: 56,
            return_code: 0,
            debug_message: "ok".to_string(),
        }
    );
}

#[test]
fn parses_compressed_and_typed_arrays() {
    let mut bytes = vec![4, 1, 9, 0x2a];
    bytes.extend_from_slice(&[2, 0x40 | TYPE_STRING, 2, 1, b'x', 1, b'y']);
    bytes.extend_from_slice(&[3, TYPE_BOOL_TRUE]);
    bytes.extend_from_slice(&[4, TYPE_INT_ZERO]);
    let params = deserialize_parameter_table(&bytes).expect("params");
    assert_eq!(params[&1], Value::Int32(21));
    assert_eq!(
        params[&2],
        Value::StringArray(vec!["x".to_string(), "y".to_string()])
    );
    assert_eq!(params[&3], Value::Bool(true));
    assert_eq!(params[&4], Value::Int32(0));
}

#[test]
fn parses_byte_arrays_and_dictionaries() {
    let mut bytes = vec![2];
    bytes.extend_from_slice(&[0, 0x40 | 3, 3, 1, 2, 3]);
    bytes.extend_from_slice(&[1, TYPE_DICTIONARY, TYPE_STRING, TYPE_INT_ZERO, 1]);
    bytes.extend_from_slice(&[1, b'k']);
    let params = deserialize_parameter_table(&bytes).expect("params");
    assert_eq!(params[&0], Value::ByteArray(vec![1, 2, 3]));
    assert_eq!(
        params[&1],
        Value::Dictionary(vec![(Value::String("k".to_string()), Value::Int32(0))])
    );
}

#[test]
fn fragmented_reliable_message_is_reassembled() {
    let full_message = build_message(MSG_EVENT, 99, &[0]);
    let fragment_one = build_fragment_packet(7, 2, 0, full_message.len(), 0, &full_message[..2]);
    let fragment_two = build_fragment_packet(7, 2, 1, full_message.len(), 2, &full_message[2..]);
    let mut parser = PhotonParser::new();
    assert!(
        parser
            .receive_packet(&fragment_one)
            .expect("fragment 1")
            .messages
            .is_empty()
    );
    let report = parser.receive_packet(&fragment_two).expect("fragment 2");
    assert_eq!(report.messages.len(), 1);
    assert_eq!(report.messages[0].kind, MessageKind::Event { code: 99 });
}

#[test]
fn fragment_reassembly_is_bounded() {
    let mut parser = PhotonParser::new();
    for sequence in 0..256u32 {
        let packet = build_fragment_packet(sequence, 2, 0, 20, 0, &[0; 10]);
        parser.receive_packet(&packet).expect("fragment");
    }
    assert!(parser.fragment_stats().pending <= 64);
}

#[test]
fn rejects_oversized_fragment_total_length() {
    let mut parser = PhotonParser::new();
    let packet = build_fragment_packet(1, 2, 0, (8 << 20) + 1, 0, &[0; 10]);
    parser.receive_packet(&packet).expect("fragment");
    assert_eq!(parser.fragment_stats().pending, 0);
    assert_eq!(parser.fragment_stats().rejected_total_length, 1);
}

#[test]
fn validates_crc_and_encrypted_packets() {
    let mut crc_input = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_REQUEST, 1, &[0]),
    )]);
    crc_input[2] = FLAG_CRC_ENABLED;
    crc_input.splice(12..12, [0, 0, 0, 0]);
    let crc = calculate_crc(&crc_input);
    let mut crc_packet = crc_input;
    crc_packet[12..16].copy_from_slice(&crc.to_be_bytes());
    let mut parser = PhotonParser::new();
    assert_eq!(
        parser
            .receive_packet(&crc_packet)
            .expect("crc packet")
            .messages
            .len(),
        1
    );

    let mut encrypted = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_REQUEST, 1, &[0]),
    )]);
    encrypted[2] = FLAG_ENCRYPTED;
    let report = parser.receive_packet(&encrypted).expect("encrypted");
    assert_eq!(report.encrypted_frames, 1);
    assert!(report.messages.is_empty());
}

#[test]
fn rejects_bad_crc_and_truncated_frames() {
    let mut packet = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_REQUEST, 1, &[0]),
    )]);
    packet[2] = FLAG_CRC_ENABLED;
    packet.splice(12..12, 0u32.to_be_bytes());
    let mut parser = PhotonParser::new();
    let error = parser.receive_packet(&packet).expect_err("bad crc");
    assert!(matches!(error, PhotonError::CrcMismatch { .. }));

    let error = parser.receive_packet(&[0; 4]).expect_err("truncated");
    assert!(matches!(error, PhotonError::Truncated { .. }));
}

#[test]
fn coalesced_packets_are_split_by_identity() {
    let packet_one = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_EVENT, 1, &[0]),
    )]);
    let packet_two = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_EVENT, 2, &[0]),
    )]);
    let mut payload = packet_one;
    payload.extend_from_slice(&packet_two);
    let mut parser = PhotonParser::new();
    let report = parser.receive_packet(&payload).expect("coalesced");
    assert_eq!(report.messages.len(), 2);
}

#[test]
fn trailing_padding_does_not_discard_first_packet() {
    let mut packet = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_EVENT, 1, &[0]),
    )]);
    // Ethernet frames are padded to a 60-byte minimum; the captured UDP payload
    // can therefore carry trailing bytes after the Photon packet.
    packet.extend_from_slice(&[0u8; 6]);
    let mut parser = PhotonParser::new();
    let report = parser.receive_packet(&packet).expect("tolerant of padding");
    assert_eq!(report.messages.len(), 1);
}

/// L3.2: a packet identity change is reported, and `reset()` clears the
/// partially assembled fragments (a connection change discards them).
#[test]
fn a_new_challenge_is_reported_and_reset_clears_the_fragment_cache() {
    let mut parser = PhotonParser::new();
    let first = build_fragment_packet(7, 2, 0, 64, 0, &[1u8; 4]);
    let report = parser.receive_packet(&first).expect("first fragment");
    assert_eq!(
        report.identity.map(|identity| identity.challenge),
        Some(0x0102_0304)
    );
    assert_eq!(parser.fragment_stats().pending, 1);

    // A socket reset changes the challenge; the parser reports the new
    // identity so the consumer can detect it without re-parsing.
    let mut second = build_packet(&[build_command(
        CMD_SEND_RELIABLE,
        &build_message(MSG_EVENT, 1, &[0]),
    )]);
    second[8..12].copy_from_slice(&0x0203_0405u32.to_be_bytes());
    let report = parser.receive_packet(&second).expect("second connection");
    assert_eq!(
        report.identity.map(|identity| identity.challenge),
        Some(0x0203_0405)
    );
    assert_eq!(parser.reset(), 1, "the stale fragment is dropped");
    assert_eq!(parser.fragment_stats().pending, 0);
}

#[test]
fn debug_formatting_is_bounded() {
    let mut params = BTreeMap::new();
    params.insert(1, Value::ByteArray(vec![0; 40]));
    params.insert(2, Value::String("x".repeat(300)));
    let text = format_params(&params);
    assert!(text.contains("00×40"));
    assert!(text.contains("len=300"));
}
