//! Generate the synthetic M2 fixture corpus and self-produced golden dumps.
//!
//! Run with `cargo run -p albion-rust-app --example gen_fixtures`. Writes
//! `tests/fixtures/m2/<name>.pcap` plus `<name>.debug.txt` canonical dumps.
//! Replace the golden files with Go `-debug` output via
//! `scripts/go-debug-diff.sh` once a real capture is available.

use std::path::Path;

use albion_rust_photon::{PhotonParser, calculate_crc};

const CMD_SEND_RELIABLE: u8 = 6;
const CMD_SEND_FRAGMENT: u8 = 8;
const MSG_REQUEST: u8 = 2;
const MSG_RESPONSE: u8 = 3;
const MSG_EVENT: u8 = 4;
const FLAG_CRC_ENABLED: u8 = 0xCC;
const FLAG_ENCRYPTED: u8 = 0x01;

const TYPE_BOOLEAN: u8 = 2;
const TYPE_SHORT: u8 = 4;
const TYPE_STRING: u8 = 7;
const TYPE_INT1: u8 = 11;
const TYPE_DICTIONARY: u8 = 20;
const TYPE_BOOL_TRUE: u8 = 28;
const TYPE_STRING_ARRAY: u8 = 0x40 | TYPE_STRING;
const TYPE_SHORT_ARRAY: u8 = 0x40 | TYPE_SHORT;
const TYPE_BOOL_ARRAY: u8 = 0x40 | TYPE_BOOLEAN;

fn main() -> std::io::Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("tests")
        .join("fixtures")
        .join("m2");
    std::fs::create_dir_all(&root)?;

    let mut count = 0usize;
    for fixture in fixtures() {
        write_fixture(&root, &fixture)?;
        count += 1;
    }
    println!("wrote {count} fixtures to {}", root.display());
    Ok(())
}

struct Fixture {
    name: &'static str,
    datagrams: Vec<Vec<u8>>,
}

fn fixtures() -> Vec<Fixture> {
    vec![
        Fixture {
            name: "request_event_response",
            datagrams: vec![packet(
                &[
                    reliable_command(MSG_REQUEST, &request(51, &request_params())),
                    reliable_command(MSG_EVENT, &event(77, &event_params())),
                    reliable_command(MSG_RESPONSE, &response(51, 0, &debug_response_body("ok"))),
                ],
                0x0102_0304,
            )],
        },
        Fixture {
            name: "typed_arrays",
            datagrams: vec![packet(
                &[reliable_command(
                    MSG_REQUEST,
                    &request(51, &typed_array_params()),
                )],
                0x0a0b_0c0d,
            )],
        },
        Fixture {
            name: "market_orders_response",
            datagrams: vec![packet(
                &[reliable_command(
                    MSG_RESPONSE,
                    &response(51, 0, &string_array_body(&["order-a", "order-b"])),
                )],
                0x1122_3344,
            )],
        },
        Fixture {
            name: "fragmented_event",
            datagrams: {
                let body = reliable(MSG_EVENT, &event(88, &event_params()));
                let split = body.len() / 2;
                vec![
                    packet(
                        &[fragment(7, 2, 0, body.len(), 0, &body[..split])],
                        0x7abc_def0,
                    ),
                    packet(
                        &[fragment(
                            7,
                            2,
                            1,
                            body.len(),
                            u32::try_from(split).unwrap(),
                            &body[split..],
                        )],
                        0x7abc_def0,
                    ),
                ]
            },
        },
        Fixture {
            name: "coalesced_events",
            datagrams: vec![{
                let first = packet(
                    &[reliable_command(MSG_EVENT, &event(11, &event_params()))],
                    0x0000_0001,
                );
                let second = packet(
                    &[reliable_command(MSG_EVENT, &event(22, &event_params()))],
                    0x0000_0001,
                );
                let mut datagram = first;
                datagram.extend_from_slice(&second);
                datagram
            }],
        },
        Fixture {
            name: "crc_valid",
            datagrams: vec![crc_packet(&[reliable_command(
                MSG_REQUEST,
                &request(51, &request_params()),
            )])],
        },
        Fixture {
            name: "encrypted",
            datagrams: vec![{
                let mut encrypted = packet(
                    &[reliable_command(
                        MSG_REQUEST,
                        &request(51, &request_params()),
                    )],
                    0x9999_0001,
                );
                encrypted[2] = FLAG_ENCRYPTED;
                encrypted
            }],
        },
    ]
}

fn write_fixture(root: &Path, fixture: &Fixture) -> std::io::Result<()> {
    let pcap_path = root.join(format!("{}.pcap", fixture.name));
    let frames: Vec<Vec<u8>> = fixture
        .datagrams
        .iter()
        .map(|payload| udp_frame(payload))
        .collect();
    std::fs::write(&pcap_path, build_pcap(&frames))?;

    let mut parser = PhotonParser::new();
    let mut lines = Vec::new();
    for payload in &fixture.datagrams {
        let report = parser
            .receive_packet(payload)
            .unwrap_or_else(|error| panic!("decode {} failed: {error}", fixture.name));
        for message in report.messages {
            lines.push(albion_rust_photon::debug_line(&message));
        }
    }
    let mut golden = String::from(
        "# synthetic albion-rust golden; regenerate from Go -debug via scripts/go-debug-diff.sh\n",
    );
    for line in &lines {
        golden.push_str(line.trim_end());
        golden.push('\n');
    }
    std::fs::write(root.join(format!("{}.debug.txt", fixture.name)), golden)?;
    Ok(())
}

fn request_params() -> Vec<u8> {
    table(&[
        param(0, TYPE_STRING, &str_value("T4_BAG")),
        param(255, TYPE_INT1, &[123]),
    ])
}

fn event_params() -> Vec<u8> {
    table(&[param(1, TYPE_INT1, &[5]), param(2, TYPE_BOOL_TRUE, &[])])
}

fn typed_array_params() -> Vec<u8> {
    let mut short_values = vec![5i16];
    short_values.extend(std::iter::repeat_n(0i16, 12));
    short_values.push(9);

    table(&[
        param(0, TYPE_STRING_ARRAY, &string_array_value(&["x", "y"])),
        param(1, TYPE_SHORT_ARRAY, &short_array_value(&short_values)),
        param(2, TYPE_BOOL_ARRAY, &bool_array_value(&[true, false, true])),
        param(3, TYPE_DICTIONARY, &dictionary_value()),
    ])
}

fn dictionary_value() -> Vec<u8> {
    let mut out = vec![TYPE_STRING, TYPE_INT1, 1];
    out.extend_from_slice(&str_value("k"));
    out.push(7);
    out
}

fn debug_response_body(debug: &str) -> Vec<u8> {
    let mut body = vec![TYPE_STRING];
    body.extend_from_slice(&str_value(debug));
    body.push(0);
    body
}

fn string_array_body(items: &[&str]) -> Vec<u8> {
    let mut body = vec![TYPE_STRING_ARRAY];
    body.extend_from_slice(&string_array_value(items));
    body
}

fn string_array_value(items: &[&str]) -> Vec<u8> {
    let mut out = varint(items.len() as u32);
    for item in items {
        out.extend_from_slice(&str_value(item));
    }
    out
}

fn short_array_value(values: &[i16]) -> Vec<u8> {
    let mut out = varint(values.len() as u32);
    for value in values {
        out.extend_from_slice(&value.to_le_bytes());
    }
    out
}

fn bool_array_value(values: &[bool]) -> Vec<u8> {
    let mut out = varint(values.len() as u32);
    let mut packed = vec![0u8; values.len().div_ceil(8)];
    for (index, value) in values.iter().enumerate() {
        if *value {
            packed[index / 8] |= 1 << (index % 8);
        }
    }
    out.extend_from_slice(&packed);
    out
}

fn request(operation_code: u8, params: &[u8]) -> Vec<u8> {
    let mut data = vec![operation_code];
    data.extend_from_slice(params);
    data
}

fn event(code: u8, params: &[u8]) -> Vec<u8> {
    let mut data = vec![code];
    data.extend_from_slice(params);
    data
}

fn response(operation_code: u8, return_code: i16, body: &[u8]) -> Vec<u8> {
    let mut data = vec![operation_code];
    data.extend_from_slice(&return_code.to_le_bytes());
    data.extend_from_slice(body);
    data
}

fn table(params: &[Vec<u8>]) -> Vec<u8> {
    let mut out = varint(params.len() as u32);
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

fn str_value(value: &str) -> Vec<u8> {
    let mut out = varint(value.len() as u32);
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

fn command(command_type: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![0u8; 12];
    out[0] = command_type;
    out[4..8].copy_from_slice(&u32::try_from(12 + payload.len()).unwrap().to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn reliable(message_type: u8, data: &[u8]) -> Vec<u8> {
    let mut payload = vec![0u8, message_type];
    payload.extend_from_slice(data);
    payload
}

fn reliable_command(message_type: u8, data: &[u8]) -> Vec<u8> {
    command(CMD_SEND_RELIABLE, &reliable(message_type, data))
}

fn fragment(
    start_sequence: u32,
    fragment_count: u32,
    fragment_number: u32,
    total_length: usize,
    fragment_offset: u32,
    data: &[u8],
) -> Vec<u8> {
    let mut payload = Vec::with_capacity(20 + data.len());
    payload.extend_from_slice(&start_sequence.to_be_bytes());
    payload.extend_from_slice(&fragment_count.to_be_bytes());
    payload.extend_from_slice(&fragment_number.to_be_bytes());
    payload.extend_from_slice(&u32::try_from(total_length).unwrap().to_be_bytes());
    payload.extend_from_slice(&fragment_offset.to_be_bytes());
    payload.extend_from_slice(data);
    command(CMD_SEND_FRAGMENT, &payload)
}

fn packet(commands: &[Vec<u8>], challenge: u32) -> Vec<u8> {
    let mut out = vec![0u8; 12];
    out[3] = u8::try_from(commands.len()).unwrap();
    out[8..12].copy_from_slice(&challenge.to_be_bytes());
    for command in commands {
        out.extend_from_slice(command);
    }
    out
}

fn crc_packet(commands: &[Vec<u8>]) -> Vec<u8> {
    let mut out = packet(commands, 0x0bad_f00d);
    out[2] = FLAG_CRC_ENABLED;
    out.splice(12..12, [0u8, 0, 0, 0]);
    let crc = calculate_crc(&out);
    out[12..16].copy_from_slice(&crc.to_be_bytes());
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
