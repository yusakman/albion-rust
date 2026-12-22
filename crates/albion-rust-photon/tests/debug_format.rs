use std::collections::BTreeMap;

use albion_rust_photon::{
    MessageKind, PhotonMessage, Value, debug_line, format_params, format_value,
};

fn params(entries: &[(u8, Value)]) -> BTreeMap<u8, Value> {
    entries.iter().cloned().collect()
}

#[test]
fn empty_byte_slice_is_go_style() {
    assert_eq!(format_value(&Value::ByteArray(Vec::new()), 0), "[]byte{}");
}

#[test]
fn byte_slice_collapses_zero_runs() {
    let mut data = vec![0u8; 40];
    data.extend_from_slice(&[0xab, 0xcd]);
    assert_eq!(
        format_value(&Value::ByteArray(data), 0),
        "[]byte(len=42) 00×40abcd"
    );
}

#[test]
fn numeric_slice_collapses_long_zero_runs() {
    let mut values = vec![1i16];
    values.extend(std::iter::repeat_n(0i16, 50));
    values.push(2);
    assert_eq!(format_value(&Value::Int16Array(values), 0), "[1 …(50×0) 2]");
}

#[test]
fn numeric_slice_keeps_short_zero_runs() {
    let values = vec![1i16, 0, 0, 2];
    assert_eq!(format_value(&Value::Int16Array(values), 0), "[1 0 0 2]");
}

#[test]
fn string_array_uses_space_separators() {
    let values = vec!["x".to_string(), "y".to_string()];
    assert_eq!(
        format_value(&Value::StringArray(values), 0),
        "[\"x\" \"y\"]"
    );
}

#[test]
fn bool_array_is_unquoted_and_spaced() {
    let values = vec![true, false, true];
    assert_eq!(
        format_value(&Value::BoolArray(values), 0),
        "[true false true]"
    );
}

#[test]
fn long_strings_are_truncated_with_length_marker() {
    let text = format_value(&Value::String("x".repeat(300)), 0);
    assert!(text.contains("…(len=300)"), "got: {text}");
    assert!(text.starts_with('"'));
}

#[test]
fn empty_sequence_is_brackets() {
    assert_eq!(format_value(&Value::Array(Vec::new()), 0), "[]");
    assert_eq!(format_value(&Value::Dictionary(Vec::new()), 0), "{}");
}

#[test]
fn debug_line_injects_code_params() {
    let request = PhotonMessage {
        kind: MessageKind::Request { operation_code: 51 },
        params: params(&[(0, Value::String("T4_BAG".to_string()))]),
    };
    assert_eq!(
        debug_line(&request),
        "OperationRequest: [51] - 0:\"T4_BAG\" 253:51"
    );

    let event = PhotonMessage {
        kind: MessageKind::Event { code: 77 },
        params: BTreeMap::new(),
    };
    assert_eq!(debug_line(&event), "EventDataType: [77] - 252:77");

    let response = PhotonMessage {
        kind: MessageKind::Response {
            operation_code: 51,
            return_code: 0,
            debug_message: String::new(),
        },
        params: params(&[(0, Value::Int32(7))]),
    };
    assert_eq!(
        debug_line(&response),
        "OperationResponse: [51] - 0:7 253:51"
    );
}

#[test]
fn params_are_sorted_by_key() {
    let map = params(&[(9, Value::Int32(9)), (1, Value::Int32(1))]);
    assert_eq!(format_params(&map), "1:1 9:9");
}
