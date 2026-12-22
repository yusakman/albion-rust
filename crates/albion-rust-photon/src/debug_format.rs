//! Debug formatting for decoded Photon values and messages.
//!
//! This mirrors the MIT `ao-data/albiondata-client` `client/debug_format.go`
//! and the debug lines emitted from `client/listener.go`. The canonical line
//! form intentionally drops the human-readable operation/event *name* (which
//! we do not tabulate yet) so the output can be diffed against the Go client's
//! `-debug` dump after that name token is stripped. See `docs/DEVIATIONS.md`.

use std::collections::BTreeMap;

use crate::model::{MessageKind, PhotonMessage, Value};

const DEBUG_MAX_DEPTH: usize = 5;
const DEBUG_MIN_ZERO_RUN: usize = 10;
const DEBUG_MAX_STRING: usize = 240;
const DEBUG_MAX_HEX_BYTES: usize = 512;
const PARAM_OPERATION_CODE: u8 = 253;
const PARAM_EVENT_CODE: u8 = 252;

#[must_use]
pub fn format_params(params: &BTreeMap<u8, Value>) -> String {
    params
        .iter()
        .map(|(key, value)| format!("{key}:{}", format_value(value, 0)))
        .collect::<Vec<_>>()
        .join(" ")
}

#[must_use]
pub fn format_value(value: &Value, depth: usize) -> String {
    if depth > DEBUG_MAX_DEPTH {
        return "…".to_string();
    }
    match value {
        Value::Null => "nil".to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Byte(value) => value.to_string(),
        Value::Int16(value) => value.to_string(),
        Value::Int32(value) => value.to_string(),
        Value::Int64(value) => value.to_string(),
        Value::Float32(value) => format_float(f64::from(*value)),
        Value::Float64(value) => format_float(*value),
        Value::String(value) => format_string(value),
        Value::Bytes(value) | Value::ByteArray(value) => format_bytes(value),
        Value::BoolArray(values) => {
            format_sequence(values.iter().map(|value| (false, value.to_string())))
        }
        Value::Int16Array(values) => {
            format_sequence(values.iter().map(|value| (*value == 0, value.to_string())))
        }
        Value::Float32Array(values) => format_sequence(
            values
                .iter()
                .map(|value| (*value == 0.0, format_float(f64::from(*value)))),
        ),
        Value::Float64Array(values) => format_sequence(
            values
                .iter()
                .map(|value| (*value == 0.0, format_float(*value))),
        ),
        Value::StringArray(values) => {
            format_sequence(values.iter().map(|value| (false, format_string(value))))
        }
        Value::Array(values) => format_sequence(
            values
                .iter()
                .map(|value| (is_numeric_zero(value), format_value(value, depth + 1))),
        ),
        Value::Dictionary(entries) => format_map(entries, depth),
        Value::Custom { custom_id, data } => {
            format!("{{type:{custom_id} data:{}}}", format_bytes(data))
        }
        Value::OperationRequest {
            operation_code,
            params,
        } => format!(
            "{{operationCode:{operation_code} parameters:{}}}",
            format_params(params)
        ),
        Value::OperationResponse {
            operation_code,
            return_code,
            debug_message,
            params,
        } => format!(
            "{{debugMessage:{debug_message:?} operationCode:{operation_code} parameters:{} returnCode:{return_code}}}",
            format_params(params)
        ),
        Value::EventData { code, params } => {
            format!("{{code:{code} parameters:{}}}", format_params(params))
        }
        Value::UnknownType(type_code) => format!("ERROR - unknown type 0x{type_code:02X}"),
    }
}

#[must_use]
pub fn debug_line(message: &PhotonMessage) -> String {
    match &message.kind {
        MessageKind::Request { operation_code } => {
            let params = with_code(&message.params, PARAM_OPERATION_CODE, *operation_code);
            format!(
                "OperationRequest: [{}] - {}",
                operation_code,
                format_params(&params)
            )
        }
        MessageKind::Response { operation_code, .. } => {
            let params = with_code(&message.params, PARAM_OPERATION_CODE, *operation_code);
            format!(
                "OperationResponse: [{}] - {}",
                operation_code,
                format_params(&params)
            )
        }
        MessageKind::Event { code } => {
            let params = with_code(&message.params, PARAM_EVENT_CODE, *code);
            format!("EventDataType: [{}] - {}", code, format_params(&params))
        }
        MessageKind::Encrypted => "Encrypted".to_string(),
    }
}

fn with_code(params: &BTreeMap<u8, Value>, key: u8, code: u8) -> BTreeMap<u8, Value> {
    let mut params = params.clone();
    params
        .entry(key)
        .or_insert_with(|| Value::Int32(i32::from(code)));
    params
}

fn format_float(value: f64) -> String {
    format!("{value}")
}

fn format_string(value: &str) -> String {
    if value.len() <= DEBUG_MAX_STRING {
        return format!("{value:?}");
    }
    let end = floor_char_boundary(value, DEBUG_MAX_STRING);
    format!("{:?}…(len={})", &value[..end], value.len())
}

fn floor_char_boundary(value: &str, index: usize) -> usize {
    if index >= value.len() {
        return value.len();
    }
    let mut end = index;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    end
}

fn format_bytes(data: &[u8]) -> String {
    if data.is_empty() {
        return "[]byte{}".to_string();
    }
    if data.len() > DEBUG_MAX_HEX_BYTES {
        format!(
            "[]byte(len={}) {}…(shown={})",
            data.len(),
            format_hex_compact(&data[..DEBUG_MAX_HEX_BYTES]),
            DEBUG_MAX_HEX_BYTES
        )
    } else {
        format!("[]byte(len={}) {}", data.len(), format_hex_compact(data))
    }
}

#[must_use]
pub fn format_hex_compact(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len() * 2);
    let mut zeros = 0usize;
    for &byte in data {
        if byte == 0 {
            zeros += 1;
            continue;
        }
        flush_hex_zeros(&mut out, &mut zeros);
        out.push_str(&format!("{byte:02x}"));
    }
    flush_hex_zeros(&mut out, &mut zeros);
    out
}

fn flush_hex_zeros(out: &mut String, zeros: &mut usize) {
    let count = *zeros;
    *zeros = 0;
    if count == 0 {
        return;
    }
    if count >= 4 {
        out.push_str(&format!("00×{count}"));
    } else {
        for _ in 0..count {
            out.push_str("00");
        }
    }
}

fn format_sequence<I>(items: I) -> String
where
    I: IntoIterator<Item = (bool, String)>,
{
    let mut out = String::from("[");
    let mut wrote = false;
    let mut zeros = 0usize;
    for (is_zero, text) in items {
        if is_zero {
            zeros += 1;
            continue;
        }
        flush_zero_run(&mut out, &mut zeros, &mut wrote);
        if wrote {
            out.push(' ');
        }
        out.push_str(&text);
        wrote = true;
    }
    flush_zero_run(&mut out, &mut zeros, &mut wrote);
    out.push(']');
    out
}

fn flush_zero_run(out: &mut String, zeros: &mut usize, wrote: &mut bool) {
    let count = *zeros;
    *zeros = 0;
    if count == 0 {
        return;
    }
    if count < DEBUG_MIN_ZERO_RUN {
        for _ in 0..count {
            if *wrote {
                out.push(' ');
            }
            out.push('0');
            *wrote = true;
        }
    } else {
        if *wrote {
            out.push(' ');
        }
        out.push_str(&format!("…({count}×0)"));
        *wrote = true;
    }
}

fn format_map(entries: &[(Value, Value)], depth: usize) -> String {
    if entries.is_empty() {
        return "{}".to_string();
    }
    let body = entries
        .iter()
        .map(|(key, value)| {
            format!(
                "{}:{}",
                format_value(key, depth + 1),
                format_value(value, depth + 1)
            )
        })
        .collect::<Vec<_>>()
        .join(" ");
    format!("{{{body}}}")
}

fn is_numeric_zero(value: &Value) -> bool {
    match value {
        Value::Byte(value) => *value == 0,
        Value::Int16(value) => *value == 0,
        Value::Int32(value) => *value == 0,
        Value::Int64(value) => *value == 0,
        Value::Float32(value) => *value == 0.0,
        Value::Float64(value) => *value == 0.0,
        _ => false,
    }
}
