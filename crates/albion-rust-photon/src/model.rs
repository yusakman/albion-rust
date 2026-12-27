use std::collections::BTreeMap;
use std::fmt;

use thiserror::Error;

pub const PHOTON_HEADER_LENGTH: usize = 12;
pub const COMMAND_HEADER_LENGTH: usize = 12;
pub const FRAGMENT_HEADER_LENGTH: usize = 20;

pub const CMD_DISCONNECT: u8 = 4;
pub const CMD_SEND_RELIABLE: u8 = 6;
pub const CMD_SEND_UNRELIABLE: u8 = 7;
pub const CMD_SEND_FRAGMENT: u8 = 8;

pub const MSG_REQUEST: u8 = 2;
pub const MSG_RESPONSE: u8 = 3;
pub const MSG_EVENT: u8 = 4;
pub const MSG_RESPONSE_ALT: u8 = 7;
pub const MSG_ENCRYPTED: u8 = 131;

pub const FLAG_ENCRYPTED: u8 = 1;
pub const FLAG_CRC_ENABLED: u8 = 0xCC;
pub const CRC_FIELD_LENGTH: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum PhotonError {
    #[error("truncated packet: needed {needed} bytes at offset {offset}, have {available}")]
    Truncated {
        offset: usize,
        needed: usize,
        available: usize,
    },
    #[error("invalid command length {length} at offset {offset}")]
    InvalidCommandLength { offset: usize, length: usize },
    #[error("packet has zero commands at offset {offset}")]
    ZeroCommands { offset: usize },
    #[error("CRC mismatch: expected 0x{expected:08x}, got 0x{actual:08x}")]
    CrcMismatch { expected: u32, actual: u32 },
    #[error("invalid compressed varint at offset {offset}")]
    InvalidVarint { offset: usize },
    #[error("invalid string length {length} at offset {offset}")]
    InvalidStringLength { offset: usize, length: usize },
    #[error("invalid collection length {length} at offset {offset}")]
    InvalidCollectionLength { offset: usize, length: usize },
    #[error("invalid fragment length {length} at offset {offset}")]
    InvalidFragmentLength { offset: usize, length: usize },
    #[error("invalid fragment total length {length}")]
    InvalidFragmentTotalLength { length: usize },
    #[error("unsupported Protocol18 type 0x{type_code:02x} at offset {offset}")]
    UnknownType { type_code: u8, offset: usize },
    #[error("invalid custom type payload at offset {offset}")]
    InvalidCustomPayload { offset: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct PacketIdentity {
    pub peer_id: i16,
    pub challenge: i32,
}

/// Connection key of a Photon stream: the server-issued challenge only.
///
/// The header `peerId` is per-direction: the client's datagrams carry the
/// negotiated peer id while the server's carry `0`, so it flips on every
/// direction change inside one connection (`peer 0 <-> 9555`). The `challenge`
/// stays constant for the life of a socket and changes only when the
/// connection is re-established after a zone change, which is the event the
/// decoder must reset for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConnectionId {
    pub challenge: i32,
}

impl PacketIdentity {
    /// The connection this packet belongs to (its challenge).
    #[must_use]
    pub fn connection(self) -> Option<ConnectionId> {
        (self.challenge != 0).then_some(ConnectionId {
            challenge: self.challenge,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketHeader {
    pub identity: PacketIdentity,
    pub flags: u8,
    pub command_count: u8,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageKind {
    Request {
        operation_code: u8,
    },
    Response {
        operation_code: u8,
        return_code: i16,
        debug_message: String,
    },
    Event {
        code: u8,
    },
    Encrypted,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PhotonMessage {
    pub kind: MessageKind,
    pub params: BTreeMap<u8, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct FrameSummary {
    pub header: PacketHeader,
    pub command_count: usize,
    pub messages: Vec<PhotonMessage>,
    pub encrypted_frames: usize,
    pub crc_valid: Option<bool>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Byte(u8),
    Int16(i16),
    Int32(i32),
    Int64(i64),
    Float32(f32),
    Float64(f64),
    String(String),
    Bytes(Vec<u8>),
    BoolArray(Vec<bool>),
    ByteArray(Vec<u8>),
    Int16Array(Vec<i16>),
    Float32Array(Vec<f32>),
    Float64Array(Vec<f64>),
    StringArray(Vec<String>),
    Array(Vec<Value>),
    Dictionary(Vec<(Value, Value)>),
    Custom {
        custom_id: u8,
        data: Vec<u8>,
    },
    OperationRequest {
        operation_code: u8,
        params: BTreeMap<u8, Value>,
    },
    OperationResponse {
        operation_code: u8,
        return_code: i16,
        debug_message: String,
        params: BTreeMap<u8, Value>,
    },
    EventData {
        code: u8,
        params: BTreeMap<u8, Value>,
    },
    UnknownType(u8),
}

impl Value {
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int16(value) => Some(i64::from(*value)),
            Self::Int32(value) => Some(i64::from(*value)),
            Self::Int64(value) => Some(*value),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Byte(value) => Some(u64::from(*value)),
            Self::Int16(value) => u64::try_from(*value).ok(),
            Self::Int32(value) => u64::try_from(*value).ok(),
            Self::Int64(value) => u64::try_from(*value).ok(),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(value) | Self::ByteArray(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Self::Array(value) => Some(value),
            _ => None,
        }
    }

    pub fn as_string_array(&self) -> Option<&[String]> {
        match self {
            Self::StringArray(value) => Some(value),
            _ => None,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&crate::debug_format::format_value(self, 0))
    }
}

pub use crate::debug_format::{debug_line, format_hex_compact, format_params, format_value};
