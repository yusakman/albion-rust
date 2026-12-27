//! Photon framing and Protocol18 deserialization for Albion Rust.
//!
//! This crate is a Rust port of the MIT-licensed `ao-data/albiondata-client`
//! Photon parser and Protocol18 deserializer semantics. The parser accepts
//! raw UDP/TCP datagrams, reassembles fragments, validates CRC-enabled
//! packets, and returns typed Albion messages for the protocol layer.

pub mod debug_format;
pub mod deserializer;
pub mod model;
pub mod parser;

pub use debug_format::{debug_line, format_hex_compact, format_params, format_value};
pub use deserializer::{deserialize_parameter_table, deserialize_value};
pub use model::{
    CMD_DISCONNECT, CMD_SEND_FRAGMENT, CMD_SEND_RELIABLE, CMD_SEND_UNRELIABLE,
    COMMAND_HEADER_LENGTH, ConnectionId, FLAG_CRC_ENABLED, FLAG_ENCRYPTED, FRAGMENT_HEADER_LENGTH,
    MSG_ENCRYPTED, MSG_EVENT, MSG_REQUEST, MSG_RESPONSE, MSG_RESPONSE_ALT, MessageKind,
    PHOTON_HEADER_LENGTH, PacketHeader, PacketIdentity, PhotonError, PhotonMessage, Value,
};
pub use parser::{
    FragmentStats, PhotonParser, ReceiveReport, calculate_crc, dump_frame, dump_messages,
    packet_header, packet_identity, packet_length, summarize_hex,
};

pub fn self_check() {
    let _ = calculate_crc(&[1, 2, 3]);
}

pub type Result<T> = std::result::Result<T, PhotonError>;
