use std::collections::{HashMap, VecDeque};

use crate::deserializer::Reader;
use crate::model::format_hex_compact;
use crate::model::{
    CMD_DISCONNECT, CMD_SEND_FRAGMENT, CMD_SEND_RELIABLE, CMD_SEND_UNRELIABLE,
    COMMAND_HEADER_LENGTH, CRC_FIELD_LENGTH, FLAG_CRC_ENABLED, FLAG_ENCRYPTED,
    FRAGMENT_HEADER_LENGTH, MSG_ENCRYPTED, MSG_EVENT, MSG_REQUEST, MSG_RESPONSE, MSG_RESPONSE_ALT,
    MessageKind, PHOTON_HEADER_LENGTH, PacketHeader, PacketIdentity, PhotonError, PhotonMessage,
    Value,
};

const MAX_PENDING_SEGMENTS: usize = 64;
const MAX_SEGMENT_TOTAL_LENGTH: usize = 8 << 20;

#[derive(Debug, Clone, PartialEq)]
pub struct ReceiveReport {
    pub messages: Vec<PhotonMessage>,
    pub encrypted_frames: usize,
    pub ignored_commands: usize,
    /// Header identity of the first packet in this datagram (used to detect a
    /// socket reset that a Join/cluster change cannot see). Compare
    /// [`PacketIdentity::connection`], not the whole identity: the header
    /// `peerId` differs by direction (`0` on server→client datagrams) and
    /// flips inside one connection.
    pub identity: Option<PacketIdentity>,
}

impl ReceiveReport {
    fn new() -> Self {
        Self {
            messages: Vec::new(),
            encrypted_frames: 0,
            ignored_commands: 0,
            identity: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FragmentStats {
    pub pending: usize,
    pub completed: u64,
    pub evicted: u64,
    pub rejected_total_length: u64,
    pub incomplete_writes: u64,
}

#[derive(Debug, Clone)]
struct SegmentedPackage {
    total_length: usize,
    bytes_written: usize,
    payload: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct PhotonParser {
    pending_segments: HashMap<u32, SegmentedPackage>,
    segment_order: VecDeque<u32>,
    completed_segments: u64,
    evicted_segments: u64,
    rejected_total_lengths: u64,
    incomplete_writes: u64,
}

impl Default for PhotonParser {
    fn default() -> Self {
        Self::new()
    }
}

impl PhotonParser {
    #[must_use]
    pub fn new() -> Self {
        Self {
            pending_segments: HashMap::new(),
            segment_order: VecDeque::new(),
            completed_segments: 0,
            evicted_segments: 0,
            rejected_total_lengths: 0,
            incomplete_writes: 0,
        }
    }

    #[must_use]
    pub fn fragment_stats(&self) -> FragmentStats {
        FragmentStats {
            pending: self.pending_segments.len(),
            completed: self.completed_segments,
            evicted: self.evicted_segments,
            rejected_total_length: self.rejected_total_lengths,
            incomplete_writes: self.incomplete_writes,
        }
    }

    /// Drop every partially assembled fragment (a connection or cluster change
    /// means their remaining pieces will never arrive), returning how many
    /// were dropped. The cumulative counters are kept.
    pub fn reset(&mut self) -> usize {
        let dropped = self.pending_segments.len();
        self.pending_segments.clear();
        self.segment_order.clear();
        dropped
    }

    pub fn receive_packet(&mut self, payload: &[u8]) -> Result<ReceiveReport, PhotonError> {
        if payload.len() < PHOTON_HEADER_LENGTH {
            return Err(PhotonError::Truncated {
                offset: 0,
                needed: PHOTON_HEADER_LENGTH,
                available: payload.len(),
            });
        }

        let identity = packet_identity(payload, 0)?;
        let (first_len, first_terminal) = packet_length(payload, 0)?;
        if first_terminal || first_len == payload.len() {
            return self.receive_single_packet(payload);
        }

        let mut ranges = vec![(0usize, first_len)];
        let mut offset = first_len;
        while offset < payload.len() {
            let (length, terminal) = match (
                packet_identity(payload, offset),
                packet_length(payload, offset),
            ) {
                (Ok(candidate), Ok((length, terminal)))
                    if candidate == identity && length != 0 && offset + length <= payload.len() =>
                {
                    (length, terminal)
                }
                // Trailing bytes that are not another same-identity Photon
                // packet (Ethernet padding, a partial next packet, FCS) must
                // not discard the valid first packet — stop splitting and
                // decode what we have.
                _ => break,
            };
            ranges.push((offset, length));
            offset += length;
            if terminal {
                break;
            }
        }

        let mut report = ReceiveReport::new();
        report.identity = Some(identity);
        for (range_offset, length) in ranges {
            let end = range_offset + length;
            let single = self.receive_single_packet(&payload[range_offset..end])?;
            report.messages.extend(single.messages);
            report.encrypted_frames += single.encrypted_frames;
            report.ignored_commands += single.ignored_commands;
        }
        Ok(report)
    }

    pub fn receive_single_packet(&mut self, payload: &[u8]) -> Result<ReceiveReport, PhotonError> {
        let identity = packet_identity(payload, 0)?;
        let flags = payload[2];
        let command_count = payload[3];
        let mut offset = PHOTON_HEADER_LENGTH;

        if flags == FLAG_ENCRYPTED {
            return Ok(ReceiveReport {
                messages: Vec::new(),
                encrypted_frames: 1,
                ignored_commands: usize::from(command_count),
                identity: Some(identity),
            });
        }

        if flags == FLAG_CRC_ENABLED {
            if payload.len() < PHOTON_HEADER_LENGTH + CRC_FIELD_LENGTH {
                return Err(PhotonError::Truncated {
                    offset: PHOTON_HEADER_LENGTH,
                    needed: CRC_FIELD_LENGTH,
                    available: payload.len().saturating_sub(PHOTON_HEADER_LENGTH),
                });
            }
            let crc = u32::from_be_bytes([
                payload[PHOTON_HEADER_LENGTH],
                payload[PHOTON_HEADER_LENGTH + 1],
                payload[PHOTON_HEADER_LENGTH + 2],
                payload[PHOTON_HEADER_LENGTH + 3],
            ]);
            let mut crc_payload = payload.to_vec();
            for byte in
                &mut crc_payload[PHOTON_HEADER_LENGTH..PHOTON_HEADER_LENGTH + CRC_FIELD_LENGTH]
            {
                *byte = 0;
            }
            let actual = calculate_crc(&crc_payload);
            if crc != actual {
                return Err(PhotonError::CrcMismatch {
                    expected: crc,
                    actual,
                });
            }
            offset += CRC_FIELD_LENGTH;
        }

        let _header = PacketHeader {
            identity,
            flags,
            command_count,
        };
        let mut report = ReceiveReport::new();
        report.identity = Some(identity);
        for _ in 0..command_count {
            let (next_offset, command_report) = self.handle_command(payload, offset)?;
            offset = next_offset;
            report.messages.extend(command_report.messages);
            report.encrypted_frames += command_report.encrypted_frames;
            report.ignored_commands += command_report.ignored_commands;
        }

        if offset != payload.len() {
            return Err(PhotonError::Truncated {
                offset,
                needed: payload.len().saturating_sub(offset),
                available: payload.len().saturating_sub(offset),
            });
        }
        Ok(report)
    }

    fn handle_command(
        &mut self,
        src: &[u8],
        offset: usize,
    ) -> Result<(usize, ReceiveReport), PhotonError> {
        available(src, offset, COMMAND_HEADER_LENGTH)?;
        let cmd_type = src[offset];
        let channel_id = src[offset + 1];
        let command_flags = src[offset + 2];
        let reserved = src[offset + 3];
        let cmd_len = u32::from_be_bytes([
            src[offset + 4],
            src[offset + 5],
            src[offset + 6],
            src[offset + 7],
        ]) as usize;
        let reliable_sequence = u32::from_be_bytes([
            src[offset + 8],
            src[offset + 9],
            src[offset + 10],
            src[offset + 11],
        ]);
        let _ = (channel_id, command_flags, reserved, reliable_sequence);

        if cmd_len < COMMAND_HEADER_LENGTH {
            return Err(PhotonError::InvalidCommandLength {
                offset: offset + 4,
                length: cmd_len,
            });
        }
        let payload_start = offset + COMMAND_HEADER_LENGTH;
        let payload_len = cmd_len - COMMAND_HEADER_LENGTH;
        available(src, payload_start, payload_len)?;

        let mut report = ReceiveReport::new();
        let next = match cmd_type {
            CMD_DISCONNECT => {
                report.ignored_commands += 1;
                payload_start + payload_len
            }
            CMD_SEND_UNRELIABLE => {
                if payload_len < 4 {
                    report.ignored_commands += 1;
                    payload_start + payload_len
                } else {
                    let (next, nested) =
                        self.handle_send_reliable(src, payload_start + 4, payload_len - 4)?;
                    if nested.messages.is_empty() {
                        report.ignored_commands += 1;
                    } else {
                        report.messages.extend(nested.messages);
                    }
                    next
                }
            }
            CMD_SEND_RELIABLE => {
                let (next, nested) = self.handle_send_reliable(src, payload_start, payload_len)?;
                report.messages.extend(nested.messages);
                report.encrypted_frames += nested.encrypted_frames;
                next
            }
            CMD_SEND_FRAGMENT => {
                let (next, nested) = self.handle_send_fragment(src, payload_start, payload_len)?;
                report.messages.extend(nested.messages);
                report.encrypted_frames += nested.encrypted_frames;
                report.ignored_commands += nested.ignored_commands;
                next
            }
            _ => {
                report.ignored_commands += 1;
                payload_start + payload_len
            }
        };
        Ok((next, report))
    }

    fn handle_send_reliable(
        &mut self,
        src: &[u8],
        offset: usize,
        cmd_len: usize,
    ) -> Result<(usize, ReceiveReport), PhotonError> {
        if cmd_len < 2 {
            return Ok((
                offset + cmd_len,
                ReceiveReport {
                    messages: Vec::new(),
                    encrypted_frames: 0,
                    ignored_commands: 1,
                    identity: None,
                },
            ));
        }
        available(src, offset, cmd_len)?;
        let signal_byte = src[offset];
        let msg_type = src[offset + 1];
        let _ = signal_byte;
        let data_start = offset + 2;
        let data_len = cmd_len - 2;
        if msg_type == MSG_ENCRYPTED {
            return Ok((
                data_start + data_len,
                ReceiveReport {
                    messages: Vec::new(),
                    encrypted_frames: 1,
                    ignored_commands: 0,
                    identity: None,
                },
            ));
        }
        let mut report = ReceiveReport::new();
        let data = &src[data_start..data_start + data_len];
        let message = match msg_type {
            MSG_REQUEST => self.dispatch_request(data)?,
            MSG_RESPONSE | MSG_RESPONSE_ALT => self.dispatch_response(data)?,
            MSG_EVENT => self.dispatch_event(data)?,
            _ => None,
        };
        if let Some(message) = message {
            report.messages.push(message);
        } else {
            report.ignored_commands += 1;
        }
        Ok((data_start + data_len, report))
    }

    fn dispatch_request(&self, data: &[u8]) -> Result<Option<PhotonMessage>, PhotonError> {
        if data.is_empty() {
            return Ok(None);
        }
        let operation_code = data[0];
        let params = Reader::new(&data[1..]).read_parameter_table()?;
        Ok(Some(PhotonMessage {
            kind: MessageKind::Request { operation_code },
            params,
        }))
    }

    fn dispatch_response(&self, data: &[u8]) -> Result<Option<PhotonMessage>, PhotonError> {
        if data.len() < 3 {
            return Ok(None);
        }
        let operation_code = data[0];
        let return_code = i16::from_le_bytes([data[1], data[2]]);
        let mut reader = Reader::new(&data[3..]);
        let mut debug_message = String::new();
        if !reader.is_empty() {
            let type_code = reader.read_u8()?;
            let value = reader.deserialize(type_code)?;
            match value {
                Value::String(value) => debug_message = value,
                Value::StringArray(value) => {
                    let mut params = std::collections::BTreeMap::new();
                    params.insert(0, Value::StringArray(value));
                    return Ok(Some(PhotonMessage {
                        kind: MessageKind::Response {
                            operation_code,
                            return_code,
                            debug_message: String::new(),
                        },
                        params,
                    }));
                }
                _ => {}
            }
        }
        let params = reader.read_parameter_table()?;
        Ok(Some(PhotonMessage {
            kind: MessageKind::Response {
                operation_code,
                return_code,
                debug_message,
            },
            params,
        }))
    }

    fn dispatch_event(&self, data: &[u8]) -> Result<Option<PhotonMessage>, PhotonError> {
        if data.is_empty() {
            return Ok(None);
        }
        let code = data[0];
        let params = Reader::new(&data[1..]).read_parameter_table()?;
        Ok(Some(PhotonMessage {
            kind: MessageKind::Event { code },
            params,
        }))
    }

    fn handle_send_fragment(
        &mut self,
        src: &[u8],
        offset: usize,
        cmd_len: usize,
    ) -> Result<(usize, ReceiveReport), PhotonError> {
        if cmd_len < FRAGMENT_HEADER_LENGTH {
            return Ok((
                offset + cmd_len,
                ReceiveReport {
                    messages: Vec::new(),
                    encrypted_frames: 0,
                    ignored_commands: 1,
                    identity: None,
                },
            ));
        }
        available(src, offset, FRAGMENT_HEADER_LENGTH)?;
        let start_seq = u32::from_be_bytes([
            src[offset],
            src[offset + 1],
            src[offset + 2],
            src[offset + 3],
        ]);
        let fragment_count = u32::from_be_bytes([
            src[offset + 4],
            src[offset + 5],
            src[offset + 6],
            src[offset + 7],
        ]);
        let fragment_number = u32::from_be_bytes([
            src[offset + 8],
            src[offset + 9],
            src[offset + 10],
            src[offset + 11],
        ]);
        let total_len = u32::from_be_bytes([
            src[offset + 12],
            src[offset + 13],
            src[offset + 14],
            src[offset + 15],
        ]) as usize;
        let fragment_offset = u32::from_be_bytes([
            src[offset + 16],
            src[offset + 17],
            src[offset + 18],
            src[offset + 19],
        ]) as usize;
        let _ = (fragment_count, fragment_number);

        let payload_start = offset + FRAGMENT_HEADER_LENGTH;
        let fragment_len = cmd_len - FRAGMENT_HEADER_LENGTH;
        if fragment_len == 0 {
            return Ok((
                payload_start,
                ReceiveReport {
                    messages: Vec::new(),
                    encrypted_frames: 0,
                    ignored_commands: 1,
                    identity: None,
                },
            ));
        }
        available(src, payload_start, fragment_len)?;
        let end = payload_start + fragment_len;
        let semantic_end = fragment_offset.checked_add(fragment_len).ok_or(
            PhotonError::InvalidFragmentLength {
                offset: fragment_offset,
                length: fragment_len,
            },
        )?;

        if !self.pending_segments.contains_key(&start_seq) {
            if total_len == 0 || total_len > MAX_SEGMENT_TOTAL_LENGTH {
                self.rejected_total_lengths += 1;
                return Ok((
                    end,
                    ReceiveReport {
                        messages: Vec::new(),
                        encrypted_frames: 0,
                        ignored_commands: 1,
                        identity: None,
                    },
                ));
            }
            if self.pending_segments.len() >= MAX_PENDING_SEGMENTS {
                self.evict_oldest_segment();
            }
            self.segment_order.push_back(start_seq);
            self.pending_segments.insert(
                start_seq,
                SegmentedPackage {
                    total_length: total_len,
                    bytes_written: 0,
                    payload: vec![0; total_len],
                },
            );
        }

        let mut completed = None;
        if let Some(segment) = self.pending_segments.get_mut(&start_seq) {
            if semantic_end > segment.payload.len() || fragment_offset > segment.payload.len() {
                self.incomplete_writes += 1;
            } else {
                segment.payload[fragment_offset..semantic_end]
                    .copy_from_slice(&src[payload_start..end]);
            }
            segment.bytes_written = segment.bytes_written.saturating_add(fragment_len);
            if segment.bytes_written >= segment.total_length {
                completed = Some(segment.payload.clone());
            }
        }
        let mut report = ReceiveReport::new();
        if let Some(payload) = completed {
            self.pending_segments.remove(&start_seq);
            self.completed_segments += 1;
            self.prune_segment_order();
            let (_, nested) = self.handle_send_reliable(&payload, 0, payload.len())?;
            report.messages = nested.messages;
            report.encrypted_frames = nested.encrypted_frames;
            report.ignored_commands = nested.ignored_commands;
        }
        Ok((end, report))
    }

    fn evict_oldest_segment(&mut self) {
        while let Some(oldest) = self.segment_order.pop_front() {
            if self.pending_segments.remove(&oldest).is_some() {
                self.evicted_segments += 1;
                return;
            }
        }
    }

    fn prune_segment_order(&mut self) {
        while self
            .segment_order
            .front()
            .is_some_and(|sequence| !self.pending_segments.contains_key(sequence))
        {
            self.segment_order.pop_front();
        }
    }
}

pub fn packet_identity(payload: &[u8], offset: usize) -> Result<PacketIdentity, PhotonError> {
    available(payload, offset, PHOTON_HEADER_LENGTH)?;
    let peer_id = i16::from_be_bytes([payload[offset], payload[offset + 1]]);
    let challenge = i32::from_be_bytes([
        payload[offset + 8],
        payload[offset + 9],
        payload[offset + 10],
        payload[offset + 11],
    ]);
    Ok(PacketIdentity { peer_id, challenge })
}

pub fn packet_header(payload: &[u8]) -> Result<PacketHeader, PhotonError> {
    available(payload, 0, PHOTON_HEADER_LENGTH)?;
    Ok(PacketHeader {
        identity: packet_identity(payload, 0)?,
        flags: payload[2],
        command_count: payload[3],
    })
}

pub fn packet_length(payload: &[u8], offset: usize) -> Result<(usize, bool), PhotonError> {
    available(payload, offset, PHOTON_HEADER_LENGTH)?;
    let flags = payload[offset + 2];
    if flags == FLAG_ENCRYPTED {
        return Ok((payload.len() - offset, true));
    }
    let header_len = if flags == FLAG_CRC_ENABLED {
        PHOTON_HEADER_LENGTH + CRC_FIELD_LENGTH
    } else {
        PHOTON_HEADER_LENGTH
    };
    available(payload, offset, header_len)?;
    let command_count = usize::from(payload[offset + 3]);
    if command_count == 0 {
        return Err(PhotonError::ZeroCommands { offset: offset + 3 });
    }
    let mut command_offset = offset + header_len;
    for _ in 0..command_count {
        available(payload, command_offset, COMMAND_HEADER_LENGTH)?;
        let command_len = u32::from_be_bytes([
            payload[command_offset + 4],
            payload[command_offset + 5],
            payload[command_offset + 6],
            payload[command_offset + 7],
        ]) as usize;
        if command_len < COMMAND_HEADER_LENGTH {
            return Err(PhotonError::InvalidCommandLength {
                offset: command_offset + 4,
                length: command_len,
            });
        }
        available(payload, command_offset, command_len)?;
        command_offset += command_len;
    }
    let length = command_offset - offset;
    if length < header_len {
        return Err(PhotonError::ZeroCommands { offset: offset + 3 });
    }
    Ok((length, false))
}

pub fn calculate_crc(data: &[u8]) -> u32 {
    const KEY: u32 = 3_988_292_384;
    let mut result = u32::MAX;
    for &byte in data {
        result ^= u32::from(byte);
        for _ in 0..8 {
            if result & 1 != 0 {
                result = (result >> 1) ^ KEY;
            } else {
                result >>= 1;
            }
        }
    }
    result
}

fn available(src: &[u8], offset: usize, count: usize) -> Result<(), PhotonError> {
    if offset > src.len() || src.len() - offset < count {
        return Err(PhotonError::Truncated {
            offset,
            needed: count,
            available: src.len().saturating_sub(offset),
        });
    }
    Ok(())
}

pub fn dump_frame(payload: &[u8]) -> Result<String, PhotonError> {
    let header = packet_header(payload)?;
    let report = PhotonParser::new().receive_packet(payload)?;
    let mut out = format!(
        "peer_id={} challenge={} flags=0x{:02x} commands={} encrypted_frames={}",
        header.identity.peer_id,
        header.identity.challenge,
        header.flags,
        header.command_count,
        report.encrypted_frames
    );
    for message in report.messages {
        out.push('\n');
        out.push_str(&crate::model::debug_line(&message));
    }
    Ok(out)
}

#[must_use]
pub fn dump_messages(messages: &[PhotonMessage]) -> String {
    messages
        .iter()
        .map(crate::model::debug_line)
        .collect::<Vec<_>>()
        .join("\n")
}

#[must_use]
pub fn summarize_hex(data: &[u8]) -> String {
    format_hex_compact(data)
}
