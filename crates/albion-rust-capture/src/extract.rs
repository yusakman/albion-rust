use std::net::IpAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use etherparse::{NetSlice, SlicedPacket, TransportSlice};

use crate::{CaptureError, Datagram, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LinkKind {
    Ethernet,
    RawIp,
    LinuxSll,
}

fn link_kind(data: &[u8]) -> LinkKind {
    if data.len() >= 14 && data[12] == 0x08 && (data[13] == 0x00 || data[13] == 0x60) {
        return LinkKind::Ethernet;
    }
    if data.len() >= 16 {
        let ethertype = u16::from_be_bytes([data[14], data[15]]);
        if ethertype == 0x0800 || ethertype == 0x86DD {
            return LinkKind::LinuxSll;
        }
    }
    match data.first().map(|b| b >> 4) {
        Some(4 | 6) => LinkKind::RawIp,
        _ => LinkKind::Ethernet,
    }
}

fn slice_packet(data: &[u8]) -> Result<SlicedPacket<'_>> {
    let result = match link_kind(data) {
        LinkKind::Ethernet => SlicedPacket::from_ethernet(data),
        LinkKind::RawIp => SlicedPacket::from_ip(data),
        LinkKind::LinuxSll => SlicedPacket::from_linux_sll(data),
    };
    result.map_err(|e| CaptureError::Extraction(format!("slice packet: {e:?}")))
}

pub fn extract_datagram(data: &[u8]) -> Result<Datagram> {
    let sliced = slice_packet(data)?;
    let (src_ip, dst_ip) = net_ips(sliced.net.as_ref())?;
    let Some(TransportSlice::Udp(udp)) = sliced.transport else {
        return Err(CaptureError::Extraction("not a UDP packet".to_string()));
    };

    Ok(Datagram {
        captured_at: SystemTime::now(),
        src_ip,
        dst_ip,
        src_port: udp.source_port(),
        dst_port: udp.destination_port(),
        payload: udp.payload().to_vec(),
        wire_len: u32::try_from(data.len()).unwrap_or(u32::MAX),
    })
}

pub fn extract_datagram_with_timestamp(data: &[u8], captured_at: SystemTime) -> Result<Datagram> {
    let mut datagram = extract_datagram(data)?;
    datagram.captured_at = captured_at;
    Ok(datagram)
}

pub fn net_ips(net: Option<&NetSlice<'_>>) -> Result<(IpAddr, IpAddr)> {
    match net {
        Some(NetSlice::Ipv4(ipv4)) => Ok((
            IpAddr::V4(ipv4.header().source_addr()),
            IpAddr::V4(ipv4.header().destination_addr()),
        )),
        Some(NetSlice::Ipv6(ipv6)) => Ok((
            IpAddr::V6(ipv6.header().source_addr()),
            IpAddr::V6(ipv6.header().destination_addr()),
        )),
        _ => Err(CaptureError::Extraction("not an IP packet".to_string())),
    }
}

pub fn pcap_time_to_system(time_secs: u32, time_micros: u32) -> SystemTime {
    let offset = Duration::from_secs(u64::from(time_secs))
        .saturating_add(Duration::from_micros(u64::from(time_micros)));
    UNIX_EPOCH.checked_add(offset).unwrap_or(UNIX_EPOCH)
}

#[cfg(feature = "live")]
pub fn pcap_packet_to_datagram(packet: &pcap::Packet<'_>) -> Result<Option<Datagram>> {
    let captured_at = pcap_time_to_system(
        packet.header.ts.tv_sec as u32,
        packet.header.ts.tv_usec as u32,
    );
    match extract_datagram_with_timestamp(packet.data, captured_at) {
        Ok(datagram) => Ok(Some(datagram)),
        Err(CaptureError::Extraction(_)) => Ok(None),
        Err(e) => Err(e),
    }
}
