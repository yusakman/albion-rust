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

/// Ethernet II EtherType values, including the 802.1Q/802.1ad VLAN tags that
/// appear on Wi-Fi/ISP captures.
const ETHERTYPE_IPV4: u16 = 0x0800;
const ETHERTYPE_IPV6: u16 = 0x86DD;
const ETHERTYPE_VLAN: u16 = 0x8100;
const ETHERTYPE_QINQ: u16 = 0x88A8;

fn link_kind(data: &[u8]) -> LinkKind {
    if data.len() >= 14 {
        let ethertype = u16::from_be_bytes([data[12], data[13]]);
        if ethertype == ETHERTYPE_IPV4
            || ethertype == ETHERTYPE_IPV6
            || ethertype == ETHERTYPE_VLAN
            || ethertype == ETHERTYPE_QINQ
            || ethertype == 0x0860
        {
            return LinkKind::Ethernet;
        }
    }
    if data.len() >= 16 {
        let ethertype = u16::from_be_bytes([data[14], data[15]]);
        if ethertype == ETHERTYPE_IPV4 || ethertype == ETHERTYPE_IPV6 {
            return LinkKind::LinuxSll;
        }
    }
    match data.first().map(|b| b >> 4) {
        Some(4 | 6) => LinkKind::RawIp,
        _ => LinkKind::Ethernet,
    }
}

fn slice_with(data: &[u8], kind: LinkKind) -> std::result::Result<SlicedPacket<'_>, String> {
    let result = match kind {
        LinkKind::Ethernet => SlicedPacket::from_ethernet(data),
        LinkKind::RawIp => SlicedPacket::from_ip(data),
        LinkKind::LinuxSll => SlicedPacket::from_linux_sll(data),
    };
    result.map_err(|error| format!("{error:?}"))
}

/// Parse the link layer, preferring the detected kind and falling back to the
/// other layouts when detection is wrong (VLAN-tagged Wi-Fi frames, raw IP on
/// a cooked capture, etc.).
fn slice_packet(data: &[u8]) -> Result<SlicedPacket<'_>> {
    let detected = link_kind(data);
    let mut last_error = match slice_with(data, detected) {
        Ok(sliced) => {
            if matches!(sliced.transport, Some(TransportSlice::Udp(_))) {
                return Ok(sliced);
            }
            "detected link kind is not a UDP packet".to_string()
        }
        Err(error) => error,
    };
    for kind in [LinkKind::Ethernet, LinkKind::RawIp, LinkKind::LinuxSll] {
        if kind == detected {
            continue;
        }
        match slice_with(data, kind) {
            Ok(sliced) if matches!(sliced.transport, Some(TransportSlice::Udp(_))) => {
                return Ok(sliced);
            }
            Ok(_) => {}
            Err(error) => last_error = error,
        }
    }
    Err(CaptureError::Extraction(format!(
        "slice packet: {last_error}"
    )))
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

#[cfg(test)]
mod tests {
    use super::*;
    use etherparse::{PacketBuilder, VlanId};

    #[test]
    fn extracts_plain_ethernet_udp() {
        let mut packet = Vec::new();
        PacketBuilder::ethernet2([1, 2, 3, 4, 5, 6], [7, 8, 9, 10, 11, 12])
            .ipv4([10, 0, 0, 1], [10, 0, 0, 2], 64)
            .udp(5056, 60000)
            .write(&mut packet, &[0xAA, 0xBB])
            .expect("build packet");

        let datagram = extract_datagram(&packet).expect("extract");
        assert_eq!(datagram.src_port, 5056);
        assert_eq!(datagram.dst_port, 60000);
        assert_eq!(datagram.payload, vec![0xAA, 0xBB]);
    }

    /// Wi-Fi/ISP captures can carry 802.1Q VLAN tags; the server-to-client
    /// market responses arrive this way and were being misread as IPv6.
    #[test]
    fn extracts_vlan_tagged_ethernet_udp() {
        let mut packet = Vec::new();
        PacketBuilder::ethernet2(
            [0x6c, 0xf6, 0xda, 0x7d, 0x77, 0xdd],
            [0x08, 0x2f, 0xe9, 0x9e, 0x0b, 0x19],
        )
        .single_vlan(VlanId::try_from(0u16).expect("vlan"))
        .ipv4([5, 0x2d, 0x6c, 0x8c], [192, 168, 18, 6], 115)
        .udp(5056, 55265)
        .write(&mut packet, &[1, 2, 3, 4])
        .expect("build packet");

        let datagram = extract_datagram(&packet).expect("extract vlan tagged");
        assert_eq!(datagram.src_port, 5056);
        assert_eq!(datagram.dst_port, 55265);
        assert_eq!(datagram.payload, vec![1, 2, 3, 4]);
    }
}
