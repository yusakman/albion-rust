use std::net::Ipv4Addr;

use etherparse::{Ethernet2Header, IpNumber, Ipv4Header, UdpHeader};

pub fn udp_ethernet_frame(
    src: [u8; 4],
    dst: [u8; 4],
    src_port: u16,
    dst_port: u16,
    payload: &[u8],
) -> Vec<u8> {
    let eth = Ethernet2Header {
        destination: [0x02, 0x00, 0x00, 0x00, 0x00, 0x01],
        source: [0x02, 0x00, 0x00, 0x00, 0x00, 0x02],
        ether_type: etherparse::EtherType::IPV4,
    };
    let ip = Ipv4Header {
        source: src,
        destination: dst,
        time_to_live: 64,
        protocol: IpNumber::UDP,
        total_len: u16::try_from(20 + 8 + payload.len()).expect("fits"),
        ..Default::default()
    };
    let udp = UdpHeader {
        source_port: src_port,
        destination_port: dst_port,
        length: u16::try_from(8 + payload.len()).expect("fits"),
        checksum: 0,
    };
    let mut out = Vec::new();
    eth.write(&mut out).expect("eth");
    ip.write(&mut out).expect("ip");
    udp.write(&mut out).expect("udp");
    out.extend_from_slice(payload);
    out
}

pub fn tcp_ethernet_frame(src: [u8; 4], dst: [u8; 4]) -> Vec<u8> {
    let eth = Ethernet2Header {
        destination: [0x02, 0x00, 0x00, 0x00, 0x00, 0x01],
        source: [0x02, 0x00, 0x00, 0x00, 0x00, 0x02],
        ether_type: etherparse::EtherType::IPV4,
    };
    let ip = Ipv4Header {
        source: src,
        destination: dst,
        time_to_live: 64,
        protocol: IpNumber::TCP,
        total_len: 40,
        ..Default::default()
    };
    let mut out = Vec::new();
    eth.write(&mut out).expect("eth");
    ip.write(&mut out).expect("ip");
    out.extend_from_slice(&[0u8; 20]);
    out
}

pub fn write_pcap(path: &std::path::Path, packets: &[(&[u8], u64)]) {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&0xa1b2_c3d4u32.to_be_bytes());
    bytes.extend_from_slice(&2u16.to_be_bytes());
    bytes.extend_from_slice(&4u16.to_be_bytes());
    bytes.extend_from_slice(&0i32.to_be_bytes());
    bytes.extend_from_slice(&0u32.to_be_bytes());
    bytes.extend_from_slice(&65_535u32.to_be_bytes());
    bytes.extend_from_slice(&1u32.to_be_bytes());
    for (data, ts_micros) in packets {
        let secs = (ts_micros / 1_000_000) as u32;
        let usecs = (ts_micros % 1_000_000) as u32;
        let len = u32::try_from(data.len()).expect("len");
        bytes.extend_from_slice(&secs.to_be_bytes());
        bytes.extend_from_slice(&usecs.to_be_bytes());
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(data);
    }
    std::fs::write(path, bytes).expect("write pcap");
}

pub fn ipv4(a: u8, b: u8, c: u8, d: u8) -> [u8; 4] {
    Ipv4Addr::new(a, b, c, d).octets()
}
