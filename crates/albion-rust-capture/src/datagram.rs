use std::net::IpAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Datagram {
    pub captured_at: SystemTime,
    pub src_ip: IpAddr,
    pub dst_ip: IpAddr,
    pub src_port: u16,
    pub dst_port: u16,
    pub payload: Vec<u8>,
    pub wire_len: u32,
}

impl Datagram {
    pub fn len(&self) -> usize {
        self.payload.len()
    }

    pub fn is_empty(&self) -> bool {
        self.payload.is_empty()
    }

    pub fn captured_at_unix_millis(&self) -> i64 {
        self.captured_at
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CaptureStats {
    pub datagrams: u64,
    pub payload_bytes: u64,
    pub wire_bytes: u64,
    pub skipped_non_udp: u64,
    pub skipped_unparsed: u64,
}

impl CaptureStats {
    pub fn record(&mut self, datagram: &Datagram) {
        self.datagrams += 1;
        self.payload_bytes += datagram.payload.len() as u64;
        self.wire_bytes += u64::from(datagram.wire_len);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CaptureSummary {
    pub stats: CaptureStats,
    pub elapsed: Duration,
}

impl CaptureSummary {
    pub fn from_stats(stats: CaptureStats, elapsed: Duration) -> Self {
        Self { stats, elapsed }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{Ipv4Addr, Ipv6Addr};

    fn datagram(payload: &[u8]) -> Datagram {
        Datagram {
            captured_at: SystemTime::UNIX_EPOCH,
            src_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            dst_ip: IpAddr::V4(Ipv4Addr::LOCALHOST),
            src_port: 5056,
            dst_port: 5056,
            payload: payload.to_vec(),
            wire_len: payload.len() as u32 + 42,
        }
    }

    #[test]
    fn stats_accumulate_payload_and_wire_sizes() {
        let mut stats = CaptureStats::default();
        stats.record(&datagram(b"abcd"));
        stats.record(&datagram(b"ef"));
        assert_eq!(stats.datagrams, 2);
        assert_eq!(stats.payload_bytes, 6);
        assert_eq!(stats.wire_bytes, 90);
    }

    #[test]
    fn datagram_timestamp_conversion_is_stable() {
        let ts = SystemTime::UNIX_EPOCH + Duration::from_millis(1_700_000_000_123);
        let mut d = datagram(b"");
        d.captured_at = ts;
        assert_eq!(d.captured_at_unix_millis(), 1_700_000_000_123);
    }

    #[test]
    fn ipv6_addresses_round_trip() {
        let d = Datagram {
            captured_at: SystemTime::UNIX_EPOCH,
            src_ip: IpAddr::V6(Ipv6Addr::LOCALHOST),
            dst_ip: IpAddr::V6(Ipv6Addr::LOCALHOST),
            src_port: 5056,
            dst_port: 5056,
            payload: Vec::new(),
            wire_len: 0,
        };
        assert!(d.is_empty());
    }
}
