use std::time::SystemTime;

use crate::extract::extract_datagram_with_timestamp;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OfflineOptions {
    pub max_packets: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct OfflineSource {
    path: std::path::PathBuf,
    options: OfflineOptions,
}

impl OfflineSource {
    pub fn new(path: impl Into<std::path::PathBuf>) -> Self {
        Self {
            path: path.into(),
            options: OfflineOptions::default(),
        }
    }

    pub fn with_options(mut self, options: OfflineOptions) -> Self {
        self.options = options;
        self
    }

    pub fn path(&self) -> &std::path::Path {
        &self.path
    }

    pub fn replay(&self) -> crate::CaptureResult<OfflineSummary> {
        replay(self, None)
    }

    pub fn open(&self) -> crate::CaptureResult<OfflineReader> {
        open_reader(&self.path, self.options)
    }
}

pub struct OfflineReader {
    inner: InnerReader,
    max_packets: Option<u64>,
    seen: u64,
    skipped: u64,
    done: bool,
}

impl std::fmt::Debug for OfflineReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OfflineReader")
            .field("max_packets", &self.max_packets)
            .field("seen", &self.seen)
            .field("skipped", &self.skipped)
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

enum InnerReader {
    Pcap(Box<pcap_file::pcap::PcapReader<std::io::BufReader<std::fs::File>>>),
    PcapNg(Box<pcap_file::pcapng::PcapNgReader<std::io::BufReader<std::fs::File>>>),
}

struct RawPacket {
    data: Vec<u8>,
    captured_at: SystemTime,
}

impl OfflineReader {
    pub fn next_datagram(&mut self) -> crate::CaptureResult<Option<crate::Datagram>> {
        if self.done {
            return Ok(None);
        }
        loop {
            if let Some(max) = self.max_packets {
                if self.seen >= max {
                    self.done = true;
                    return Ok(None);
                }
            }
            let packet = match self.next_raw()? {
                Some(p) => p,
                None => {
                    self.done = true;
                    return Ok(None);
                }
            };
            self.seen += 1;
            match extract_datagram_with_timestamp(&packet.data, packet.captured_at) {
                Ok(datagram) => return Ok(Some(datagram)),
                Err(crate::CaptureError::Extraction(_)) => {
                    self.skipped += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn next_raw(&mut self) -> crate::CaptureResult<Option<RawPacket>> {
        match &mut self.inner {
            InnerReader::Pcap(reader) => match reader.next_packet() {
                None => Ok(None),
                Some(Err(e)) => Err(crate::CaptureError::InvalidPcapFile(e.to_string())),
                Some(Ok(packet)) => Ok(Some(RawPacket {
                    captured_at: system_time_from_duration(packet.timestamp()),
                    data: packet.data().to_vec(),
                })),
            },
            InnerReader::PcapNg(reader) => loop {
                match reader.next_block() {
                    None => return Ok(None),
                    Some(Err(e)) => {
                        return Err(crate::CaptureError::InvalidPcapFile(e.to_string()));
                    }
                    Some(Ok((block, _state))) => {
                        if let pcap_file::pcapng::Block::EnhancedPacket(packet) = block {
                            return Ok(Some(RawPacket {
                                data: packet.data.to_vec(),
                                captured_at: system_time_from_duration(packet.timestamp),
                            }));
                        }
                    }
                }
            },
        }
    }

    pub fn skipped(&self) -> u64 {
        self.skipped
    }

    pub fn seen_packets(&self) -> u64 {
        self.seen
    }
}

fn system_time_from_duration(d: std::time::Duration) -> SystemTime {
    std::time::UNIX_EPOCH
        .checked_add(d)
        .unwrap_or(std::time::UNIX_EPOCH)
}

pub fn open_reader(
    path: &std::path::Path,
    options: OfflineOptions,
) -> crate::CaptureResult<OfflineReader> {
    let file = std::fs::File::open(path)?;
    let mut buffered = std::io::BufReader::new(file);
    let mut magic = [0u8; 4];
    use std::io::Read;
    buffered
        .read_exact(&mut magic)
        .map_err(|_| crate::CaptureError::InvalidPcapFile(path.display().to_string()))?;
    use std::io::Seek;
    buffered.seek(std::io::SeekFrom::Start(0))?;

    let inner = if magic == [0x0A, 0x0D, 0x0D, 0x0A] {
        InnerReader::PcapNg(Box::new(
            pcap_file::pcapng::PcapNgReader::new(buffered)
                .map_err(|e| crate::CaptureError::InvalidPcapFile(e.to_string()))?,
        ))
    } else {
        InnerReader::Pcap(Box::new(
            pcap_file::pcap::PcapReader::new(buffered)
                .map_err(|e| crate::CaptureError::InvalidPcapFile(e.to_string()))?,
        ))
    };
    Ok(OfflineReader {
        inner,
        max_packets: options.max_packets,
        seen: 0,
        skipped: 0,
        done: false,
    })
}

pub fn replay(
    source: &OfflineSource,
    sink: Option<&crossbeam_channel::Sender<crate::Datagram>>,
) -> crate::CaptureResult<OfflineSummary> {
    let started = std::time::Instant::now();
    let mut reader = open_reader(&source.path, source.options)?;
    let mut stats = crate::CaptureStats::default();
    let mut total_packets = 0u64;
    while let Some(datagram) = reader.next_datagram()? {
        total_packets += 1;
        stats.record(&datagram);
        if let Some(tx) = sink {
            if tx.send(datagram).is_err() {
                break;
            }
        }
    }
    let elapsed = started.elapsed();
    tracing::debug!(
        path = %source.path.display(),
        datagrams = stats.datagrams,
        skipped = stats.skipped_non_udp,
        elapsed_ms = elapsed.as_millis(),
        "offline replay complete"
    );
    Ok(OfflineSummary {
        stats,
        elapsed,
        packets_seen: total_packets,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OfflineSummary {
    pub stats: crate::CaptureStats,
    pub elapsed: std::time::Duration,
    pub packets_seen: u64,
}
