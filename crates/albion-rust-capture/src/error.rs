use std::fmt;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CaptureError {
    #[cfg(feature = "live")]
    #[error("pcap error: {0}")]
    Pcap(#[from] pcap::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("could not find capture device matching {0:?}")]
    UnknownDevice(String),
    #[error("no capture devices found (is Npcap installed on Windows?)")]
    NoDevices,
    #[error("not a valid pcap capture file: {0}")]
    InvalidPcapFile(String),
    #[error("invalid capture filter: {0}")]
    InvalidFilter(String),
    #[error("packet extraction error: {0}")]
    Extraction(String),
    #[error(
        "live capture is not available in this build (enable the `live` feature and install Npcap/libpcap)"
    )]
    LiveUnavailable,
    #[error("live capture source is not configured")]
    NoLiveSource,
}

impl CaptureError {
    #[must_use]
    pub fn is_missing_privilege(&self) -> bool {
        match self {
            #[cfg(feature = "live")]
            Self::Pcap(pcap::Error::PcapError(msg)) => {
                let lowered = msg.to_ascii_lowercase();
                lowered.contains("permission") || lowered.contains("privilege")
            }
            _ => false,
        }
    }
}

pub type Result<T, E = CaptureError> = std::result::Result<T, E>;

pub struct DisplayableError(pub Box<dyn std::error::Error + Send + Sync>);

impl fmt::Debug for DisplayableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for DisplayableError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for DisplayableError {}
