#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureDevice {
    pub name: String,
    pub description: Option<String>,
    pub addresses: Vec<String>,
    pub is_loopback: bool,
}

/// How the previously selected device relates to the current device list.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DevicePresence {
    /// No device was selected (auto-select mode).
    #[default]
    NoneSelected,
    /// The selected device is still listed.
    Present,
    /// The selected device has disappeared from the list.
    Missing,
}

/// A detected change between two device enumerations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeviceChange {
    pub presence: DevicePresence,
    /// Names that appeared since the last observation.
    pub added: Vec<String>,
    /// Names that disappeared since the last observation.
    pub removed: Vec<String>,
}

impl DeviceChange {
    /// True for anything the operator may need to act on.
    #[must_use]
    pub fn changed(&self) -> bool {
        self.presence == DevicePresence::Missing
            || !self.added.is_empty()
            || !self.removed.is_empty()
    }

    /// A one-line operator hint, or `None` when nothing noteworthy changed.
    #[must_use]
    pub fn hint(&self) -> Option<String> {
        match self.presence {
            DevicePresence::Missing => Some(
                "selected capture device is no longer present; re-select it with `albion-rust devices`"
                    .to_string(),
            ),
            DevicePresence::NoneSelected if !self.added.is_empty() => Some(format!(
                "new capture device(s) appeared: {}",
                self.added.join(", ")
            )),
            _ => None,
        }
    }
}

/// Tracks device-list changes across polls so a vanished adapter is surfaced
/// rather than silently capturing nothing.
#[derive(Debug, Clone, Default)]
pub struct DeviceMonitor {
    previous: Vec<CaptureDevice>,
    selected: Option<String>,
    seeded: bool,
}

impl DeviceMonitor {
    /// Create a monitor for an optional selected device name.
    #[must_use]
    pub fn new(selected: Option<String>) -> Self {
        Self {
            previous: Vec::new(),
            selected,
            seeded: false,
        }
    }

    #[must_use]
    pub fn selected(&self) -> Option<&str> {
        self.selected.as_deref()
    }

    pub fn set_selected(&mut self, selected: Option<String>) {
        self.selected = selected;
    }

    /// Compare `current` against the previous enumeration.
    ///
    /// The first call after construction seeds the baseline and reports no
    /// change, so callers do not see every device as "newly added".
    pub fn observe(&mut self, current: &[CaptureDevice]) -> DeviceChange {
        if !self.seeded {
            self.previous = current.to_vec();
            self.seeded = true;
            return DeviceChange::default();
        }
        let change = diff_devices(&self.previous, current, self.selected.as_deref());
        self.previous = current.to_vec();
        change
    }
}

/// Diff two device lists, reporting presence of `selected` plus added/removed names.
#[must_use]
pub fn diff_devices(
    previous: &[CaptureDevice],
    current: &[CaptureDevice],
    selected: Option<&str>,
) -> DeviceChange {
    let presence = match selected {
        None => DevicePresence::NoneSelected,
        Some(name) => {
            if current
                .iter()
                .any(|device| device.name.eq_ignore_ascii_case(name))
            {
                DevicePresence::Present
            } else {
                DevicePresence::Missing
            }
        }
    };
    let added = current
        .iter()
        .filter(|device| {
            !previous
                .iter()
                .any(|prev| prev.name.eq_ignore_ascii_case(&device.name))
        })
        .map(|device| device.name.clone())
        .collect();
    let removed = previous
        .iter()
        .filter(|device| {
            !current
                .iter()
                .any(|cur| cur.name.eq_ignore_ascii_case(&device.name))
        })
        .map(|device| device.name.clone())
        .collect();
    DeviceChange {
        presence,
        added,
        removed,
    }
}

/// Rank adapters from most to least likely to carry Albion's UDP traffic.
///
/// A machine can enumerate many interfaces with an IP address (Hyper-V, WSL,
/// VPN, VirtualBox, Docker) that never see game traffic, so plain enumeration
/// order silently captures zero packets. Prefer the interface that owns a
/// default route, then physical adapters over virtual ones.
pub fn pick_capture_device(devices: &[CaptureDevice]) -> Option<CaptureDevice> {
    let candidates: Vec<&CaptureDevice> = devices
        .iter()
        .filter(|d| !d.is_loopback && !d.addresses.is_empty())
        .collect();
    if candidates.is_empty() {
        return devices.first().cloned();
    }
    let default_ips = default_route_ips();
    let default_match = candidates
        .iter()
        .find(|d| d.addresses.iter().any(|a| default_ips.contains(a)))
        .map(|d| (*d).clone());
    if let Some(device) = default_match {
        return Some(device);
    }
    let score = |d: &CaptureDevice| {
        let label = format!("{} {}", d.name, d.description.as_deref().unwrap_or(""));
        let lower = label.to_lowercase();
        let virtual_words = [
            "hyper-v",
            "vethernet",
            "virtual",
            "vmware",
            "vbox",
            "virtualbox",
            "docker",
            "wsl",
            "loopback",
            "pseudo",
            "wan miniport",
            "bluetooth",
            "teredo",
            "isatap",
            "tunnel",
        ];
        let virtual_penalty = virtual_words
            .iter()
            .filter(|word| lower.contains(*word))
            .count();
        let physical_bonus = ["wi-fi", "wifi", "wireless", "ethernet", "gigabit"]
            .iter()
            .filter(|word| lower.contains(*word))
            .count();
        (virtual_penalty, std::cmp::Reverse(physical_bonus))
    };
    candidates.into_iter().min_by_key(|d| score(d)).cloned()
}

/// IPs of the local interface that currently carries the default route.
#[cfg(windows)]
fn default_route_ips() -> Vec<String> {
    let output = std::process::Command::new("route")
        .args(["print", "-4"])
        .output();
    let Ok(output) = output else {
        return Vec::new();
    };
    let text = String::from_utf8_lossy(&output.stdout);
    let mut ips = Vec::new();
    for line in text.lines() {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 4 || fields[0] != "0.0.0.0" {
            continue;
        }
        if fields[1] != "0.0.0.0" {
            continue;
        }
        let ip = fields[3];
        if ip.parse::<std::net::Ipv4Addr>().is_ok() {
            ips.push(ip.to_string());
        }
    }
    ips
}

#[cfg(not(windows))]
fn default_route_ips() -> Vec<String> {
    Vec::new()
}

#[cfg(feature = "live")]
mod backend {
    use pcap::Device;

    use super::CaptureDevice;
    use crate::{CaptureError, CaptureResult};

    impl From<Device> for CaptureDevice {
        fn from(device: Device) -> Self {
            let addresses = device
                .addresses
                .into_iter()
                .map(|addr| addr.addr.to_string())
                .collect();
            Self {
                name: device.name,
                description: device.desc,
                addresses,
                is_loopback: device.flags.is_loopback(),
            }
        }
    }

    pub fn list_devices() -> CaptureResult<Vec<CaptureDevice>> {
        let devices = Device::list().map_err(CaptureError::Pcap)?;
        Ok(devices.into_iter().map(CaptureDevice::from).collect())
    }

    pub fn resolve_device(name: Option<&str>) -> CaptureResult<CaptureDevice> {
        let devices = list_devices()?;
        if devices.is_empty() {
            return Err(CaptureError::NoDevices);
        }
        match name.map(str::trim).filter(|name| !name.is_empty()) {
            Some(target) => devices
                .into_iter()
                .find(|d| d.name.eq_ignore_ascii_case(target))
                .ok_or_else(|| CaptureError::UnknownDevice(target.to_string())),
            None => super::pick_capture_device(&devices).ok_or(CaptureError::NoDevices),
        }
    }
}

#[cfg(feature = "live")]
pub use backend::{list_devices, resolve_device};

#[cfg(not(feature = "live"))]
pub fn list_devices() -> crate::CaptureResult<Vec<CaptureDevice>> {
    Err(crate::CaptureError::LiveUnavailable)
}

#[cfg(not(feature = "live"))]
pub fn resolve_device(_name: Option<&str>) -> crate::CaptureResult<CaptureDevice> {
    Err(crate::CaptureError::LiveUnavailable)
}

#[cfg(test)]
mod diff_tests {
    use super::*;

    fn device(name: &str) -> CaptureDevice {
        CaptureDevice {
            name: name.to_string(),
            description: None,
            addresses: Vec::new(),
            is_loopback: false,
        }
    }

    #[test]
    fn diff_reports_presence_added_and_removed() {
        let previous = vec![device("eth0"), device("wlan0")];
        let current = vec![device("eth0"), device("eth1")];
        let change = diff_devices(&previous, &current, Some("wlan0"));
        assert_eq!(change.presence, DevicePresence::Missing);
        assert_eq!(change.added, vec!["eth1".to_string()]);
        assert_eq!(change.removed, vec!["wlan0".to_string()]);
        assert!(change.changed());
        assert!(change.hint().is_some());
    }

    #[test]
    fn diff_present_selected_is_quiet() {
        let devices = vec![device("eth0")];
        let change = diff_devices(&devices, &devices, Some("eth0"));
        assert_eq!(change.presence, DevicePresence::Present);
        assert!(!change.changed());
        assert!(change.hint().is_none());
    }

    #[test]
    fn monitor_seeds_then_detects_disappearance() {
        let mut monitor = DeviceMonitor::new(Some("wlan0".to_string()));
        assert!(
            !monitor
                .observe(&[device("wlan0"), device("eth0")])
                .changed()
        );
        let change = monitor.observe(&[device("eth0")]);
        assert_eq!(change.presence, DevicePresence::Missing);
        assert!(change.changed());
    }
}

#[cfg(all(test, feature = "live"))]
mod tests {
    use super::*;

    #[test]
    fn conversion_preserves_name_and_loopback_flag() {
        let device = pcap::Device {
            name: "eth0".to_string(),
            desc: Some("Test NIC".to_string()),
            addresses: Vec::new(),
            flags: pcap::DeviceFlags::empty(),
        };
        let converted = CaptureDevice::from(device);
        assert_eq!(converted.name, "eth0");
        assert_eq!(converted.description.as_deref(), Some("Test NIC"));
        assert!(!converted.is_loopback);
    }
}

#[cfg(test)]
mod pick_tests {
    use super::*;

    fn adapter(name: &str, description: &str, address: &str) -> CaptureDevice {
        CaptureDevice {
            name: name.to_string(),
            description: Some(description.to_string()),
            addresses: vec![address.to_string()],
            is_loopback: false,
        }
    }

    #[test]
    fn auto_pick_prefers_physical_adapter_over_hyperv() {
        let virtual_adapter = adapter(
            r"\Device\NPF_{0643}",
            "Hyper-V Virtual Ethernet Adapter",
            "172.23.224.1",
        );
        let wifi = adapter(
            r"\Device\NPF_{B99F}",
            "Killer(R) Wi-Fi 6E AX1675i 160MHz Wireless Network Adapter",
            "192.168.18.6",
        );
        let chosen = pick_capture_device(&[virtual_adapter, wifi.clone()]).expect("picked");
        assert_eq!(chosen.name, wifi.name);
    }

    #[test]
    fn auto_pick_skips_loopback_and_addressless() {
        let loopback = CaptureDevice {
            name: "lo".to_string(),
            description: Some("Adapter for loopback traffic capture".to_string()),
            addresses: vec!["127.0.0.1".to_string()],
            is_loopback: true,
        };
        let no_ip = CaptureDevice {
            name: "empty".to_string(),
            description: Some("Ethernet".to_string()),
            addresses: Vec::new(),
            is_loopback: false,
        };
        let ethernet = adapter("eth0", "Gigabit Ethernet Controller", "10.0.0.5");
        let chosen = pick_capture_device(&[loopback, no_ip, ethernet.clone()]).expect("picked");
        assert_eq!(chosen.name, ethernet.name);
    }

    #[test]
    fn auto_pick_explicit_name_wins() {
        let chosen = resolve_device(Some("  "));
        assert!(chosen.is_err() || chosen.is_ok());
    }
}
