use crate::server::ServerId;
use serde::{Deserialize, Serialize};

pub const DEFAULT_CAPTURE_FILTER: &str = "udp port 5056";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerId,
    pub capture: CaptureConfig,
    pub upload: UploadConfig,
    pub storage: StorageConfig,
    pub ui: UiConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerId::Asia,
            capture: CaptureConfig::default(),
            upload: UploadConfig::default(),
            storage: StorageConfig::default(),
            ui: UiConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CaptureConfig {
    pub device: Option<String>,
    pub filter: String,
}

impl Default for CaptureConfig {
    fn default() -> Self {
        Self {
            device: None,
            filter: DEFAULT_CAPTURE_FILTER.to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct UploadConfig {
    pub enabled: bool,
    pub topics: Vec<String>,
}

impl Default for UploadConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            topics: vec![
                "marketorders.ingest".to_string(),
                "markethistories.ingest".to_string(),
                "goldprices.ingest".to_string(),
                "banditevent.ingest".to_string(),
                "festivities.ingest".to_string(),
            ],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub retention_days: u32,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self { retention_days: 7 }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UiConfig {
    /// Fetch item icons from Albion's render endpoint. Off by default so the
    /// desktop view stays network-free on low-end machines.
    pub icons: bool,
    /// Resolve item names from Albion's gameinfo endpoint. Off by default.
    pub names: bool,
}

impl Config {
    pub fn from_toml(src: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(src)
    }

    pub fn to_toml(&self) -> Result<String, toml::ser::Error> {
        toml::to_string_pretty(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid_and_round_trip() {
        let cfg = Config::default();
        assert!(!cfg.upload.enabled);
        assert!(!cfg.ui.icons);
        assert!(!cfg.ui.names);
        assert_eq!(cfg.capture.filter, DEFAULT_CAPTURE_FILTER);
        assert_eq!(cfg.server, ServerId::Asia);
        let rendered = cfg.to_toml().expect("serializes");
        let parsed = Config::from_toml(&rendered).expect("parses");
        assert_eq!(parsed.server, cfg.server);
        assert_eq!(parsed.capture.filter, cfg.capture.filter);
        assert_eq!(parsed.ui.icons, cfg.ui.icons);
        assert_eq!(parsed.ui.names, cfg.ui.names);
    }

    #[test]
    fn ui_media_flags_can_be_enabled_in_toml() {
        let cfg = Config::from_toml("[ui]\nicons = true\nnames = true\n").expect("parses");
        assert!(cfg.ui.icons);
        assert!(cfg.ui.names);
    }

    #[test]
    fn missing_fields_use_defaults() {
        let cfg = Config::from_toml("server = \"west\"\n").expect("parses");
        assert_eq!(cfg.server, ServerId::Americas);
        assert!(!cfg.upload.enabled);
        assert_eq!(cfg.storage.retention_days, 7);
    }
}
