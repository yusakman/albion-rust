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
    pub cloud: CloudConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerId::Asia,
            capture: CaptureConfig::default(),
            upload: UploadConfig::default(),
            storage: StorageConfig::default(),
            ui: UiConfig::default(),
            cloud: CloudConfig::default(),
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

/// Shared-cloud sync settings (Supabase project baked into the binary).
///
/// The URL and the publishable key are not here: they are public constants in
/// `albion-rust-cloud::builtin`. The password is the only secret; it is typed
/// by the user, kept in this per-user config, and never logged.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct CloudConfig {
    /// Master toggle: nothing leaves the machine until this is true.
    pub enabled: bool,
    /// Shared password (the gate). Blank = cloud disabled even if enabled.
    pub password: String,
}

impl std::fmt::Debug for CloudConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CloudConfig")
            .field("enabled", &self.enabled)
            .field("password", &redacted(&self.password))
            .finish()
    }
}

fn redacted(value: &str) -> &'static str {
    if value.is_empty() {
        "<empty>"
    } else {
        "<redacted>"
    }
}

impl Config {
    pub fn from_toml(src: &str) -> Result<Self, toml::de::Error> {
        toml::from_str(src)
    }

    pub fn to_toml(&self) -> Result<String, toml::ser::Error> {
        toml::to_string_pretty(self)
    }

    /// Write the config back to `path`, creating the parent directory.
    ///
    /// Used by the desktop view to remember the `[cloud]` toggle and password
    /// when the user changes them. The file is written atomically (temp file
    /// renamed over the target) so a crashed save cannot leave a truncated
    /// `config.toml` and lose the user's other settings.
    pub fn save_to_path(&self, path: &std::path::Path) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let rendered = self.to_toml().map_err(std::io::Error::other)?;
        let temp = path.with_extension("toml.tmp");
        std::fs::write(&temp, rendered)?;
        std::fs::rename(&temp, path)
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
        assert!(!cfg.cloud.enabled);
        assert!(cfg.cloud.password.is_empty());
    }

    #[test]
    fn cloud_section_round_trips_and_debug_redacts_password() {
        let cfg =
            Config::from_toml("[cloud]\nenabled = true\npassword = \"hunter2\"\n").expect("parses");
        assert!(cfg.cloud.enabled);
        assert_eq!(cfg.cloud.password, "hunter2");
        let debug = format!("{:?}", cfg.cloud);
        assert!(debug.contains("enabled: true"));
        assert!(
            !debug.contains("hunter2"),
            "password must not leak: {debug}"
        );
        assert!(debug.contains("<redacted>"));

        let rendered = cfg.to_toml().expect("serializes");
        let parsed = Config::from_toml(&rendered).expect("parses");
        assert_eq!(parsed.cloud.password, "hunter2");
    }

    #[test]
    fn save_to_path_creates_parent_and_round_trips() {
        let dir =
            std::env::temp_dir().join(format!("albion-rust-config-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let path = dir.join("nested").join("config.toml");
        let mut cfg = Config::default();
        cfg.cloud.enabled = true;
        cfg.cloud.password = "secret".to_string();
        cfg.save_to_path(&path).expect("saves");

        let src = std::fs::read_to_string(&path).expect("written");
        let loaded = Config::from_toml(&src).expect("reparses");
        assert!(loaded.cloud.enabled);
        assert_eq!(loaded.cloud.password, "secret");
        assert!(!path.with_extension("toml.tmp").exists());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
