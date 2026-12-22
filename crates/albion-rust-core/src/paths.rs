pub const APP_DIR: &str = "albion-rust";

pub fn config_dir() -> Option<std::path::PathBuf> {
    base_config_dir().map(|d| d.join(APP_DIR))
}

pub fn default_config_path() -> Option<std::path::PathBuf> {
    config_dir().map(|d| d.join("config.toml"))
}

/// Directory holding the local SQLite database and other runtime data.
pub fn data_dir() -> Option<std::path::PathBuf> {
    base_data_dir().map(|d| d.join(APP_DIR))
}

/// Default SQLite database file path.
pub fn default_db_path() -> Option<std::path::PathBuf> {
    data_dir().map(|d| d.join("albion-rust.sqlite"))
}

fn base_data_dir() -> Option<std::path::PathBuf> {
    if let Some(xdg) = std::env::var_os("XDG_DATA_HOME").filter(|v| !v.is_empty()) {
        return Some(xdg.into());
    }
    if cfg!(windows) {
        std::env::var_os("LOCALAPPDATA")
            .or_else(|| std::env::var_os("APPDATA"))
            .filter(|v| !v.is_empty())
            .map(Into::into)
    } else {
        std::env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(|h| std::path::PathBuf::from(h).join(".local").join("share"))
    }
}

fn base_config_dir() -> Option<std::path::PathBuf> {
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        return Some(xdg.into());
    }
    if cfg!(windows) {
        std::env::var_os("APPDATA")
            .filter(|v| !v.is_empty())
            .map(Into::into)
    } else {
        std::env::var_os("HOME")
            .filter(|v| !v.is_empty())
            .map(|h| std::path::PathBuf::from(h).join(".config"))
    }
}
