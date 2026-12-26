//! Password gate.
//!
//! The shared password is the only secret in the system. It is never sent to
//! the server: we send `sha256(password)` and the `cloud_*` RPCs compare
//! `p_key` directly against `shared_devices.key_hash` (the same value). Keeping
//! the raw password local means a database dump or a leaked request body does
//! not reveal it.

use albion_rust_core::config::CloudConfig;
use sha2::{Digest, Sha256};

/// Server-side gate verdict for the configured password.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GateState {
    /// Cloud sync is turned off, or no password is configured.
    Blocked,
    /// A password is configured; the server accepted it.
    Open,
    /// The server rejected the key (`28000 unauthorized`); the password is
    /// wrong or the device was revoked.
    Rejected,
}

/// Client-side view of the gate: whether we can sync and why not.
#[derive(Debug, Clone)]
pub struct Gate {
    state: GateState,
    /// `sha256(password)`, empty when [`GateState::Blocked`].
    key: String,
}

impl Gate {
    /// Build the gate from the `[cloud]` config. `enabled` off or a blank
    /// password both mean [`GateState::Blocked`]: nothing leaves the machine.
    #[must_use]
    pub fn from_config(config: &CloudConfig) -> Self {
        if !config.enabled || config.password.trim().is_empty() {
            return Self {
                state: GateState::Blocked,
                key: String::new(),
            };
        }
        Self {
            state: GateState::Open,
            key: device_key(&config.password),
        }
    }

    #[must_use]
    pub fn state(&self) -> GateState {
        self.state
    }

    #[must_use]
    pub fn is_open(&self) -> bool {
        matches!(self.state, GateState::Open | GateState::Rejected)
    }

    /// The `p_key` value sent to the RPCs (may be empty when blocked).
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Record the server's verdict for the current key.
    pub fn observe(&mut self, state: GateState) {
        self.state = state;
    }
}

/// `sha256(password)` as lowercase hex.
#[must_use]
pub fn device_key(password: &str) -> String {
    let digest = Sha256::digest(password.as_bytes());
    hex::encode(digest)
}

/// `meta` key holding this install's stable, random device identity.
///
/// Phase 1.1: the password hash authenticates (`p_key`); the device id is the
/// *identity* stamped on the rows this install pushes, so N players sharing
/// one password can tell each other's rows from their own echo.
pub const DEVICE_ID_META_KEY: &str = "cloud_device_id";

/// Marks that a device id has been seeded for this install.
pub const DEVICE_ID_SEEDED_META_KEY: &str = "cloud_device_id_seeded";

/// Generate a fresh random device id (UUID v4, 32 hex chars).
///
/// Stored once in `meta` and reused for the life of the install; a reinstall
/// (fresh DB) generates a new one (E2.2), which is correct: its rows are
/// partner rows to everyone else.
#[must_use]
pub fn new_device_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open_config() -> CloudConfig {
        CloudConfig {
            enabled: true,
            password: "hunter2".to_string(),
        }
    }

    #[test]
    fn disabled_or_blank_password_is_blocked() {
        let mut config = open_config();
        config.enabled = false;
        assert_eq!(Gate::from_config(&config).state(), GateState::Blocked);

        let config = CloudConfig {
            enabled: true,
            password: "  ".to_string(),
        };
        assert_eq!(Gate::from_config(&config).state(), GateState::Blocked);
    }

    #[test]
    fn enabled_with_password_derives_the_key() {
        let gate = Gate::from_config(&open_config());
        assert_eq!(gate.state(), GateState::Open);
        assert_eq!(gate.key(), device_key("hunter2"));
        assert_eq!(gate.key().len(), 64);
    }

    #[test]
    fn device_key_matches_the_registered_supabase_row() {
        assert_eq!(
            device_key("<password>"),
            "dd81ca61fb57a4ff454c1cf89335a1f5e96afa849dfad4e0116b6ec35309fdea"
        );
    }

    #[test]
    fn observe_records_rejection() {
        let mut gate = Gate::from_config(&open_config());
        gate.observe(GateState::Rejected);
        assert_eq!(gate.state(), GateState::Rejected);
        assert!(gate.is_open());
    }
}
