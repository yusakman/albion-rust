//! Endpoint constants baked into the binary.
//!
//! The Supabase URL and the *publishable* (anon-equivalent) key are public by
//! design: they identify the project but grant nothing on their own because
//! every shared table has row-level security with no anon policies and the only
//! callable door is the two `cloud_*` RPCs, which check `sha256(password)`
//! against `shared_devices` server-side.
//!
//! The shared password is **not** here: it is typed by the user into the
//! desktop app and stored in the per-user `config.toml` (never logged).

/// Supabase project URL.
pub const SUPABASE_URL: &str = "https://xpgvulzjzrghxihlptbe.supabase.co";

/// Supabase publishable key (public by design; RLS is the actual gate).
pub const SUPABASE_PUBLISHABLE_KEY: &str = "sb_publishable_g2bp9SAZJv0G9NHpsh5bfA_d1GuNC_E";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_endpoint_is_https_and_key_is_present() {
        assert!(SUPABASE_URL.starts_with("https://"));
        assert!(!SUPABASE_PUBLISHABLE_KEY.is_empty());
        assert!(!SUPABASE_PUBLISHABLE_KEY.starts_with("eyJ"));
    }
}
