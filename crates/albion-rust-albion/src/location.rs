//! Location id normalization, ported from the MIT `ao-data/albiondata-client`
//! `client/listener.go` `normalizeLocationID` and `client/albion_state.go`
//! `IsValidLocation`.

/// Trim and validate a location id, returning `""` when it is not plausible.
///
/// Accepts 3–6 digit numeric ids, `BLACKBANK-*`, `*-HellDen`, `*-Auction2`, and
/// player-island ids; collapses `@island@<uuid>` to `@ISLAND@<uuid>`.
#[must_use]
pub fn normalize_location_id(raw: &str) -> String {
    let s = raw.trim_matches(|c: char| c.is_whitespace() || c == ',' || c == '.');
    if s.is_empty() {
        return String::new();
    }
    if let Some(uuid) = island_uuid(s) {
        return format!("@ISLAND@{uuid}");
    }
    if is_numeric_location(s) {
        return s.to_string();
    }
    let lower = s.to_ascii_lowercase();
    if lower.starts_with("island-player-")
        || lower.starts_with("@player-island")
        || lower.starts_with("@island-")
        || s.starts_with("BLACKBANK-")
        || s.ends_with("-HellDen")
        || s.ends_with("-Auction2")
    {
        return s.to_string();
    }
    String::new()
}

/// Whether a stored session location is usable for market uploads.
#[must_use]
pub fn is_valid_location(location: &str) -> bool {
    if location.is_empty() {
        return false;
    }
    if location.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    location.starts_with("BLACKBANK-")
        || location.ends_with("-HellDen")
        || location.ends_with("-Auction2")
}

fn is_numeric_location(s: &str) -> bool {
    (3..=6).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit())
}

fn island_uuid(s: &str) -> Option<&str> {
    let idx = s.to_ascii_lowercase().find("@island@")?;
    let candidate = &s[idx + "@island@".len()..];
    if candidate.len() == 36
        && candidate
            .bytes()
            .all(|b| b.is_ascii_hexdigit() || b == b'-')
    {
        Some(candidate)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_locations_pass_through() {
        assert_eq!(normalize_location_id(" 3005 "), "3005");
        assert_eq!(normalize_location_id("4002,"), "4002");
        assert_eq!(normalize_location_id("12"), "");
        assert_eq!(normalize_location_id("1234567"), "");
    }

    #[test]
    fn special_locations_are_kept() {
        assert_eq!(normalize_location_id("BLACKBANK-1"), "BLACKBANK-1");
        assert_eq!(normalize_location_id("4002-HellDen"), "4002-HellDen");
        assert_eq!(normalize_location_id("4002-Auction2"), "4002-Auction2");
    }

    #[test]
    fn island_uuid_is_canonicalized() {
        let uuid = "0f8fad5b-d9cb-469f-a165-70867728950e";
        assert_eq!(
            normalize_location_id(&format!("@island@{uuid}")),
            format!("@ISLAND@{uuid}")
        );
    }

    #[test]
    fn cluster_names_are_rejected() {
        assert_eq!(normalize_location_id("ADCSEASON_12@2026"), "");
    }

    #[test]
    fn valid_location_matches_stored_ids() {
        assert!(is_valid_location("3005"));
        assert!(is_valid_location("BLACKBANK-1"));
        assert!(is_valid_location("4002-HellDen"));
        assert!(!is_valid_location(""));
        assert!(!is_valid_location("ADCSEASON_12@2026"));
    }
}
