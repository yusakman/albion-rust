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

/// Whether `location` resolves to a known market city.
///
/// This is the stricter check used for the header's "(market)" badge: a bare
/// digit string (e.g. a wild zone such as `4008`) is a *valid* location id but
/// not a known market, unless its id is one of the known city/bank/market zone
/// ids, or it is one of the special forms (`BLACKBANK-*`, `*-HellDen`,
/// `*-Auction2`, `@ISLAND@<uuid>`).
#[must_use]
pub fn is_known_market_location(location: &str) -> bool {
    if location.is_empty() {
        return false;
    }
    if location.bytes().all(|b| b.is_ascii_digit()) {
        return known_market_id(location);
    }
    location.starts_with("BLACKBANK-")
        || location.ends_with("-HellDen")
        || location.ends_with("-Auction2")
        || island_uuid(location).is_some()
}

/// Canonical city name for a stored location id, if it is a known city.
///
/// Mirrors `albion_rust_market::locations::CITY_IDS`: every zone id of a city
/// (market, bank, city hub/plaza) resolves to the same name, so a stored
/// Brecilien hub id (`5000`) renders as `Brecilien`. Unknown ids return `None`.
#[must_use]
pub fn canonical_city(location_id: &str) -> Option<&'static str> {
    let id = leading_id(location_id)?;
    match id {
        0 | 6 | 7 => Some("Thetford"),
        1000..=1002 => Some("Lymhurst"),
        2000 | 2003 | 2004 => Some("Bridgewatch"),
        3004 | 3007 | 3008 => Some("Martlock"),
        4000..=4002 => Some("Fort Sterling"),
        3005 | 3006 => Some("Caerleon"),
        5000..=5003 => Some("Brecilien"),
        3003 => Some("Black Market"),
        3002 => Some("Highland Cross"),
        2002 => Some("Steppe Cross"),
        _ => None,
    }
}

/// Canonical grouping key for a stored location id: the city name when known,
/// the raw id otherwise.
#[must_use]
pub fn canonical_location(location_id: &str) -> String {
    canonical_city(location_id).map_or_else(|| location_id.to_string(), str::to_string)
}

/// Canonical market zone id for a city (`5003` for Brecilien, `0007` for
/// Thetford, ...). Unknown ids are returned unchanged.
#[must_use]
pub fn canonical_market_id(location_id: &str) -> String {
    match canonical_city(location_id) {
        Some("Brecilien") => "5003".to_string(),
        Some("Black Market") => "3003".to_string(),
        Some("Highland Cross") => "3002".to_string(),
        Some("Steppe Cross") => "2002".to_string(),
        Some("Thetford") => "0007".to_string(),
        Some("Lymhurst") => "1002".to_string(),
        Some("Bridgewatch") => "2004".to_string(),
        Some("Martlock") => "3008".to_string(),
        Some("Fort Sterling") => "4002".to_string(),
        Some("Caerleon") => "3005".to_string(),
        _ => location_id.to_string(),
    }
}

/// Leading numeric id of a location string (`0007`, `7`, `7-HellDen` → `7`).
fn leading_id(location: &str) -> Option<i64> {
    let digits: String = location.chars().take_while(char::is_ascii_digit).collect();
    if digits.is_empty() {
        return None;
    }
    digits.parse().ok()
}

/// The numeric market/city/bank zone ids (the same table as
/// `albion_rust_market::locations::CITY_IDS`).
fn known_market_id(location: &str) -> bool {
    let Some(id) = leading_id(location) else {
        return false;
    };
    matches!(
        id,
        0 | 6
            | 7
            | 1000
            | 1001
            | 1002
            | 2000
            | 2002
            | 2003
            | 2004
            | 3002
            | 3003
            | 3004
            | 3005
            | 3006
            | 3007
            | 3008
            | 4000
            | 4001
            | 4002
            | 5000
            | 5001
            | 5002
            | 5003
    )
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

    /// Known market ids (including the city and bank zone ids) count as a
    /// market; a bare digit string that is not a known market (e.g. the wild
    /// zone `4008`) is a valid location id but not a market.
    #[test]
    fn known_market_location_rejects_unknown_digit_ids() {
        for id in [
            "0007", "0006", "4002", "4001", "3005", "3006", "5000", "5001", "5002", "5003",
        ] {
            assert!(
                is_known_market_location(id),
                "{id} should be a known market"
            );
        }
        assert!(is_known_market_location("BLACKBANK-1"));
        assert!(is_known_market_location("4002-HellDen"));
        assert!(is_known_market_location(
            "@ISLAND@0f8fad5b-d9cb-469f-a165-70867728950e"
        ));
        assert!(!is_known_market_location("4008"));
        assert!(!is_known_market_location("9999"));
        assert!(!is_known_market_location(""));
        assert!(!is_known_market_location("ADCSEASON_12@2026"));
    }

    /// Every id in the market table stays in sync with `albion-rust-market`'s
    /// `CITY_IDS`; this list is the source of truth for the header's
    /// "(market)" badge.
    #[test]
    fn known_market_ids_match_the_market_crate_table() {
        for id in [
            "0000", "0006", "0007", "1000", "1001", "1002", "2000", "2002", "2003", "2004", "3002",
            "3003", "3004", "3005", "3006", "3007", "3008", "4000", "4001", "4002", "5000", "5001",
            "5002", "5003",
        ] {
            assert!(known_market_id(id), "{id} missing from the market table");
        }
        assert!(!known_market_id("4008"));
    }
}
