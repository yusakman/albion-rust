//! Numeric AODP location ids to canonical city names.
//!
//! Local capture stores numeric location ids (e.g. `0007`, `4002`, sometimes
//! with a suffix like `4002-HellDen`), while the AODP `/stats/prices` response
//! keys rows by city *name*. This table bridges the two. Ids are the official
//! AODP market ids (see the AODP API docs "Location IDs").

/// Verified `(numeric id, canonical name)` pairs.
///
/// Both the **market** zone ids (the official AODP ids: `0007` Thetford Market,
/// `4002` Fort Sterling Market, ...), the **city** zone ids (`0000` Thetford,
/// `4000` Fort Sterling, ...), and the **bank** zone ids (`0006` Bank of
/// Thetford, `3006` Bank of Caerleon, ...) resolve to the same city, because a
/// character's location signal reports whichever zone it is standing in and a
/// city market is one market regardless of which zone the snapshot came from.
const CITY_IDS: &[(i64, &str)] = &[
    (7, "Thetford"),
    (6, "Thetford"),
    (0, "Thetford"),
    (1002, "Lymhurst"),
    (1001, "Lymhurst"),
    (1000, "Lymhurst"),
    (2004, "Bridgewatch"),
    (2003, "Bridgewatch"),
    (2000, "Bridgewatch"),
    (3008, "Martlock"),
    (3007, "Martlock"),
    (3004, "Martlock"),
    (4002, "Fort Sterling"),
    (4001, "Fort Sterling"),
    (4000, "Fort Sterling"),
    (3005, "Caerleon"),
    (3006, "Caerleon"),
    (5003, "Brecilien"),
    (5002, "Brecilien"),
    (5001, "Brecilien"),
    (5000, "Brecilien"),
    (3003, "Black Market"),
    (3002, "Highland Cross"),
    (2002, "Steppe Cross"),
];

/// Canonical market id for a city, used when a city must be written under one
/// stable id (its market zone) so rows captured under the city hub, plaza or
/// bank zone fold into the same additive slice.
#[must_use]
pub fn canonical_id(location_id: &str) -> String {
    match city_name(location_id) {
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

/// Leading numeric id of a stored location id (`0007`, `7`, and `7-HellDen` all
/// yield `7`), or `None` when the id does not start with ASCII digits.
#[must_use]
pub fn numeric_id(location_id: &str) -> Option<i64> {
    let digits: String = location_id
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    if digits.is_empty() {
        return None;
    }
    digits.parse().ok()
}

/// Canonical city name for a stored location id, if it is a known city.
///
/// Takes the leading digits of `location_id` (so `0007`, `7`, and `7-HellDen`
/// all resolve), so zero-padding and suffixes do not matter.
#[must_use]
pub fn city_name(location_id: &str) -> Option<&'static str> {
    let id = numeric_id(location_id)?;
    CITY_IDS
        .iter()
        .find(|(city_id, _)| *city_id == id)
        .map(|(_, name)| *name)
}

/// Canonical name for a location id, falling back to the raw id when unknown.
#[must_use]
pub fn city_or_raw(location_id: &str) -> String {
    city_name(location_id).map_or_else(|| location_id.to_string(), str::to_string)
}

/// Grouping key for a stored location id: the canonical city name when known,
/// the raw id otherwise.
///
/// Two ids for one market (`0006` Bank of Thetford and `0007` Thetford Market,
/// `3006` and `3005` for Caerleon, ...) return the same key so they fold into
/// one row. Unknown ids (including island and special forms) keep their raw id
/// so they never merge with a real city.
#[must_use]
pub fn canonical_location(location_id: &str) -> String {
    city_or_raw(location_id)
}

/// Whether `location_id` is one of the known market/bank/city zone ids.
#[must_use]
pub fn is_known_market_id(location_id: &str) -> bool {
    city_name(location_id).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_royal_cities_with_padding_and_suffixes() {
        assert_eq!(city_name("7"), Some("Thetford"));
        assert_eq!(city_name("0007"), Some("Thetford"));
        assert_eq!(city_name("1002"), Some("Lymhurst"));
        assert_eq!(city_name("2004"), Some("Bridgewatch"));
        assert_eq!(city_name("3008"), Some("Martlock"));
        assert_eq!(city_name("4002"), Some("Fort Sterling"));
        assert_eq!(city_name("4002-HellDen"), Some("Fort Sterling"));
        assert_eq!(city_name("5003"), Some("Brecilien"));
        assert_eq!(city_name("3005@2026"), Some("Caerleon"));
    }

    /// `opJoin` reports the *city* zone id (`0000`, `4000`, ...) or the market
    /// zone id (`0007`, `4002`, ...); both must resolve to the same city so a
    /// locally captured row merges with AODP's city-named quote.
    #[test]
    fn city_zone_ids_resolve_to_the_same_city_as_market_ids() {
        assert_eq!(city_name("0000"), Some("Thetford"));
        assert_eq!(city_name("1000"), Some("Lymhurst"));
        assert_eq!(city_name("2000"), Some("Bridgewatch"));
        assert_eq!(city_name("3004"), Some("Martlock"));
        assert_eq!(city_name("4000"), Some("Fort Sterling"));
    }

    /// Brecilien's hub (`5000`), plaza (`5001`), bank (`5002`) and market
    /// (`5003`) zones are one city: every id folds to Brecilien and its market
    /// zone id (`5003`) is the canonical write id.
    #[test]
    fn brecilien_hub_bank_and_market_ids_fold_to_one_city() {
        assert_eq!(city_name("5000"), Some("Brecilien"));
        assert_eq!(city_name("5001"), Some("Brecilien"));
        assert_eq!(city_name("5002"), Some("Brecilien"));
        assert_eq!(city_name("5003"), Some("Brecilien"));
        assert!(is_known_market_id("5000"));
        assert_eq!(canonical_location("5000"), canonical_location("5003"));
        assert_eq!(canonical_id("5000"), "5003");
        assert_eq!(canonical_id("5002"), "5003");
        assert_eq!(canonical_id("5003"), "5003");
        assert_eq!(canonical_id("0006"), "0007");
        assert_eq!(canonical_id("4008"), "4008", "unknown ids stay raw");
    }

    /// The bank/city-zone ids reported while a character is standing at a
    /// city bank (e.g. `0006` Bank of Thetford) are the same market as the
    /// city's market zone (`0007` Thetford Market).
    #[test]
    fn bank_zone_ids_resolve_to_their_city() {
        assert_eq!(city_name("0006"), Some("Thetford"));
        assert_eq!(city_name("1001"), Some("Lymhurst"));
        assert_eq!(city_name("2003"), Some("Bridgewatch"));
        assert_eq!(city_name("3007"), Some("Martlock"));
        assert_eq!(city_name("4001"), Some("Fort Sterling"));
        assert_eq!(city_name("3006"), Some("Caerleon"));
        // Unpadded and suffixed forms of the same ids resolve too.
        assert_eq!(city_name("6"), Some("Thetford"));
        assert_eq!(city_name("0006-Bank"), Some("Thetford"));
    }

    #[test]
    fn two_ids_for_one_market_share_a_canonical_name() {
        assert_eq!(city_name("0006"), city_name("0007"));
        assert_eq!(city_name("1001"), city_name("1002"));
        assert_eq!(city_name("2003"), city_name("2004"));
        assert_eq!(city_name("3007"), city_name("3008"));
        assert_eq!(city_name("4001"), city_name("4002"));
        assert_eq!(city_name("3006"), city_name("3005"));
    }

    #[test]
    fn every_known_id_resolves_and_unknowns_do_not() {
        for id in [
            "0000", "0006", "0007", "1000", "1001", "1002", "2000", "2002", "2003", "2004", "3002",
            "3003", "3004", "3005", "3006", "3007", "3008", "4000", "4001", "4002", "5000", "5001",
            "5002", "5003",
        ] {
            assert!(city_name(id).is_some(), "{id} must resolve to a city");
            assert!(is_known_market_id(id));
        }
        assert!(!is_known_market_id("4008"));
        assert!(!is_known_market_id("9999"));
        assert!(!is_known_market_id("@ISLAND@abc"));
    }

    #[test]
    fn unknown_ids_fall_back_to_raw() {
        assert_eq!(city_name("@ISLAND@abc"), None);
        assert_eq!(city_name(""), None);
        assert_eq!(city_or_raw("9999"), "9999");
        assert_eq!(numeric_id("0012-HellDen"), Some(12));
        assert_eq!(numeric_id(""), None);
    }
}
