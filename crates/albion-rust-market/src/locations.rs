//! Numeric AODP location ids to canonical city names.
//!
//! Local capture stores numeric location ids (e.g. `0007`, `4002`, sometimes
//! with a suffix like `4002-HellDen`), while the AODP `/stats/prices` response
//! keys rows by city *name*. This table bridges the two. Ids are the official
//! AODP market ids (see the AODP API docs "Location IDs").

/// Verified `(numeric id, canonical name)` pairs.
///
/// Both the **market** zone ids (the official AODP ids: `0007` Thetford Market,
/// `4002` Fort Sterling Market, ...) and the **city** zone ids (`0000` Thetford,
/// `4000` Fort Sterling, ...) resolve to the same city, because `opJoin` reports
/// whichever zone the character is standing in.
const CITY_IDS: &[(i64, &str)] = &[
    (7, "Thetford"),
    (0, "Thetford"),
    (1002, "Lymhurst"),
    (1000, "Lymhurst"),
    (2004, "Bridgewatch"),
    (2000, "Bridgewatch"),
    (3008, "Martlock"),
    (3004, "Martlock"),
    (4002, "Fort Sterling"),
    (4000, "Fort Sterling"),
    (3005, "Caerleon"),
    (5003, "Brecilien"),
    (3003, "Black Market"),
    (3002, "Highland Cross"),
    (2002, "Steppe Cross"),
];

/// Canonical city name for a stored location id, if it is a known city.
///
/// Takes the leading digits of `location_id` (so `0007`, `7`, and `7-HellDen`
/// all resolve), so zero-padding and suffixes do not matter.
#[must_use]
pub fn city_name(location_id: &str) -> Option<&'static str> {
    let digits: String = location_id
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    if digits.is_empty() {
        return None;
    }
    let id: i64 = digits.parse().ok()?;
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
        assert_eq!(city_name("4000"), Some("Fort Sterling"));
        assert_eq!(city_name("1000"), Some("Lymhurst"));
        assert_eq!(city_name("2000"), Some("Bridgewatch"));
        assert_eq!(city_name("3004"), Some("Martlock"));
    }

    #[test]
    fn unknown_ids_fall_back_to_raw() {
        assert_eq!(city_name("@ISLAND@abc"), None);
        assert_eq!(city_name(""), None);
        assert_eq!(city_or_raw("9999"), "9999");
    }
}
