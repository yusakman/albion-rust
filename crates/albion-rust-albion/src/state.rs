//! Session state tracked from join/cluster operations.

use std::collections::HashMap;

use albion_rust_core::ServerId;
use albion_rust_photon::Value;

use crate::code::{
    PARAM_HISTORY_ITEM_ID, PARAM_HISTORY_QUALITY, PARAM_HISTORY_TIMESCALE, PARAM_MESSAGE_ID,
};
use crate::location::{is_valid_location, normalize_location_id};
use crate::model::{HistoryRequest, RequestContext};

const MAX_CONTEXTS: usize = 64;

/// Where the current session location came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LocationSource {
    /// No location is known.
    #[default]
    Unknown,
    /// Restored from the store's `last_location` (never a pin).
    Seeded,
    /// Learned from a decoded Join/cluster/zone signal.
    Decoded,
    /// Pinned by an explicit operator override.
    Pinned,
}

impl LocationSource {
    #[must_use]
    pub fn label(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Seeded => "seeded",
            Self::Decoded => "decoded",
            Self::Pinned => "pinned",
        }
    }
}

/// Mutable state derived from the decoded message stream.
#[derive(Debug, Clone, Default)]
pub struct SessionState {
    pub location_id: String,
    pub location_string: String,
    pub character_id: String,
    pub character_name: String,
    pub server_id: Option<ServerId>,
    location_seeded: bool,
    location_pinned: bool,
    contexts: HashMap<u64, RequestContext>,
    latest_context: Option<RequestContext>,
    history_contexts: HashMap<u64, HistoryRequest>,
    latest_history: Option<HistoryRequest>,
}

impl SessionState {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn is_valid_location(&self) -> bool {
        is_valid_location(&self.location_id)
    }

    /// Apply an `opJoin` response (character id/name and location).
    ///
    /// Returns `true` when this Join starts a new session (a character id is
    /// present and differs from the cached one, or no character was known yet),
    /// so the caller can drop request contexts left over from the previous
    /// session.
    pub fn apply_join(&mut self, params: &std::collections::BTreeMap<u8, Value>) -> bool {
        let mut new_session = false;
        if let Some(name) = params.get(&2).and_then(value_as_string) {
            self.character_name = name;
        }
        if let Some(id) = params.get(&1).and_then(value_as_character_id) {
            if self.character_id != id {
                new_session = true;
            }
            self.character_id = id;
        }
        if let Some(location) = params.get(&8).and_then(value_as_string) {
            self.set_location(&location);
        }
        new_session
    }

    /// True when the current location is only the one restored from a previous
    /// run and has not been confirmed by a decoded message yet.
    #[must_use]
    pub fn location_is_seeded_only(&self) -> bool {
        self.location_seeded && !self.location_pinned && !self.location_id.is_empty()
    }

    /// True when the current location was pinned by the operator's override and
    /// must not be invalidated by zone changes.
    #[must_use]
    pub fn location_is_pinned(&self) -> bool {
        self.location_pinned
    }

    /// Where the current session location came from.
    #[must_use]
    pub fn location_source(&self) -> LocationSource {
        if self.location_id.is_empty() {
            LocationSource::Unknown
        } else if self.location_pinned {
            LocationSource::Pinned
        } else if self.location_seeded {
            LocationSource::Seeded
        } else {
            LocationSource::Decoded
        }
    }

    /// Release the operator's pin so the next decoded zone signal (or the
    /// seeded/decoded value) wins again.
    pub fn release_location_pin(&mut self) {
        self.location_pinned = false;
    }

    /// Clear the session location so market orders are withheld instead of
    /// being attributed to a stale city. A pinned override is kept.
    pub fn clear_location(&mut self) {
        if self.location_pinned {
            return;
        }
        self.location_id.clear();
        self.location_string.clear();
        self.location_seeded = false;
    }

    /// Learn the location from a zone/cluster signal (`raw` may be a bare zone
    /// id or `"<location>@<cluster>"`).
    ///
    /// When the signal resolves to a known location id it replaces the session
    /// location; when it names a zone that is not a city market location (wild,
    /// mists, or an unknown cluster), a seeded or previously learned city is
    /// invalidated instead of being reused, because city market orders ship
    /// `LocationId:null` and would otherwise be written to the wrong city.
    pub fn apply_zone_location(&mut self, raw: &str) -> bool {
        self.apply_location_signal(raw)
    }

    /// Apply a zone/cluster signal that names the zone as `"<location>@<cluster>"`
    /// (or an island form); a zone that resolves to no city invalidates the
    /// current location.
    pub fn apply_cluster_zone(&mut self, raw: &str) -> bool {
        self.apply_location_signal(raw)
    }

    /// Apply an `opClusterLocation` value: a cluster-metadata query, not a
    /// zone report.
    ///
    /// The client polls this operation continuously (e.g. `"ADCSEASON_12@2026"`
    /// — a season/cluster id) while standing in a city. Such a value never
    /// resolves to a zone the character is standing in, so it must **not**
    /// invalidate a city learned from a real zone signal: doing so leaves the
    /// session location empty and every city market snapshot (which ships
    /// `LocationId:null`) gets dropped as "no location" until a fresh
    /// `opChangeCluster` arrives. A value whose `@`-head *is* a resolvable
    /// location (e.g. `"5003@2026"`) still updates the session location
    /// exactly like the shared parser resolves it.
    pub fn apply_cluster_location_query(&mut self, raw: &str) -> bool {
        let location = location_from_cluster_param(raw);
        if location.is_empty() {
            tracing::info!(
                raw,
                kept = %self.location_id,
                "location_query_ignored"
            );
            return false;
        }
        self.apply_location_signal(raw)
    }

    /// Shared zone parser for both `opGetGameServerByCluster` (bare zone id)
    /// and `opChangeCluster`/`opClusterLocation` (`"<location>@<cluster>"`).
    /// Both entry points must resolve identical inputs identically.
    fn apply_location_signal(&mut self, raw: &str) -> bool {
        let location = location_from_cluster_param(raw);
        if !location.is_empty() {
            let canonical = crate::location::canonical_location(&location);
            tracing::info!(
                raw,
                location = %location,
                city = %canonical,
                was = %self.location_id,
                "location_signal"
            );
            if self.location_pinned && self.location_id != location {
                tracing::info!(
                    was = %self.location_id,
                    decoded = %location,
                    raw,
                    "location_pin_released"
                );
            }
            let changed = self.location_id != location;
            self.store_location(&location, raw);
            return changed;
        }
        let had_location = self.has_unpinned_location();
        let was = self.location_id.clone();
        self.clear_location();
        if had_location {
            tracing::info!(raw, was = %was, "location_cleared");
        }
        had_location
    }

    fn has_unpinned_location(&self) -> bool {
        !self.location_id.is_empty() && !self.location_pinned
    }

    fn store_location(&mut self, location: &str, raw: &str) {
        let previous = self.location_id.clone();
        let previous_source = self.location_source();
        let was_pinned = self.location_pinned;
        self.location_id = location.to_string();
        self.location_string = raw.trim().to_string();
        self.location_seeded = false;
        self.location_pinned = false;
        if previous != location || was_pinned {
            tracing::info!(
                from = %previous,
                to = %location,
                source = "decoded",
                was = previous_source.label(),
                "location_changed"
            );
        }
    }

    /// Apply a zone response from `opChangeCluster` (`param 0` is the new zone).
    ///
    /// A numeric/special location replaces the session location; a non-location
    /// zone id (e.g. `"0000"` wild, or an island uuid) invalidates a stale one.
    pub fn apply_change_cluster(&mut self, raw: &str) -> bool {
        self.apply_cluster_zone(raw)
    }

    /// Clear request contexts that are only valid within one game session.
    ///
    /// Called on a new Join, a server change, or a Photon challenge change; the
    /// datastore and upload queue are intentionally untouched.
    pub fn reset_transient(&mut self) {
        self.contexts.clear();
        self.latest_context = None;
        self.history_contexts.clear();
        self.latest_history = None;
    }

    /// Apply `opGetGameServerByCluster` (zone at `param 0`).
    pub fn apply_get_game_server_by_cluster(
        &mut self,
        params: &std::collections::BTreeMap<u8, Value>,
    ) {
        if let Some(zone) = params.get(&0).and_then(value_as_string) {
            self.apply_zone_location(&zone);
        }
    }

    /// Apply the cluster/location query (`param 0` = `"<location>@<cluster>"`).
    ///
    /// A resolvable zone head replaces the session location. A value that
    /// resolves to no city (the recurring cluster-metadata poll such as
    /// `"ADCSEASON_12@2026"`) leaves the current city untouched — it is a
    /// query, not a zone-leave signal.
    pub fn apply_cluster_location(&mut self, params: &std::collections::BTreeMap<u8, Value>) {
        if let Some(raw) = params.get(&0).and_then(value_as_string) {
            self.apply_cluster_location_query(&raw);
        }
    }

    /// Pre-populate the session from a previously persisted state.
    ///
    /// A live capture started mid-session never sees the `Join`/cluster change
    /// that carries the location, and city market orders ship `LocationId:null`,
    /// so without this seed every order is dropped as "unknown location". Empty
    /// fields are ignored so a stale/blank meta cannot clear a known value.
    pub fn seed(&mut self, server: Option<ServerId>, character: &str, location: &str) {
        if let Some(server) = server {
            self.server_id = Some(server);
        }
        if !character.is_empty() {
            self.character_name = character.to_string();
        }
        if !location.is_empty() {
            self.set_location(location);
            self.location_seeded = true;
            tracing::info!(value = location, source = "meta", "location_seeded");
        }
    }

    /// Update the session location if `raw` normalizes to a plausible id.
    pub fn set_location(&mut self, raw: &str) {
        let location = normalize_location_id(raw);
        if !location.is_empty() {
            self.location_id = location;
            self.location_string = raw.trim().to_string();
            self.location_seeded = false;
            self.location_pinned = false;
        }
    }

    /// Pin the session location from the operator's override. Pinned locations
    /// are not invalidated by zone changes until a decoded city is learned.
    pub fn pin_location(&mut self, raw: &str) {
        let location = normalize_location_id(raw);
        if !location.is_empty() {
            let from = self.location_id.clone();
            self.location_id = location.clone();
            self.location_string = raw.trim().to_string();
            self.location_seeded = false;
            self.location_pinned = true;
            tracing::info!(
                from = %from,
                to = %location,
                source = "pinned",
                value = raw,
                "location_changed"
            );
        }
    }

    pub fn set_server_id(&mut self, server: ServerId) {
        if self.server_id != Some(server) {
            self.server_id = Some(server);
            self.reset_transient();
        }
    }

    /// Cache an auction request context keyed by its `param 255` message id.
    pub fn record_context(&mut self, params: &std::collections::BTreeMap<u8, Value>) {
        let message_id = params.get(&PARAM_MESSAGE_ID).and_then(value_as_u64);
        let context = RequestContext {
            message_id,
            category: params.get(&1).and_then(value_as_string),
            sub_category: params.get(&2).and_then(value_as_string),
            quality: params.get(&5).and_then(value_as_i64),
            enchantment: params.get(&6).and_then(value_as_i64),
            item_ids: params
                .get(&8)
                .and_then(value_as_u16_list)
                .unwrap_or_default(),
        };

        if let Some(id) = message_id {
            if self.contexts.len() >= MAX_CONTEXTS
                && !self.contexts.contains_key(&id)
                && let Some(oldest) = self.contexts.keys().copied().next()
            {
                self.contexts.remove(&oldest);
            }
            self.contexts.insert(id, context.clone());
        }
        self.latest_context = Some(context);
    }

    /// Resolve the request context for a response, by message id or most recent.
    #[must_use]
    pub fn resolve_context(&self, message_id: Option<u64>) -> Option<RequestContext> {
        if let Some(id) = message_id {
            if let Some(context) = self.contexts.get(&id) {
                return Some(context.clone());
            }
        }
        self.latest_context.clone()
    }

    /// Cache an `AuctionGetItemAverageStats` request keyed by its message id.
    ///
    /// The `1` param carries the item id; ids 129..256 arrive as negative bytes
    /// and are corrected by adding 256.
    pub fn record_history_request(&mut self, params: &std::collections::BTreeMap<u8, Value>) {
        let message_id = params.get(&PARAM_MESSAGE_ID).and_then(value_as_u64);
        let request = HistoryRequest {
            message_id,
            item_id: params
                .get(&PARAM_HISTORY_ITEM_ID)
                .and_then(value_as_i64)
                .map(correct_item_id)
                .unwrap_or_default(),
            quality_level: params
                .get(&PARAM_HISTORY_QUALITY)
                .and_then(value_as_i64)
                .unwrap_or_default(),
            timescale: params
                .get(&PARAM_HISTORY_TIMESCALE)
                .and_then(value_as_i64)
                .unwrap_or_default(),
        };

        if let Some(id) = message_id {
            if self.history_contexts.len() >= MAX_CONTEXTS
                && !self.history_contexts.contains_key(&id)
                && let Some(oldest) = self.history_contexts.keys().copied().next()
            {
                self.history_contexts.remove(&oldest);
            }
            self.history_contexts.insert(id, request.clone());
        }
        self.latest_history = Some(request);
    }

    /// Resolve the history request for a response, by message id or most recent.
    #[must_use]
    pub fn resolve_history_request(&self, message_id: Option<u64>) -> Option<HistoryRequest> {
        if let Some(id) = message_id {
            if let Some(request) = self.history_contexts.get(&id) {
                return Some(request.clone());
            }
        }
        self.latest_history.clone()
    }
}

/// Correct the signed item id the game uses for ids 129..256.
fn correct_item_id(id: i64) -> i64 {
    if id < 0 { id + 256 } else { id }
}

fn location_from_cluster_param(raw: &str) -> String {
    let whole = normalize_location_id(raw);
    if !whole.is_empty() {
        return whole;
    }
    if let Some(uuid) = island_uuid(raw) {
        return format!("@ISLAND@{uuid}");
    }
    if let Some((head, _)) = raw.split_once('@')
        && !head.is_empty()
        && !head.starts_with('@')
    {
        return normalize_location_id(head);
    }
    String::new()
}

/// Extract the UUID from an `@ISLAND@<uuid>` / `@island@<uuid>` value.
fn island_uuid(raw: &str) -> Option<&str> {
    let lower = raw.to_ascii_lowercase();
    let index = lower.find("@island@")?;
    let candidate = &raw[index + "@island@".len()..];
    (candidate.len() == 36
        && candidate
            .bytes()
            .all(|b| b.is_ascii_hexdigit() || b == b'-'))
    .then_some(candidate)
}

fn value_as_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Bytes(bytes) | Value::ByteArray(bytes) => String::from_utf8(bytes.clone()).ok(),
        _ => None,
    }
}

fn value_as_u64(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| match value {
        Value::String(s) => s.parse().ok(),
        _ => None,
    })
}

fn value_as_i64(value: &Value) -> Option<i64> {
    value.as_i64().or_else(|| match value {
        Value::String(s) => s.parse().ok(),
        Value::Byte(b) => Some(i64::from(*b)),
        _ => None,
    })
}

fn value_as_u16_list(value: &Value) -> Option<Vec<u16>> {
    match value {
        Value::Int16Array(values) => Some(values.iter().map(|v| *v as u16).collect()),
        Value::Array(values) => values
            .iter()
            .map(|v| v.as_u64().and_then(|n| u16::try_from(n).ok()))
            .collect(),
        _ => None,
    }
}

fn value_as_character_id(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Bytes(bytes) | Value::ByteArray(bytes) if bytes.len() >= 16 => {
            Some(format_mixed_endian_uuid(&bytes[..16]))
        }
        _ => None,
    }
}

/// Reformat the game's mixed-endian 16-byte character id as a UUID string.
fn format_mixed_endian_uuid(bytes: &[u8]) -> String {
    let mut b = [0u8; 16];
    b.copy_from_slice(bytes);
    b[0..4].reverse();
    b[4..6].swap(0, 1);
    b[6..8].swap(0, 1);
    let hex: String = b.iter().map(|byte| format!("{byte:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn params(entries: &[(u8, Value)]) -> BTreeMap<u8, Value> {
        entries.iter().cloned().collect()
    }

    #[test]
    fn join_updates_identity_and_location() {
        let mut state = SessionState::new();
        state.apply_join(&params(&[
            (2, Value::String("Tester".to_string())),
            (8, Value::String("3005".to_string())),
        ]));
        assert_eq!(state.character_name, "Tester");
        assert_eq!(state.location_id, "3005");
        assert!(state.is_valid_location());
    }

    #[test]
    fn cluster_location_strips_trailing_cluster() {
        let mut state = SessionState::new();
        state.apply_cluster_location(&params(&[(0, Value::String("3005@2026".to_string()))]));
        assert_eq!(state.location_id, "3005");
        // The recurring cluster-metadata poll has no city head; it is a query,
        // not a zone-leave signal, so the learned city must survive it.
        state.apply_cluster_location(&params(&[(
            0,
            Value::String("ADCSEASON_12@2026".to_string()),
        )]));
        assert_eq!(state.location_id, "3005");
    }

    #[test]
    fn zone_signal_invalidates_seeded_city() {
        let mut state = SessionState::new();
        state.seed(None, "Volosinov", "3008");
        assert!(state.location_is_seeded_only());
        // Leaving the city for a zone with no known city id must not keep the
        // stale city, otherwise Brecilien orders would be written to Martlock.
        assert!(state.apply_cluster_zone("ADCSEASON_12@2026"));
        assert_eq!(state.location_id, "");
        assert!(!state.is_valid_location());
    }

    #[test]
    fn zone_signal_replaces_learned_city() {
        let mut state = SessionState::new();
        state.set_location("3008");
        assert!(state.apply_zone_location("4002"));
        assert_eq!(state.location_id, "4002");
        // A different zone with no city id clears the previous city.
        assert!(state.apply_cluster_zone("ADCSEASON_12@2026"));
        assert_eq!(state.location_id, "");
        assert!(state.apply_zone_location("5003"));
        assert_eq!(state.location_id, "5003");
    }

    #[test]
    fn zone_signal_keeps_pinned_override() {
        let mut state = SessionState::new();
        state.pin_location("3008");
        assert!(state.location_is_pinned());
        assert!(!state.apply_cluster_zone("ADCSEASON_12@2026"));
        assert_eq!(state.location_id, "3008");
    }

    #[test]
    fn cluster_zone_invalidates_when_zone_is_not_a_city() {
        let mut state = SessionState::new();
        state.seed(None, "", "3008");
        assert!(state.apply_cluster_zone("ADCSEASON_12@2026"));
        assert_eq!(state.location_id, "");
        assert!(state.apply_cluster_zone("3005@2026"));
        assert_eq!(state.location_id, "3005");
    }

    #[test]
    fn contexts_resolve_by_message_id_then_latest() {
        let mut state = SessionState::new();
        state.record_context(&params(&[
            (PARAM_MESSAGE_ID, Value::Int64(7)),
            (5, Value::Int64(2)),
            (6, Value::Int64(1)),
        ]));
        let context = state.resolve_context(Some(7)).expect("context");
        assert_eq!(context.quality, Some(2));
        assert_eq!(context.enchantment, Some(1));
        // Unknown id falls back to the most recent context.
        assert!(state.resolve_context(Some(99)).is_some());
    }

    #[test]
    fn character_id_is_reformatted() {
        let bytes = vec![
            0x10, 0x32, 0x54, 0x76, 0x98, 0xba, 0xdc, 0xfe, 1, 2, 3, 4, 5, 6, 7, 8,
        ];
        let id = format_mixed_endian_uuid(&bytes);
        assert_eq!(id, "76543210-ba98-fedc-0102-030405060708");
    }

    #[test]
    fn seed_restores_location_and_ignores_blanks() {
        let mut state = SessionState::new();
        state.seed(Some(ServerId::Europe), "Volosinov", "4002");
        assert_eq!(state.character_name, "Volosinov");
        assert_eq!(state.location_id, "4002");
        assert_eq!(state.server_id, Some(ServerId::Europe));

        // Blank fields must not clear what the seed already set.
        state.seed(None, "", "");
        assert_eq!(state.character_name, "Volosinov");
        assert_eq!(state.location_id, "4002");
    }

    #[test]
    fn history_request_is_cached_and_corrected() {
        let mut state = SessionState::new();
        state.record_history_request(&params(&[
            (PARAM_MESSAGE_ID, Value::Int64(7)),
            (PARAM_HISTORY_ITEM_ID, Value::Int64(2006)),
            (PARAM_HISTORY_QUALITY, Value::Int64(1)),
            (PARAM_HISTORY_TIMESCALE, Value::Int64(2)),
        ]));
        let request = state.resolve_history_request(Some(7)).expect("request");
        assert_eq!(request.item_id, 2006);
        assert_eq!(request.quality_level, 1);
        assert_eq!(request.timescale, 2);

        // Ids 129..256 arrive as negative bytes; add 256 to recover the id.
        state.record_history_request(&params(&[
            (PARAM_MESSAGE_ID, Value::Int64(9)),
            (PARAM_HISTORY_ITEM_ID, Value::Int64(-56)),
        ]));
        assert_eq!(state.resolve_history_request(Some(9)).unwrap().item_id, 200);
    }
}
