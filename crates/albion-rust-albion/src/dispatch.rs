//! Envelope dispatch: route decoded Photon messages to market-data handlers.
//!
//! Dispatch keys on the injected Albion id (`params[253]` for operations,
//! `params[252]` for events, see `docs/PROTOCOL.md` §7), falling back to the
//! code carried by the message envelope when the parameter is absent.

use std::collections::BTreeMap;

use albion_rust_photon::{MessageKind, PhotonMessage, Value};
use tracing::debug;

use crate::code::{
    OP_AUCTION_GET_ITEM_AVERAGE_STATS, OP_AUCTION_GET_OFFERS, OP_AUCTION_GET_REQUESTS,
    OP_CHANGE_CLUSTER, OP_CLUSTER_LOCATION, OP_GET_GAME_SERVER_BY_CLUSTER,
    OP_GOLD_MARKET_GET_AVERAGE_INFO, OP_JOIN, PARAM_EVENT_CODE, PARAM_GOLD_PRICES,
    PARAM_GOLD_TIMESTAMPS, PARAM_HISTORY_ITEM_AMOUNT, PARAM_HISTORY_SILVER_AMOUNT,
    PARAM_HISTORY_TIMESTAMP, PARAM_MESSAGE_ID, PARAM_OPERATION_CODE, event_name,
    is_market_histories_response, is_market_orders_response, operation_name,
};
use crate::dedup::{Deduplicator, fnv1a64_hex};
use crate::model::{
    AuctionSource, GoldPricesObservation, MarketHistoriesObservation, MarketHistoryEntry,
    MarketOrder, MarketOrdersObservation, Observation,
};
use crate::state::SessionState;

const DEFAULT_DEDUP_CAPACITY: usize = 512;
const MAX_PENDING_SNAPSHOTS: usize = 32;

/// Stateful dispatcher: owns session state and the in-memory dedup set.
#[derive(Debug)]
pub struct Dispatcher {
    state: SessionState,
    dedup: Deduplicator,
    /// Market orders seen while the session location was still unknown. They are
    /// re-attributed and emitted as soon as a location is learned (a `Join`, a
    /// cluster change, or the operator's city override), so a capture started
    /// mid-session does not silently discard the first market it sees.
    pending: Vec<PendingOrders>,
    /// Session location at the last connection-scoped reset, so a zone signal
    /// that resolves to the same city is a no-op and a different one resets.
    location_at_last_reset: String,
    /// The city the pending snapshots were buffered in (canonical comparison),
    /// so a bounce between a city's zone ids keeps them and a real city change
    /// refuses them.
    pending_city: String,
    /// Whether the session has ever known a city (so buffered snapshots are
    /// only attributed to the first city learned, never to a later one).
    had_location: bool,
}

/// A market snapshot that arrived before the session location was known.
#[derive(Debug, Clone)]
struct PendingOrders {
    source: AuctionSource,
    context: Option<crate::model::RequestContext>,
    orders: Vec<MarketOrder>,
}

impl Default for Dispatcher {
    fn default() -> Self {
        Self::new()
    }
}

impl Dispatcher {
    #[must_use]
    pub fn new() -> Self {
        Self {
            state: SessionState::new(),
            dedup: Deduplicator::new(DEFAULT_DEDUP_CAPACITY),
            pending: Vec::new(),
            location_at_last_reset: String::new(),
            pending_city: String::new(),
            had_location: false,
        }
    }

    #[must_use]
    pub fn state(&self) -> &SessionState {
        &self.state
    }

    pub fn state_mut(&mut self) -> &mut SessionState {
        &mut self.state
    }

    /// Pin the session location and emit any market orders deferred while the
    /// location was unknown (used by the operator's city override). A pinned
    /// location survives zone changes until another decoded location or a new
    /// override replaces it.
    pub fn pin_location(&mut self, location: &str) -> Vec<Observation> {
        let was = self.location_at_last_reset.clone();
        self.state.pin_location(location);
        if !was.is_empty()
            && was != self.state.location_id
            && !same_city(&was, &self.state.location_id)
        {
            if !self.pending.is_empty() {
                tracing::warn!(
                    old = %was,
                    new = %self.state.location_id,
                    rows = self.pending.len(),
                    "pending_flush_refused zone_changed"
                );
            }
            self.pending.clear();
        }
        self.location_at_last_reset = self.state.location_id.clone();
        self.pending_city.clone_from(&self.state.location_id);
        self.had_location |= !self.state.location_id.is_empty();
        self.flush_pending()
    }

    /// Drop per-connection decoder state on a cluster/connection change: the
    /// request contexts and the dedup set (so a snapshot that hashes the same
    /// after a zone change is not suppressed), and the pending queue's
    /// attribution (already-buffered rows are never re-labelled to a new city).
    /// The store and upload queue are not touched.
    pub fn reset_for_connection(&mut self, reason: &str) -> usize {
        self.state.reset_transient();
        self.dedup = Deduplicator::new(DEFAULT_DEDUP_CAPACITY);
        let dropped_pending = self.pending.len();
        self.pending.clear();
        tracing::info!(
            reason,
            dropped_pending,
            "session_reset; cleared request contexts, dedup set and pending queue"
        );
        dropped_pending
    }

    /// Drop only the per-connection fragment/dedup state on a Photon challenge
    /// or peer-id change (the socket re-established after a zone change).
    ///
    /// The request contexts are keyed by the auction `message_id` and stay
    /// valid across a reconnect: clearing them would lose the quality /
    /// enchantment fallback for a market response that straddles the
    /// transition, which is how orders end up with NULL quality and vanish
    /// from the Best-price board. So a reconnect clears the dedup set and the
    /// pending queue but keeps the contexts; a real city change clears all
    /// three (`reset_for_connection`).
    pub fn reset_for_reconnect(&mut self, reason: &str) -> usize {
        self.dedup = Deduplicator::new(DEFAULT_DEDUP_CAPACITY);
        let dropped_pending = self.pending.len();
        self.pending.clear();
        tracing::info!(
            reason,
            dropped_pending,
            "session_reset; cleared dedup set and pending queue"
        );
        dropped_pending
    }

    /// Release the operator's pin so the next decoded zone signal wins.
    pub fn release_location_pin(&mut self) {
        self.state.release_location_pin();
    }

    /// Seed the session location (a restored city, never a pin).
    pub fn seed_location(&mut self, location: &str) {
        self.state.seed(None, "", location);
        self.location_at_last_reset = self.state.location_id.clone();
        self.pending_city.clone_from(&self.state.location_id);
        self.had_location |= !self.state.location_id.is_empty();
    }

    /// Feed one decoded message, returning any observations it produced.
    pub fn handle(&mut self, message: &PhotonMessage) -> Vec<Observation> {
        match &message.kind {
            MessageKind::Encrypted => Vec::new(),
            MessageKind::Request { operation_code } => {
                let code = effective_code(&message.params, PARAM_OPERATION_CODE, *operation_code);
                self.on_operation(code, true, &message.params)
            }
            MessageKind::Response { operation_code, .. } => {
                let mut code =
                    effective_code(&message.params, PARAM_OPERATION_CODE, *operation_code);
                if is_market_orders_shape(&message.params) && !is_market_orders_response(code) {
                    code = OP_AUCTION_GET_OFFERS;
                }
                self.on_operation(code, false, &message.params)
            }
            MessageKind::Event { code } => {
                let event = effective_code(&message.params, PARAM_EVENT_CODE, *code);
                self.on_event(event, &message.params)
            }
        }
    }

    fn on_operation(
        &mut self,
        code: u16,
        is_request: bool,
        params: &BTreeMap<u8, Value>,
    ) -> Vec<Observation> {
        if is_location_code(code) {
            let raw = match code {
                OP_CHANGE_CLUSTER | OP_CLUSTER_LOCATION => params.get(&0).and_then(value_as_string),
                OP_GET_GAME_SERVER_BY_CLUSTER => params.get(&0).and_then(value_as_string),
                _ => None,
            };
            tracing::info!(
                code,
                name = operation_name(code).unwrap_or("Unknown"),
                is_request,
                raw = raw.as_deref().unwrap_or("<none>"),
                keys = ?params.keys().copied().collect::<Vec<_>>(),
                "location_message"
            );
        }
        match code {
            OP_JOIN if !is_request => {
                if self.state.apply_join(params) {
                    self.state.reset_transient();
                    debug!("new session detected; cleared transient request contexts");
                }
                self.flush_pending()
            }
            OP_GET_GAME_SERVER_BY_CLUSTER => {
                self.state.apply_get_game_server_by_cluster(params);
                self.handle_location_signal()
            }
            OP_CHANGE_CLUSTER if !is_request => {
                if let Some(raw) = params.get(&0).and_then(value_as_string) {
                    self.state.apply_change_cluster(&raw);
                }
                self.handle_location_signal()
            }
            OP_CLUSTER_LOCATION => {
                self.state.apply_cluster_location(params);
                self.handle_location_signal()
            }
            OP_AUCTION_GET_OFFERS | OP_AUCTION_GET_REQUESTS if is_request => {
                self.state.record_context(params);
                Vec::new()
            }
            OP_AUCTION_GET_ITEM_AVERAGE_STATS if is_request => {
                self.state.record_history_request(params);
                Vec::new()
            }
            OP_GOLD_MARKET_GET_AVERAGE_INFO if !is_request => self.gold_prices(params),
            _ if !is_request && is_market_histories_response(code) => self.market_histories(params),
            _ if !is_request && is_market_orders_response(code) => {
                let source = if code == OP_AUCTION_GET_OFFERS {
                    AuctionSource::Offers
                } else {
                    AuctionSource::Requests
                };
                self.market_orders(source, params)
            }
            _ => {
                debug!(
                    code,
                    name = operation_name(code).unwrap_or("Unknown"),
                    "unhandled operation"
                );
                Vec::new()
            }
        }
    }

    /// Finish a zone/location signal.
    ///
    /// * A signal that resolves to no city while a city was known leaves the
    ///   city and drops any buffered snapshots (they were browsed in the city
    ///   just left and must never be attributed to a later one).
    /// * A signal that moves to a different **city** resets the connection-scoped
    ///   decoder state (request contexts + dedup) so nothing from the previous
    ///   city pairs with a response in the new one. A move inside one city
    ///   (market -> bank -> hub, e.g. `0007` -> `0006` -> `0007` Thetford) is
    ///   the same market session: it keeps the request contexts (a request that
    ///   straddles the transition still pairs), the dedup set and the pending
    ///   queue. Buffered snapshots are flushed only when this is the first city
    ///   learned (a capture started mid-session); otherwise they are refused and
    ///   dropped.
    fn handle_location_signal(&mut self) -> Vec<Observation> {
        let current = self.state.location_id.clone();
        // Track the city the snapshot attribution belongs to. A bounce inside
        // one city (market <-> bank <-> hub) is the same market session: keep
        // the pending queue and let `flush_pending` attribute it, instead of
        // dropping snapshots buffered while the location was momentarily
        // unknown.
        if !self.pending_city.is_empty()
            && !current.is_empty()
            && !same_city(&self.pending_city, &current)
        {
            if !self.pending.is_empty() {
                tracing::warn!(
                    old = %self.pending_city,
                    new = %current,
                    rows = self.pending.len(),
                    "pending_flush_refused zone_changed"
                );
                self.pending.clear();
            }
            self.pending_city.clone_from(&current);
        }
        if current == self.location_at_last_reset {
            return self.flush_pending();
        }
        let previous = self.location_at_last_reset.clone();
        self.location_at_last_reset = current.clone();
        // Buffered snapshots are only ever attributed to a city learned from
        // an *unknown* state (a capture started mid-session). A snapshot seen
        // while a city was known (then cleared, then another city learned) is
        // refused.
        let never_had_city = previous.is_empty() && !self.had_location;
        if never_had_city && !current.is_empty() {
            self.had_location = true;
            let pending = self.flush_pending();
            self.reset_for_connection("cluster_change");
            return pending;
        }
        if !current.is_empty() {
            self.had_location = true;
        }
        // A zone id change that folds to the same city (market <-> bank <-> hub,
        // market vs city zone) is the same market session, not a connection
        // reset: keep the request contexts (a request before the bounce still
        // pairs with its response after it), the dedup set and the pending
        // queue. Only a real city change re-keys the decoder state.
        if same_city(&previous, &current) {
            return self.flush_pending();
        }
        self.reset_for_connection("cluster_change");
        Vec::new()
    }

    fn on_event(&mut self, code: u16, _params: &BTreeMap<u8, Value>) -> Vec<Observation> {
        debug!(
            code,
            name = event_name(code).unwrap_or("Unknown"),
            "unhandled event"
        );
        Vec::new()
    }

    fn gold_prices(&mut self, params: &BTreeMap<u8, Value>) -> Vec<Observation> {
        let prices = history_array(params, PARAM_GOLD_PRICES);
        let timestamps = history_array(params, PARAM_GOLD_TIMESTAMPS);
        let count = prices.len().min(timestamps.len());
        if count == 0 {
            return Vec::new();
        }
        let prices = prices[..count].to_vec();
        let timestamps = timestamps[..count].to_vec();

        let snapshot_hash = gold_hash(self.state.server_id, &prices, &timestamps);
        if !self.dedup.observe(snapshot_hash.clone()) {
            debug!(points = count, "suppressed duplicate gold snapshot");
            return Vec::new();
        }

        vec![Observation::GoldPrices(GoldPricesObservation {
            server_id: self.state.server_id,
            prices,
            timestamps,
            snapshot_hash,
        })]
    }

    fn market_orders(
        &mut self,
        source: AuctionSource,
        params: &BTreeMap<u8, Value>,
    ) -> Vec<Observation> {
        let Some(raw_orders) = params.get(&0).and_then(Value::as_string_array) else {
            return Vec::new();
        };

        let message_id = params.get(&PARAM_MESSAGE_ID).and_then(value_as_u64);
        let context = self.state.resolve_context(message_id);
        let session_location = self.state.location_id.clone();
        tracing::info!(
            source = source.as_str(),
            raw = raw_orders.len(),
            message_id = ?message_id,
            context = context.is_some(),
            session_location = %session_location,
            "market_orders_received"
        );

        let mut orders = Vec::with_capacity(raw_orders.len());
        for element in raw_orders {
            match serde_json::from_str::<MarketOrder>(element) {
                Ok(mut order) => {
                    enrich_order(&mut order, source, context.as_ref(), &session_location);
                    // Keep an order only when it resolves to a location: either
                    // its own (offers at Rest / Smugglers' Den) or the session's.
                    // This lets offers carrying their own location through even
                    // when the session location was never learned.
                    if order
                        .location_id
                        .as_deref()
                        .is_some_and(|value| !value.is_empty())
                    {
                        orders.push(order);
                    }
                }
                Err(error) => {
                    debug!(%error, "failed to parse market order JSON");
                }
            }
        }
        if orders.is_empty() {
            if raw_orders.is_empty() {
                return Vec::new();
            }
            tracing::info!(
                source = source.as_str(),
                raw = raw_orders.len(),
                session_location = %session_location,
                pending = self.pending.len(),
                "market_orders_deferred: no order resolved to a location yet"
            );
            self.buffer_pending(source, context, raw_orders);
            return Vec::new();
        }

        let snapshot_hash = snapshot_hash(source, self.state.server_id, &orders);
        if !self.dedup.observe(snapshot_hash.clone()) {
            tracing::info!(
                source = source.as_str(),
                orders = orders.len(),
                "market_orders_suppressed_duplicate"
            );
            return Vec::new();
        }
        tracing::info!(
            source = source.as_str(),
            orders = orders.len(),
            location = %self.state.location_id,
            "market_orders_emitted"
        );

        vec![Observation::MarketOrders(MarketOrdersObservation {
            source,
            server_id: self.state.server_id,
            location_id: self.state.location_id.clone(),
            context,
            snapshot_hash,
            orders,
        })]
    }

    /// Remember the orders of a location-less market response so they can be
    /// attributed once a location is known.
    fn buffer_pending(
        &mut self,
        source: AuctionSource,
        context: Option<crate::model::RequestContext>,
        raw_orders: &[String],
    ) {
        let mut orders = Vec::with_capacity(raw_orders.len());
        for element in raw_orders {
            if let Ok(order) = serde_json::from_str::<MarketOrder>(element) {
                orders.push(order);
            }
        }
        if orders.is_empty() {
            return;
        }
        if self.pending.len() >= MAX_PENDING_SNAPSHOTS {
            self.pending.remove(0);
        }
        self.pending.push(PendingOrders {
            source,
            context,
            orders,
        });
    }

    /// Emit any buffered location-less snapshots now that a location is known.
    fn flush_pending(&mut self) -> Vec<Observation> {
        if !self.state.is_valid_location() || self.pending.is_empty() {
            if !self.pending.is_empty() {
                tracing::info!(
                    pending = self.pending.len(),
                    state = if self.state.is_valid_location() {
                        "valid"
                    } else {
                        "invalid"
                    },
                    "pending_orders_waiting_for_location"
                );
            }
            return Vec::new();
        }
        let session_location = self.state.location_id.clone();
        tracing::info!(
            pending = self.pending.len(),
            location = %session_location,
            "pending_orders_flushing"
        );
        let mut observations = Vec::new();
        for pending in std::mem::take(&mut self.pending) {
            let orders: Vec<MarketOrder> = pending
                .orders
                .into_iter()
                .filter_map(|mut order| {
                    enrich_order(
                        &mut order,
                        pending.source,
                        pending.context.as_ref(),
                        &session_location,
                    );
                    let location = order.location_id.as_deref().map(str::trim).unwrap_or("");
                    if location.is_empty() {
                        None
                    } else {
                        Some(order)
                    }
                })
                .collect();
            if orders.is_empty() {
                continue;
            }
            let snapshot_hash = snapshot_hash(pending.source, self.state.server_id, &orders);
            if !self.dedup.observe(snapshot_hash.clone()) {
                continue;
            }
            observations.push(Observation::MarketOrders(MarketOrdersObservation {
                source: pending.source,
                server_id: self.state.server_id,
                location_id: session_location.clone(),
                context: pending.context,
                snapshot_hash,
                orders,
            }));
        }
        if !observations.is_empty() {
            tracing::info!(
                snapshots = observations.len(),
                location = %self.state.location_id,
                "pending_orders_attributed"
            );
        }
        observations
    }

    fn market_histories(&mut self, params: &BTreeMap<u8, Value>) -> Vec<Observation> {
        if !self.state.is_valid_location() {
            debug!("dropping market histories: session location is not valid");
            return Vec::new();
        }
        let message_id = params.get(&PARAM_MESSAGE_ID).and_then(value_as_u64);
        let Some(request) = self.state.resolve_history_request(message_id) else {
            debug!("dropping market histories: no matching request context");
            return Vec::new();
        };

        let item_amounts = history_array(params, PARAM_HISTORY_ITEM_AMOUNT);
        let silver_amounts = history_array(params, PARAM_HISTORY_SILVER_AMOUNT);
        let timestamps = history_array(params, PARAM_HISTORY_TIMESTAMP);
        let count = item_amounts
            .len()
            .min(silver_amounts.len())
            .min(timestamps.len());
        if count == 0 {
            return Vec::new();
        }

        let entries: Vec<MarketHistoryEntry> = (0..count)
            .map(|index| MarketHistoryEntry {
                item_amount: item_amounts[index],
                silver_amount: silver_amounts[index],
                timestamp: timestamps[index],
            })
            .collect();

        let snapshot_hash = histories_hash(
            self.state.server_id,
            &self.state.location_id,
            &request,
            &entries,
        );
        if !self.dedup.observe(snapshot_hash.clone()) {
            debug!(
                entries = entries.len(),
                "suppressed duplicate history snapshot"
            );
            return Vec::new();
        }

        vec![Observation::MarketHistories(MarketHistoriesObservation {
            server_id: self.state.server_id,
            location_id: self.state.location_id.clone(),
            albion_id: request.item_id,
            quality_level: request.quality_level,
            timescale: request.timescale,
            snapshot_hash,
            entries,
        })]
    }
}

fn history_array(params: &BTreeMap<u8, Value>, key: u8) -> Vec<i64> {
    params
        .get(&key)
        .and_then(value_as_i64_list)
        .unwrap_or_default()
}

fn histories_hash(
    server: Option<albion_rust_core::ServerId>,
    location: &str,
    request: &crate::model::HistoryRequest,
    entries: &[MarketHistoryEntry],
) -> String {
    let mut bytes = Vec::new();
    bytes.push(server.map_or(0, albion_rust_core::ServerId::numeric));
    bytes.extend_from_slice(location.as_bytes());
    bytes.push(b'|');
    for value in [request.item_id, request.quality_level, request.timescale] {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    for entry in entries {
        for value in [entry.item_amount, entry.silver_amount, entry.timestamp] {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
    }
    fnv1a64_hex(&bytes)
}

fn gold_hash(
    server: Option<albion_rust_core::ServerId>,
    prices: &[i64],
    timestamps: &[i64],
) -> String {
    let mut bytes = Vec::new();
    bytes.push(server.map_or(0, albion_rust_core::ServerId::numeric));
    bytes.push(b'|');
    for value in prices.iter().chain(timestamps) {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    fnv1a64_hex(&bytes)
}

fn value_as_i64_list(value: &Value) -> Option<Vec<i64>> {
    match value {
        Value::ByteArray(values) | Value::Bytes(values) => {
            Some(values.iter().map(|value| i64::from(*value)).collect())
        }
        Value::Int16Array(values) => Some(values.iter().map(|value| i64::from(*value)).collect()),
        Value::Array(values) => values.iter().map(Value::as_i64).collect(),
        other => other.as_i64().map(|value| vec![value]),
    }
}

fn enrich_order(
    order: &mut MarketOrder,
    source: AuctionSource,
    context: Option<&crate::model::RequestContext>,
    session_location: &str,
) {
    match source {
        AuctionSource::Offers => {
            // Locations with '@' (Rest / Smugglers' Den) come from the order;
            // empty (or missing/null) locations fall back to the session.
            let has_location = order
                .location_id
                .as_deref()
                .is_some_and(|value| !value.is_empty());
            if !has_location {
                order.location_id = Some(session_location.to_string());
            }
        }
        AuctionSource::Requests => {
            order.location_id = Some(session_location.to_string());
        }
    }

    if let Some(context) = context {
        if order.quality_level.is_none() {
            order.quality_level = context.quality;
        }
        if order.enchantment_level.is_none() {
            order.enchantment_level = context.enchantment;
        }
    }
    tracing::debug!(
        item = order.item_type_id.as_str(),
        location = order.location_id.as_deref().unwrap_or("<none>"),
        quality = ?order.quality_level,
        enchantment = ?order.enchantment_level,
        session_location,
        "order_enriched"
    );
}

fn snapshot_hash(
    source: AuctionSource,
    server: Option<albion_rust_core::ServerId>,
    orders: &[MarketOrder],
) -> String {
    let server = server.map_or(0, albion_rust_core::ServerId::numeric);
    let mut bytes = Vec::new();
    bytes.push(server);
    bytes.extend_from_slice(source.as_str().as_bytes());
    bytes.push(b'|');
    if let Ok(json) = serde_json::to_vec(orders) {
        bytes.extend_from_slice(&json);
    }
    fnv1a64_hex(&bytes)
}

fn is_market_orders_shape(params: &BTreeMap<u8, Value>) -> bool {
    params
        .get(&0)
        .is_some_and(|value| matches!(value, Value::StringArray(_)))
}

fn is_location_code(code: u16) -> bool {
    matches!(
        code,
        OP_JOIN | OP_GET_GAME_SERVER_BY_CLUSTER | OP_CHANGE_CLUSTER | OP_CLUSTER_LOCATION
    )
}

/// Whether two raw session location ids resolve to the same market city.
///
/// A city can report several zone ids for one market (e.g. `0007` market,
/// `0006` bank, `0000` hub all fold to Thetford; `5000`-`5003` all fold to
/// Brecilien). Ids that are genuinely unknown keep their raw value, so two
/// different unknown ids are distinct.
fn same_city(previous: &str, current: &str) -> bool {
    if previous.is_empty() || current.is_empty() {
        return false;
    }
    crate::location::canonical_location(previous) == crate::location::canonical_location(current)
}

/// Normalize a possibly byte-swapped Albion code (see the Go client's
/// `normalizeOperationCode`).
fn normalize_code(code: u16) -> u16 {
    if code <= 0x00FF {
        return code;
    }
    let swapped = code.swap_bytes();
    if swapped <= 0x00FF {
        return swapped;
    }
    if code & 0x00FF == 0 {
        return code >> 8;
    }
    code
}

fn effective_code(params: &BTreeMap<u8, Value>, key: u8, fallback: u8) -> u16 {
    params
        .get(&key)
        .and_then(value_as_u16)
        .map(normalize_code)
        .unwrap_or(u16::from(fallback))
}

fn value_as_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Bytes(bytes) | Value::ByteArray(bytes) => String::from_utf8(bytes.clone()).ok(),
        _ => None,
    }
}

fn value_as_u16(value: &Value) -> Option<u16> {
    match value {
        Value::Byte(b) => Some(u16::from(*b)),
        Value::Int16(v) => u16::try_from(*v).ok(),
        Value::Int32(v) => u16::try_from(*v).ok(),
        Value::Int64(v) => u16::try_from(*v).ok(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

fn value_as_u64(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| match value {
        Value::String(s) => s.parse().ok(),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::code::{
        OP_AUCTION_GET_OFFERS, OP_AUCTION_GET_REQUESTS, OP_CLUSTER_LOCATION,
        OP_GET_GAME_SERVER_BY_CLUSTER, OP_GOLD_MARKET_GET_AVERAGE_INFO, OP_JOIN,
        PARAM_OPERATION_CODE,
    };

    fn response(operation_code: u8, params: BTreeMap<u8, Value>) -> PhotonMessage {
        PhotonMessage {
            kind: MessageKind::Response {
                operation_code,
                return_code: 0,
                debug_message: String::new(),
            },
            params,
        }
    }

    fn request(operation_code: u8, params: BTreeMap<u8, Value>) -> PhotonMessage {
        PhotonMessage {
            kind: MessageKind::Request { operation_code },
            params,
        }
    }

    fn with_state() -> Dispatcher {
        let mut dispatcher = Dispatcher::new();
        dispatcher.state_mut().set_location("3005");
        dispatcher.location_at_last_reset = dispatcher.state().location_id.clone();
        dispatcher.had_location = true;
        dispatcher
    }

    #[test]
    fn dispatches_on_injected_operation_param() {
        let mut dispatcher = Dispatcher::new();
        // Op envelope says 1 (Photon), but params[253] identifies the Albion op.
        let message = response(
            1,
            BTreeMap::from([
                (PARAM_OPERATION_CODE, Value::Int64(i64::from(OP_JOIN))),
                (8, Value::String("3005".to_string())),
            ]),
        );
        dispatcher.handle(&message);
        assert_eq!(dispatcher.state().location_id, "3005");
    }

    #[test]
    fn join_and_cluster_track_location() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (PARAM_OPERATION_CODE, Value::Int64(i64::from(OP_JOIN))),
                (2, Value::String("Hero".to_string())),
                (8, Value::String("4002".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().character_name, "Hero");
        assert_eq!(dispatcher.state().location_id, "4002");

        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CLUSTER_LOCATION)),
                ),
                (0, Value::String("3005@2026".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "3005");
    }

    #[test]
    fn get_game_server_by_cluster_sets_location() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.handle(&request(
            OP_GET_GAME_SERVER_BY_CLUSTER as u8,
            BTreeMap::from([(0, Value::String("4002".to_string()))]),
        ));
        assert_eq!(dispatcher.state().location_id, "4002");
    }

    #[test]
    fn change_cluster_response_sets_location() {
        let mut dispatcher = Dispatcher::new();
        // opChangeCluster (41) response carries the new location in param 0.
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("4002".to_string())),
            ]),
        ));
        assert!(observations.is_empty());
        assert_eq!(dispatcher.state().location_id, "4002");
        assert!(dispatcher.state().is_valid_location());
    }

    #[test]
    fn parses_market_orders_and_fills_location() {
        let mut dispatcher = with_state();
        let orders = Value::StringArray(vec![
            r#"{"Id":1,"UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#.to_string(),
            r#"{"Id":2,"UnitPriceSilver":200,"Amount":3,"AuctionType":"offer"}"#.to_string(),
        ]);
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                ),
                (0, orders),
            ]),
        ));
        assert_eq!(observations.len(), 1);
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.source, AuctionSource::Offers);
        assert_eq!(snapshot.location_id, "3005");
        assert_eq!(snapshot.orders.len(), 2);
        assert!(snapshot.orders.iter().all(|o| o.location_id() == "3005"));
    }

    #[test]
    fn offer_order_keeps_at_location() {
        let mut dispatcher = with_state();
        let orders = Value::StringArray(vec![
            r#"{"Id":1,"LocationId":"@BLACKBANK-1","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                .to_string(),
        ]);
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                ),
                (0, orders),
            ]),
        ));
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.orders[0].location_id(), "@BLACKBANK-1");
    }

    #[test]
    fn request_orders_use_session_location_and_context_enchant() {
        let mut dispatcher = with_state();
        // Record request context first.
        dispatcher.handle(&request(
            OP_AUCTION_GET_REQUESTS as u8,
            BTreeMap::from([(PARAM_MESSAGE_ID, Value::Int64(9)), (6, Value::Int64(3))]),
        ));
        let orders = Value::StringArray(vec![
            r#"{"Id":1,"LocationId":"9999","UnitPriceSilver":100,"Amount":5,"AuctionType":"request"}"#
                .to_string(),
        ]);
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_AUCTION_GET_REQUESTS)),
                ),
                (PARAM_MESSAGE_ID, Value::Int64(9)),
                (0, orders),
            ]),
        ));
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.source, AuctionSource::Requests);
        assert_eq!(snapshot.orders[0].location_id(), "3005");
        assert_eq!(snapshot.orders[0].enchantment_level(), 3);
    }

    #[test]
    fn duplicate_snapshot_is_suppressed() {
        let mut dispatcher = with_state();
        let build = || {
            response(
                1,
                BTreeMap::from([
                    (
                        PARAM_OPERATION_CODE,
                        Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                    ),
                    (
                        0,
                        Value::StringArray(vec![
                            r#"{"Id":1,"UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                                .to_string(),
                        ]),
                    ),
                ]),
            )
        };
        assert_eq!(dispatcher.handle(&build()).len(), 1);
        assert_eq!(dispatcher.handle(&build()).len(), 0);
    }

    #[test]
    fn market_orders_are_dropped_without_valid_location() {
        let mut dispatcher = Dispatcher::new();
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                ),
                (
                    0,
                    Value::StringArray(vec![
                        r#"{"Id":1,"UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                            .to_string(),
                    ]),
                ),
            ]),
        ));
        assert!(observations.is_empty());
    }

    #[test]
    fn deferred_orders_are_emitted_once_location_is_known() {
        let mut dispatcher = Dispatcher::new();
        let orders = Value::StringArray(vec![
            r#"{"Id":1,"ItemTypeId":"T4_SOUL","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                .to_string(),
        ]);
        // No session location yet: the market snapshot is deferred, not lost.
        assert!(
            dispatcher
                .handle(&response(
                    1,
                    BTreeMap::from([
                        (
                            PARAM_OPERATION_CODE,
                            Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                        ),
                        (0, orders.clone()),
                    ]),
                ))
                .is_empty()
        );

        // A cluster change teaches the city; the deferred snapshot is emitted.
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("4008".to_string())),
            ]),
        ));
        assert_eq!(observations.len(), 1);
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.location_id, "4008");
        assert_eq!(snapshot.orders.len(), 1);
        assert_eq!(snapshot.orders[0].location_id(), "4008");

        // The pinned override path flushes deferred snapshots the same way.
        let mut dispatcher = Dispatcher::new();
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                ),
                (0, orders),
            ]),
        ));
        let observations = dispatcher.pin_location("4002");
        assert_eq!(observations.len(), 1);
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.location_id, "4002");
        assert_eq!(snapshot.orders[0].location_id(), "4002");
    }

    #[test]
    fn offer_with_own_location_is_kept_without_session_location() {
        let mut dispatcher = Dispatcher::new();
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                ),
                (
                    0,
                    Value::StringArray(vec![
                        r#"{"Id":1,"ItemTypeId":"T4_SOUL","LocationId":"4002","UnitPriceSilver":990000,"Amount":21,"AuctionType":"offer"}"#
                            .to_string(),
                    ]),
                ),
            ]),
        ));
        assert_eq!(observations.len(), 1);
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.orders.len(), 1);
        assert_eq!(snapshot.orders[0].location_id(), "4002");
    }

    #[test]
    fn seeded_location_survives_cluster_location_query() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.state_mut().seed(None, "Volosinov", "3008");
        assert_eq!(dispatcher.state().location_id, "3008");

        // `opClusterLocation` is a cluster-metadata poll (`ADCSEASON_12@2026`
        // is a season/cluster id, not a zone the character stands in), so it
        // must not clear the seeded city: city market orders ship
        // `LocationId:null` and would otherwise be dropped as "no location".
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CLUSTER_LOCATION)),
                ),
                (0, Value::String("ADCSEASON_12@2026".to_string())),
            ]),
        ));
        assert!(observations.is_empty());
        assert_eq!(dispatcher.state().location_id, "3008");
        assert!(dispatcher.state().is_valid_location());
    }

    #[test]
    fn change_cluster_with_zone_without_city_invalidates_location() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.state_mut().set_location("3008");
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("ADCSEASON_12@2026".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "");
    }

    #[test]
    fn market_orders_are_emitted_after_a_cluster_location_poll() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("5003".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "5003");

        // The poll that previously wiped the city and stalled every market
        // read until the next `opChangeCluster`.
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CLUSTER_LOCATION)),
                ),
                (0, Value::String("ADCSEASON_12@2026".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "5003");

        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                ),
                (
                    0,
                    Value::StringArray(vec![
                        r#"{"Id":1,"ItemTypeId":"T4_RELIC","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                            .to_string(),
                    ]),
                ),
            ]),
        ));
        assert_eq!(observations.len(), 1);
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.location_id, "5003");
        assert_eq!(snapshot.orders[0].location_id(), "5003");
    }

    #[test]
    fn pinned_override_survives_zone_change() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.pin_location("3008");
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CLUSTER_LOCATION)),
                ),
                (0, Value::String("ADCSEASON_12@2026".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "3008");
    }

    #[test]
    fn deferred_orders_drop_stale_attribution_after_zone_leave() {
        let mut dispatcher = Dispatcher::new();
        let orders = Value::StringArray(vec![
            r#"{"Id":1,"ItemTypeId":"T4_RELIC","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                .to_string(),
        ]);
        // Orders seen while the location is unknown are buffered.
        assert!(
            dispatcher
                .handle(&response(
                    1,
                    BTreeMap::from([
                        (
                            PARAM_OPERATION_CODE,
                            Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                        ),
                        (0, orders),
                    ]),
                ))
                .is_empty()
        );
        // Leaving for a non-city zone must not attribute them.
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("ADCSEASON_12@2026".to_string())),
            ]),
        ));
        // A pin later attributes them to the pinned city.
        let observations = dispatcher.pin_location("3008");
        assert_eq!(observations.len(), 1);
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.orders[0].location_id(), "3008");
    }

    #[test]
    fn deferred_orders_are_withheld_until_a_city_is_known() {
        let mut dispatcher = Dispatcher::new();
        let orders = Value::StringArray(vec![
            r#"{"Id":1,"ItemTypeId":"T4_RELIC","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                .to_string(),
        ]);
        assert!(
            dispatcher
                .handle(&response(
                    1,
                    BTreeMap::from([
                        (
                            PARAM_OPERATION_CODE,
                            Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                        ),
                        (0, orders.clone()),
                    ]),
                ))
                .is_empty()
        );
        // A zone with no city id must not emit the deferred snapshot.
        assert!(
            dispatcher
                .handle(&response(
                    1,
                    BTreeMap::from([
                        (
                            PARAM_OPERATION_CODE,
                            Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                        ),
                        (0, Value::String("ADCSEASON_12@2026".to_string())),
                    ]),
                ))
                .is_empty()
        );
        // Once the city is learned, the deferred snapshot is attributed to it.
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("5003".to_string())),
            ]),
        ));
        assert_eq!(observations.len(), 1);
        let Observation::MarketOrders(snapshot) = &observations[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.location_id, "5003");
        assert_eq!(snapshot.orders[0].location_id(), "5003");
    }

    #[test]
    fn parses_market_histories_from_request_response_pair() {
        let mut dispatcher = with_state();
        dispatcher.handle(&request(
            OP_AUCTION_GET_ITEM_AVERAGE_STATS as u8,
            BTreeMap::from([
                (PARAM_MESSAGE_ID, Value::Int64(7)),
                (1, Value::Int64(2006)),
                (2, Value::Int64(1)),
                (3, Value::Int64(2)),
            ]),
        ));
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_AUCTION_GET_ITEM_AVERAGE_STATS)),
                ),
                (PARAM_MESSAGE_ID, Value::Int64(7)),
                (0, Value::Array(vec![Value::Int32(10), Value::Int32(20)])),
                (
                    1,
                    Value::Array(vec![Value::Int64(1000), Value::Int64(2000)]),
                ),
                (2, Value::Array(vec![Value::Int64(1), Value::Int64(2)])),
            ]),
        ));
        assert_eq!(observations.len(), 1);
        let Observation::MarketHistories(history) = &observations[0] else {
            panic!("expected market histories");
        };
        assert_eq!(history.albion_id, 2006);
        assert_eq!(history.quality_level, 1);
        assert_eq!(history.timescale, 2);
        assert_eq!(history.location_id, "3005");
        assert_eq!(history.entries.len(), 2);
        assert_eq!(history.entries[1].silver_amount, 2000);
    }

    #[test]
    fn new_join_clears_request_contexts() {
        let mut dispatcher = with_state();
        dispatcher.handle(&request(
            OP_AUCTION_GET_OFFERS as u8,
            BTreeMap::from([(PARAM_MESSAGE_ID, Value::Int64(5)), (5, Value::Int64(2))]),
        ));
        assert!(dispatcher.state().resolve_context(Some(5)).is_some());
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (PARAM_OPERATION_CODE, Value::Int64(i64::from(OP_JOIN))),
                (1, Value::String("new-character".to_string())),
            ]),
        ));
        assert!(dispatcher.state().resolve_context(Some(5)).is_none());
    }

    #[test]
    fn parses_gold_prices_response() {
        let mut dispatcher = Dispatcher::new();
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_GOLD_MARKET_GET_AVERAGE_INFO)),
                ),
                (
                    PARAM_GOLD_PRICES,
                    Value::Array(vec![Value::Int32(3000), Value::Int32(3050)]),
                ),
                (
                    PARAM_GOLD_TIMESTAMPS,
                    Value::Array(vec![
                        Value::Int64(639_334_656_000_000_000),
                        Value::Int64(639_334_692_000_000_000),
                    ]),
                ),
            ]),
        ));
        assert_eq!(observations.len(), 1);
        let Observation::GoldPrices(gold) = &observations[0] else {
            panic!("expected gold prices");
        };
        assert_eq!(gold.prices, vec![3000, 3050]);
        assert_eq!(gold.timestamps.len(), 2);
    }

    /// L1.5 / L1.6: `opGetGameServerByCluster` (bare zone id) and
    /// `opChangeCluster`/`opClusterLocation` (`<location>@<cluster>`) resolve the
    /// same input identically, including the `@` split.
    ///
    /// The one deliberate exception is the unresolvable cluster-metadata poll
    /// (`ADCSEASON_12@2026`): as a zone signal it clears the city, as the
    /// recurring cluster query it leaves the known city alone.
    #[test]
    fn zone_and_cluster_signals_resolve_the_same_location() {
        let mut from_zone = Dispatcher::new();
        let mut from_cluster = Dispatcher::new();
        for (raw, expected) in [
            ("4002", "4002"),
            ("4002@2026", "4002"),
            ("5000", "5000"),
            ("5002@2026", "5002"),
        ] {
            from_zone.handle(&response(
                1,
                BTreeMap::from([
                    (
                        PARAM_OPERATION_CODE,
                        Value::Int64(i64::from(OP_GET_GAME_SERVER_BY_CLUSTER)),
                    ),
                    (0, Value::String(raw.to_string())),
                ]),
            ));
            from_cluster.handle(&response(
                1,
                BTreeMap::from([
                    (
                        PARAM_OPERATION_CODE,
                        Value::Int64(i64::from(OP_CLUSTER_LOCATION)),
                    ),
                    (0, Value::String(raw.to_string())),
                ]),
            ));
            assert_eq!(
                from_zone.state().location_id,
                expected,
                "opGetGameServerByCluster({raw})"
            );
            assert_eq!(
                from_cluster.state().location_id,
                expected,
                "opClusterLocation({raw})"
            );
        }
        // Both signals still share the parser: `opGetGameServerByCluster` with a
        // non-city cluster leaves the location unknown...
        let mut zone_only = Dispatcher::new();
        zone_only.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_GET_GAME_SERVER_BY_CLUSTER)),
                ),
                (0, Value::String("ADCSEASON_12@2026".to_string())),
            ]),
        ));
        assert_eq!(zone_only.state().location_id, "");
        // ...while the same value on the recurring `opClusterLocation` query is
        // ignored instead of clearing a city the client is still standing in.
        let mut cluster_only = Dispatcher::new();
        cluster_only.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("5003".to_string())),
            ]),
        ));
        cluster_only.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CLUSTER_LOCATION)),
                ),
                (0, Value::String("ADCSEASON_12@2026".to_string())),
            ]),
        ));
        assert_eq!(cluster_only.state().location_id, "5003");
    }

    /// L3.1: a cluster change resets the per-connection decoder state: the
    /// request contexts and the dedup set, so a snapshot that hashes the same
    /// in the new city is emitted, not suppressed.
    #[test]
    fn a_cluster_change_resets_decoder_contexts_and_dedup() {
        let mut dispatcher = with_state();
        dispatcher.handle(&request(
            OP_AUCTION_GET_OFFERS as u8,
            BTreeMap::from([(PARAM_MESSAGE_ID, Value::Int64(5)), (5, Value::Int64(2))]),
        ));
        assert!(dispatcher.state().resolve_context(Some(5)).is_some());

        let offer = || {
            response(
                1,
                BTreeMap::from([
                    (
                        PARAM_OPERATION_CODE,
                        Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                    ),
                    (
                        0,
                        Value::StringArray(vec![
                            r#"{"Id":1,"LocationId":"5000","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                                .to_string(),
                        ]),
                    ),
                ]),
            )
        };
        // The same order in the old city: emitted once, then deduped.
        assert_eq!(dispatcher.handle(&offer()).len(), 1);
        assert_eq!(dispatcher.handle(&offer()).len(), 0);

        // A cluster change to another city resets contexts + dedup.
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CLUSTER_LOCATION)),
                ),
                (0, Value::String("1002@2026".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "1002");
        assert!(
            dispatcher.state().resolve_context(Some(5)).is_none(),
            "request contexts from the previous city must be dropped"
        );
        assert_eq!(
            dispatcher.handle(&offer()).len(),
            1,
            "the identical snapshot in the new city must not be deduped away"
        );
    }

    /// L3.8: a snapshot buffered while the location was unknown is attributed
    /// to the first city learned (a capture started mid-session), but one
    /// buffered in a *known* city that was then cleared is never re-labelled
    /// by a later zone change.
    #[test]
    fn a_buffered_snapshot_is_not_relabelled_by_a_later_zone_change() {
        let mut dispatcher = Dispatcher::new();
        let orders = Value::StringArray(vec![
            r#"{"Id":1,"ItemTypeId":"T4_RELIC","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                .to_string(),
        ]);
        assert!(
            dispatcher
                .handle(&response(
                    1,
                    BTreeMap::from([
                        (
                            PARAM_OPERATION_CODE,
                            Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                        ),
                        (0, orders),
                    ]),
                ))
                .is_empty()
        );
        // First zone learned: the pending snapshot was browsed in this city.
        let flushed = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("4002".to_string())),
            ]),
        ));
        assert_eq!(flushed.len(), 1);
        let Observation::MarketOrders(snapshot) = &flushed[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.location_id, "4002");

        // Now a snapshot is buffered in this known city (pinned override that
        // was cleared), then the city is cleared and a different city is learned.
        let orders = Value::StringArray(vec![
            r#"{"Id":2,"ItemTypeId":"T4_RELIC","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                .to_string(),
        ]);
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("ADCSEASON_12@2026".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "");
        assert!(
            dispatcher
                .handle(&response(
                    1,
                    BTreeMap::from([
                        (
                            PARAM_OPERATION_CODE,
                            Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                        ),
                        (0, orders),
                    ]),
                ))
                .is_empty()
        );
        let observations = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("5003".to_string())),
            ]),
        ));
        assert!(
            observations.is_empty(),
            "a snapshot browsed in another city must not be labelled with the new city"
        );
    }

    #[test]
    fn duplicate_gold_snapshot_is_suppressed() {
        let mut dispatcher = Dispatcher::new();
        let build = || {
            response(
                1,
                BTreeMap::from([
                    (
                        PARAM_OPERATION_CODE,
                        Value::Int64(i64::from(OP_GOLD_MARKET_GET_AVERAGE_INFO)),
                    ),
                    (PARAM_GOLD_PRICES, Value::Array(vec![Value::Int32(3000)])),
                    (
                        PARAM_GOLD_TIMESTAMPS,
                        Value::Array(vec![Value::Int64(639_334_656_000_000_000)]),
                    ),
                ]),
            )
        };
        assert_eq!(dispatcher.handle(&build()).len(), 1);
        assert_eq!(dispatcher.handle(&build()).len(), 0);
    }

    /// Bug 1: a jump between two zone ids of the same city (Thetford market
    /// `0007` -> bank `0006` -> market `0007`) is the same market session. It
    /// must not reset the decoder state: the request contexts (quality /
    /// enchant fallback), the dedup set and the pending queue all survive.
    #[test]
    fn an_intra_city_bounce_does_not_reset_decoder_state() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("0007".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "0007");

        dispatcher.handle(&request(
            OP_AUCTION_GET_OFFERS as u8,
            BTreeMap::from([(PARAM_MESSAGE_ID, Value::Int64(5)), (5, Value::Int64(2))]),
        ));
        assert!(dispatcher.state().resolve_context(Some(5)).is_some());

        let offer = || {
            response(
                1,
                BTreeMap::from([
                    (
                        PARAM_OPERATION_CODE,
                        Value::Int64(i64::from(OP_AUCTION_GET_OFFERS)),
                    ),
                    (
                        0,
                        Value::StringArray(vec![
                            r#"{"Id":1,"LocationId":"0007","UnitPriceSilver":100,"Amount":5,"AuctionType":"offer"}"#
                                .to_string(),
                        ]),
                    ),
                ]),
            )
        };
        assert_eq!(dispatcher.handle(&offer()).len(), 1);

        // Walk to the bank (Thetford 0006) and back to the market (0007).
        for zone in ["0006", "0007"] {
            dispatcher.handle(&response(
                1,
                BTreeMap::from([
                    (
                        PARAM_OPERATION_CODE,
                        Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                    ),
                    (0, Value::String(zone.to_string())),
                ]),
            ));
            assert!(dispatcher.state().resolve_context(Some(5)).is_some());
        }
        assert_eq!(
            dispatcher.handle(&offer()).len(),
            0,
            "the identical snapshot in the same city must still be deduped"
        );
    }

    /// A bounce across a city's zone ids does not drop a snapshot buffered
    /// while the location was momentarily unknown.
    #[test]
    fn a_bank_bounce_does_not_drop_pending_snapshots() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("0007".to_string())),
            ]),
        ));
        dispatcher.pending.push(PendingOrders {
            source: AuctionSource::Offers,
            context: None,
            orders: vec![MarketOrder {
                id: 1,
                item_type_id: "T4_RELIC".to_string(),
                location_id: Some("0007".to_string()),
                unit_price_silver: 100,
                amount: 5,
                auction_type: "offer".to_string(),
                ..Default::default()
            }],
        });
        // Walk to the bank: same city (Thetford 0006), pending is kept and
        // flushed under the new zone id.
        let flushed = dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("0006".to_string())),
            ]),
        ));
        assert_eq!(flushed.len(), 1);
        let Observation::MarketOrders(snapshot) = &flushed[0] else {
            panic!("expected market orders");
        };
        assert_eq!(snapshot.location_id, "0006");
    }

    /// A real city change still resets the decoder state (the existing L3.1
    /// contract), and Thetford's zone ids fold together for it.
    #[test]
    fn a_real_city_change_still_resets_decoder_contexts() {
        let mut dispatcher = Dispatcher::new();
        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CHANGE_CLUSTER)),
                ),
                (0, Value::String("0007".to_string())),
            ]),
        ));
        dispatcher.handle(&request(
            OP_AUCTION_GET_OFFERS as u8,
            BTreeMap::from([(PARAM_MESSAGE_ID, Value::Int64(5)), (5, Value::Int64(2))]),
        ));
        assert!(dispatcher.state().resolve_context(Some(5)).is_some());

        dispatcher.handle(&response(
            1,
            BTreeMap::from([
                (
                    PARAM_OPERATION_CODE,
                    Value::Int64(i64::from(OP_CLUSTER_LOCATION)),
                ),
                (0, Value::String("5003@2026".to_string())),
            ]),
        ));
        assert_eq!(dispatcher.state().location_id, "5003");
        assert!(
            dispatcher.state().resolve_context(Some(5)).is_none(),
            "a different city drops the previous city's request contexts"
        );
    }
}
