use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;

use crate::generated::{
    BalancesCheckReq, BalancesCheckResponse, StreamBalance, StreamCustomerSnapshot,
    StreamServerFrame,
};
use crate::quanta::parse_quanta;

pub const MAX_SUBSCRIBE_IDS_PER_FRAME: usize = 256;
pub const DEFAULT_MAX_CACHED_CUSTOMERS: usize = 1_000;
pub const SERVED_BY_CACHE: &str = "cache";

#[derive(Debug, Clone, Default)]
pub struct StreamCacheOptions {
    pub max_customers: Option<usize>,
    pub max_min_seq_entries: Option<usize>,
}

#[derive(Debug)]
struct LruMap<V> {
    next_tick: u64,
    entries: HashMap<String, (u64, V)>,
    order: BTreeMap<u64, String>,
}

impl<V> Default for LruMap<V> {
    fn default() -> Self {
        Self {
            next_tick: 0,
            entries: HashMap::new(),
            order: BTreeMap::new(),
        }
    }
}

impl<V> LruMap<V> {
    fn len(&self) -> usize {
        self.entries.len()
    }

    fn contains(&self, key: &str) -> bool {
        self.entries.contains_key(key)
    }

    fn get(&self, key: &str) -> Option<&V> {
        self.entries.get(key).map(|(_, v)| v)
    }

    fn touch_mru(&mut self, key: String, val: V) {
        self.next_tick = self.next_tick.wrapping_add(1);
        let tick = self.next_tick;
        if let Some((old_tick, _)) = self.entries.get(&key) {
            let old = *old_tick;
            self.order.remove(&old);
        }
        self.order.insert(tick, key.clone());
        self.entries.insert(key, (tick, val));
    }

    fn touch_existing_mru(&mut self, key: &str) {
        if let Some((old_tick, _)) = self.entries.get_mut(key) {
            let old = *old_tick;
            self.next_tick = self.next_tick.wrapping_add(1);
            let tick = self.next_tick;
            *old_tick = tick;
            self.order.remove(&old);
            self.order.insert(tick, key.to_string());
        }
    }

    fn set_in_place(&mut self, key: &str, val: V) {
        if let Some((_, existing)) = self.entries.get_mut(key) {
            *existing = val;
        }
    }

    fn remove(&mut self, key: &str) -> bool {
        if let Some((tick, _)) = self.entries.remove(key) {
            self.order.remove(&tick);
            true
        } else {
            false
        }
    }

    fn pop_oldest(&mut self) -> Option<String> {
        let (&tick, _) = self.order.iter().next()?;
        let key = self.order.remove(&tick)?;
        self.entries.remove(&key);
        Some(key)
    }

    fn keys(&self) -> Vec<String> {
        self.order.values().cloned().collect()
    }

    fn clear_values(&mut self, mut make_empty: impl FnMut() -> V) {
        for (_, val) in self.entries.values_mut() {
            *val = make_empty();
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }
}

#[derive(Debug, Default)]
struct CacheInner {
    connected: bool,
    has_cursor: bool,
    recording_id: Option<i64>,
    last_event_seq: u64,
    watched: LruMap<Option<StreamCustomerSnapshot>>,
    min_seq: LruMap<u64>,
}

impl CacheInner {
    fn required_min_seq(&self, customer_id: &str, explicit_min_seq: Option<u64>) -> u64 {
        let tracked = self.min_seq.get(customer_id).copied().unwrap_or(0);
        let explicit = explicit_min_seq.unwrap_or(0);
        tracked.max(explicit)
    }

    fn get_cached_customer(
        &mut self,
        customer_id: &str,
        now_ms: i64,
        explicit_min_seq: Option<u64>,
    ) -> Option<StreamCustomerSnapshot> {
        if !self.connected {
            return None;
        }
        let req_seq = self.required_min_seq(customer_id, explicit_min_seq);
        let snap = self.watched.get(customer_id)?.as_ref()?;
        if let Some(valid_until) = snap.valid_until_ms {
            if now_ms >= valid_until {
                return None;
            }
        }
        if snap.event_seq < req_seq {
            return None;
        }
        let cloned = snap.clone();
        self.watched.touch_existing_mru(customer_id);
        Some(cloned)
    }
}

pub struct CustomerStreamCache {
    pub max_customers: usize,
    pub max_min_seq_entries: usize,
    inner: Mutex<CacheInner>,
}

impl Default for CustomerStreamCache {
    fn default() -> Self {
        Self::new(StreamCacheOptions::default())
    }
}

impl CustomerStreamCache {
    pub fn new(opts: StreamCacheOptions) -> Self {
        let max_customers = opts.max_customers.unwrap_or(DEFAULT_MAX_CACHED_CUSTOMERS);
        let default_min_seq = (max_customers.saturating_mul(4)).max(1_024);
        let max_min_seq_entries = opts.max_min_seq_entries.unwrap_or(default_min_seq).max(1);
        Self {
            max_customers,
            max_min_seq_entries,
            inner: Mutex::new(CacheInner::default()),
        }
    }

    pub fn is_connected(&self) -> bool {
        self.inner.lock().expect("cache lock").connected
    }

    pub fn watched_ids(&self) -> Vec<String> {
        self.inner.lock().expect("cache lock").watched.keys()
    }

    pub fn watch(&self, customer_ids: &[String]) -> (Vec<String>, Vec<String>) {
        if self.max_customers == 0 {
            return (Vec::new(), Vec::new());
        }
        let mut guard = self.inner.lock().expect("cache lock");
        let mut added_order: Vec<String> = Vec::new();
        let mut added_set: BTreeSet<String> = BTreeSet::new();
        let mut evicted: Vec<String> = Vec::new();

        for cid in customer_ids {
            if guard.watched.contains(cid) {
                guard.watched.touch_existing_mru(cid);
            } else {
                guard.watched.touch_mru(cid.clone(), None);
                added_order.push(cid.clone());
                added_set.insert(cid.clone());
            }
        }

        while guard.watched.len() > self.max_customers {
            let Some(oldest) = guard.watched.pop_oldest() else {
                break;
            };
            if !added_set.remove(&oldest) {
                evicted.push(oldest);
            }
        }

        let added = added_order
            .into_iter()
            .filter(|cid| added_set.contains(cid))
            .collect();
        (added, evicted)
    }

    pub fn unwatch(&self, customer_ids: &[String]) -> Vec<String> {
        let mut guard = self.inner.lock().expect("cache lock");
        let mut removed = Vec::new();
        for cid in customer_ids {
            if guard.watched.remove(cid) {
                removed.push(cid.clone());
            }
        }
        removed
    }

    pub fn subscribe_chunks(&self, ids: Option<&[String]>) -> Vec<Vec<String>> {
        let owned;
        let slice: &[String] = match ids {
            Some(s) => s,
            None => {
                owned = self.watched_ids();
                &owned
            }
        };
        slice
            .chunks(MAX_SUBSCRIBE_IDS_PER_FRAME)
            .map(|c| c.to_vec())
            .collect()
    }

    pub fn note_mutation_seq(&self, customer_id: &str, event_seq: u64) {
        if event_seq == 0 {
            return;
        }
        let mut guard = self.inner.lock().expect("cache lock");
        let prev = guard.min_seq.get(customer_id).copied().unwrap_or(0);
        guard
            .min_seq
            .touch_mru(customer_id.to_string(), prev.max(event_seq));
        while guard.min_seq.len() > self.max_min_seq_entries {
            if guard.min_seq.pop_oldest().is_none() {
                break;
            }
        }
    }

    pub fn required_min_seq(&self, customer_id: &str, explicit_min_seq: Option<u64>) -> u64 {
        self.inner
            .lock()
            .expect("cache lock")
            .required_min_seq(customer_id, explicit_min_seq)
    }

    pub fn get_cached_customer(
        &self,
        customer_id: &str,
        now_ms: i64,
        explicit_min_seq: Option<u64>,
    ) -> Option<StreamCustomerSnapshot> {
        self.inner
            .lock()
            .expect("cache lock")
            .get_cached_customer(customer_id, now_ms, explicit_min_seq)
    }

    pub fn evaluate_local_check(
        &self,
        req: &BalancesCheckReq,
        idempotency_key: Option<&str>,
        now_ms: i64,
    ) -> Option<BalancesCheckResponse> {
        if req.send_event == Some(true) {
            return None;
        }
        if req.consistency.as_deref() == Some("strong") {
            return None;
        }
        if idempotency_key.is_some() {
            return None;
        }
        if req
            .overage_behavior
            .as_deref()
            .is_some_and(|v| v != "cap_or_reject")
        {
            return None;
        }
        if req.properties.as_ref().is_some_and(|p| !p.is_empty()) {
            return None;
        }
        if req.entity_id.as_deref() == Some("") {
            return None;
        }

        let required_q = parse_quanta(&req.required)?;
        if required_q < 0 {
            return None;
        }

        let snap = self.get_cached_customer(&req.customer_id, now_ms, req.min_seq)?;
        let matches: Vec<&StreamBalance> = match req.entity_id.as_deref() {
            Some(entity_id) => snap
                .balances
                .iter()
                .filter(|b| {
                    b.feature_id.as_deref() == Some(req.feature_id.as_str())
                        && b.entity_id.as_deref() == Some(entity_id)
                })
                .collect(),
            None => snap
                .balances
                .iter()
                .filter(|b| {
                    b.feature_id.as_deref() == Some(req.feature_id.as_str()) && b.entity_idx == 0
                })
                .collect(),
        };

        if matches.len() != 1 {
            return None;
        }
        let bal = matches[0];
        if !bal.local_check_eligible {
            return None;
        }
        let remaining_q = parse_quanta(&bal.remaining)?;

        Some(BalancesCheckResponse {
            allowed: remaining_q >= required_q,
            unlimited: false,
            granted: bal.granted.clone(),
            usage: bal.usage.clone(),
            remaining: bal.remaining.clone(),
            credit_system_idx: 0,
            exposure_band: None,
            amount_owed: None,
            replayed: false,
            event_seq: snap.event_seq,
            served_by: Some(SERVED_BY_CACHE.to_string()),
        })
    }

    pub fn apply_server_frame(&self, frame: &StreamServerFrame) {
        let mut guard = self.inner.lock().expect("cache lock");
        match frame {
            StreamServerFrame::Hello(h) => {
                let recording_changed = guard.has_cursor && h.recording_id != guard.recording_id;
                let seq_regressed = guard.has_cursor && h.event_seq < guard.last_event_seq;
                if recording_changed || seq_regressed {
                    guard.watched.clear_values(|| None);
                    guard.min_seq.clear();
                }
                guard.connected = true;
                guard.has_cursor = true;
                guard.recording_id = h.recording_id;
                guard.last_event_seq = h.event_seq;
            }
            StreamServerFrame::Snapshot(s) => {
                let cust = &s.customer;
                if guard.has_cursor && cust.recording_id != guard.recording_id {
                    return;
                }
                if !guard.has_cursor {
                    guard.has_cursor = true;
                    guard.recording_id = cust.recording_id;
                }
                guard.last_event_seq = guard.last_event_seq.max(cust.event_seq);
                if !guard.watched.contains(&cust.id) {
                    return;
                }
                if let Some(Some(existing)) = guard.watched.get(&cust.id) {
                    if existing.event_seq > cust.event_seq {
                        return;
                    }
                }
                guard.watched.touch_mru(cust.id.clone(), Some(cust.clone()));
            }
            StreamServerFrame::Invalidate(inv) => {
                guard.last_event_seq = guard.last_event_seq.max(inv.event_seq);
                if guard.watched.contains(&inv.customer_id) {
                    guard.watched.set_in_place(&inv.customer_id, None);
                }
            }
            StreamServerFrame::CatalogChanged(cc) => {
                guard.last_event_seq = guard.last_event_seq.max(cc.event_seq);
                guard.watched.clear_values(|| None);
            }
            StreamServerFrame::ResyncRequired(rs) => {
                guard.watched.clear_values(|| None);
                let recording_changed = guard.has_cursor && rs.recording_id != guard.recording_id;
                let seq_regressed = guard.has_cursor && rs.event_seq < guard.last_event_seq;
                if recording_changed || (rs.reason == "replica_reset" && seq_regressed) {
                    guard.min_seq.clear();
                }
                if rs.reason == "replica_unavailable" {
                    guard.connected = false;
                    guard.has_cursor = false;
                } else {
                    if rs.reason != "lagged" {
                        guard.connected = true;
                    }
                    guard.has_cursor = guard.connected;
                }
                guard.recording_id = rs.recording_id;
                guard.last_event_seq = rs.event_seq;
            }
            StreamServerFrame::Unsubscribed(_)
            | StreamServerFrame::Pong(_)
            | StreamServerFrame::Error(_)
            | StreamServerFrame::Response(_) => {}
        }
    }

    pub fn mark_disconnected(&self) {
        let mut guard = self.inner.lock().expect("cache lock");
        guard.connected = false;
        guard.watched.clear_values(|| None);
    }

    pub fn reconnect_query(&self) -> String {
        let guard = self.inner.lock().expect("cache lock");
        if !guard.has_cursor {
            return String::new();
        }
        match guard.recording_id {
            Some(rid) => format!("recording_id={rid}&last_event_seq={}", guard.last_event_seq),
            None => format!("last_event_seq={}", guard.last_event_seq),
        }
    }
}
