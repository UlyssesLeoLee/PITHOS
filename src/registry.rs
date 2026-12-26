use crate::model::PROTOCOL_VERSION;
use crate::{Command, DbError, Engine, Response, Result};
use std::collections::HashMap;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

struct SlotState {
    engine: Arc<dyn Engine>,
    in_flight: usize,
    transitioning: bool,
    generation: u64,
}
struct Slot {
    state: Mutex<SlotState>,
    idle: Condvar,
}

/// Admission barrier: new operations are rejected while a plugin is quiescing.
/// A completed operation decrements in_flight even if it returned an error.
struct Lease {
    slot: Arc<Slot>,
}
impl Drop for Lease {
    fn drop(&mut self) {
        if let Ok(mut state) = self.slot.state.lock() {
            state.in_flight = state.in_flight.saturating_sub(1);
            if state.in_flight == 0 {
                self.slot.idle.notify_all();
            }
        }
    }
}

#[derive(Default)]
pub struct PluginManager {
    slots: RwLock<HashMap<String, Arc<Slot>>>,
}
impl PluginManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, route: &str, engine: Arc<dyn Engine>) -> Result<()> {
        if route.is_empty() {
            return Err(DbError::Invalid("empty route".into()));
        }
        engine.health()?;
        let descriptor = engine.descriptor();
        if descriptor.protocol != PROTOCOL_VERSION {
            return Err(DbError::Incompatible("plugin protocol version".into()));
        }
        let mut slots = self
            .slots
            .write()
            .map_err(|_| DbError::Plugin("registry lock poisoned".into()))?;
        if slots.contains_key(route) {
            return Err(DbError::Invalid("duplicate route".into()));
        }
        slots.insert(
            route.into(),
            Arc::new(Slot {
                state: Mutex::new(SlotState {
                    engine,
                    in_flight: 0,
                    transitioning: false,
                    generation: 1,
                }),
                idle: Condvar::new(),
            }),
        );
        Ok(())
    }

    fn slot(&self, route: &str) -> Result<Arc<Slot>> {
        self.slots
            .read()
            .map_err(|_| DbError::Plugin("registry lock poisoned".into()))?
            .get(route)
            .cloned()
            .ok_or_else(|| DbError::Missing(route.into()))
    }

    pub fn execute(&self, route: &str, command: Command) -> Result<Response> {
        let slot = self.slot(route)?;
        let engine = {
            let mut state = slot
                .state
                .lock()
                .map_err(|_| DbError::Plugin("slot lock poisoned".into()))?;
            if state.transitioning {
                return Err(DbError::Busy("plugin transition in progress".into()));
            }
            state.in_flight += 1;
            Arc::clone(&state.engine)
        };
        let _lease = Lease { slot };
        engine.execute(command)
    }

    pub fn generation(&self, route: &str) -> Result<u64> {
        Ok(self
            .slot(route)?
            .state
            .lock()
            .map_err(|_| DbError::Plugin("slot lock poisoned".into()))?
            .generation)
    }

    /// Safe routing switchover for the SAME dataset identity (no data migration).
    /// The loader is called only after all admitted requests complete.
    /// If loading/health/compatibility fails, the old engine stays active.
    pub fn hot_swap_with<F>(&self, route: &str, timeout: Duration, loader: F) -> Result<u64>
    where
        F: FnOnce() -> Result<Arc<dyn Engine>>,
    {
        let slot = self.slot(route)?;
        let deadline = Instant::now() + timeout;
        let old_description;
        {
            let mut state = slot
                .state
                .lock()
                .map_err(|_| DbError::Plugin("slot lock poisoned".into()))?;
            if state.transitioning {
                return Err(DbError::Busy("already transitioning".into()));
            }
            state.transitioning = true;
            while state.in_flight > 0 {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    state.transitioning = false;
                    slot.idle.notify_all();
                    return Err(DbError::Busy("quiesce timeout; old plugin retained".into()));
                }
                let (next, wait_result) = slot
                    .idle
                    .wait_timeout(state, remaining)
                    .map_err(|_| DbError::Plugin("condition variable poisoned".into()))?;
                state = next;
                if wait_result.timed_out() && state.in_flight > 0 {
                    state.transitioning = false;
                    slot.idle.notify_all();
                    return Err(DbError::Busy("quiesce timeout; old plugin retained".into()));
                }
            }
            old_description = state.engine.descriptor();
        }
        // Keep admission closed while loading and validating the candidate.
        let candidate = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let new_engine = loader()?;
            let new_description = new_engine.descriptor();
            if new_description.protocol != PROTOCOL_VERSION
                || new_description.model != old_description.model
                || new_description.storage_id != old_description.storage_id
            {
                return Err(DbError::Incompatible(
                    "model/protocol/storage identity mismatch; explicit migration needed".into(),
                ));
            }
            new_engine.health()?;
            Ok(new_engine)
        }))
        .map_err(|_| DbError::Plugin("candidate plugin panicked; old plugin retained".into()))
        .and_then(|result| result);
        let mut state = slot
            .state
            .lock()
            .map_err(|_| DbError::Plugin("slot lock poisoned".into()))?;
        let result = match candidate {
            Ok(engine) => {
                state.engine = engine;
                state.generation += 1;
                Ok(state.generation)
            }
            Err(e) => Err(e),
        };
        state.transitioning = false;
        slot.idle.notify_all();
        result
    }
}

// ---------------------------------------------------------------------------
// P5.8: Multi-generation traffic registry (blue/green + canary).
// ---------------------------------------------------------------------------

use crate::rolling_upgrade::Version;

/// Snapshot of one registered generation.
#[derive(Debug, Clone, PartialEq)]
pub struct GenerationInfo {
    pub id: u64,
    pub version: Version,
    pub weight: u32,
    pub draining: bool,
    pub in_flight: usize,
    pub ok: u64,
    pub err: u64,
}

struct GenState {
    version: Version,
    weight: u32,
    draining: bool,
    in_flight: usize,
    ok: u64,
    err: u64,
}

#[derive(Default)]
struct RegState {
    gens: std::collections::BTreeMap<u64, GenState>,
    next_id: u64,
    /// Last traffic switch (from, to), kept for instant rollback.
    last_switch: Option<(u64, u64)>,
}

/// Weighted multi-generation router. Requests are routed deterministically by
/// key hash across generations with weight > 0 that are not draining, so a
/// drained generation never receives new traffic and keys fail over to the
/// remaining healthy generations without failed requests.
#[derive(Default)]
pub struct GenerationRegistry {
    state: Mutex<RegState>,
    idle: Condvar,
}

fn fnv1a(key: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in key.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

impl GenerationRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> Result<std::sync::MutexGuard<'_, RegState>> {
        self.state
            .lock()
            .map_err(|_| DbError::Plugin("generation registry poisoned".into()))
    }

    /// Register a generation serving `version` with an initial traffic weight.
    pub fn register_generation(&self, version: Version, weight: u32) -> Result<u64> {
        let mut state = self.lock()?;
        state.next_id += 1;
        let id = state.next_id;
        state.gens.insert(
            id,
            GenState {
                version,
                weight,
                draining: false,
                in_flight: 0,
                ok: 0,
                err: 0,
            },
        );
        Ok(id)
    }

    pub fn generations(&self) -> Vec<GenerationInfo> {
        self.lock()
            .map(|s| {
                s.gens
                    .iter()
                    .map(|(&id, g)| GenerationInfo {
                        id,
                        version: g.version,
                        weight: g.weight,
                        draining: g.draining,
                        in_flight: g.in_flight,
                        ok: g.ok,
                        err: g.err,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn generation(&self, id: u64) -> Result<GenerationInfo> {
        let state = self.lock()?;
        let g = state
            .gens
            .get(&id)
            .ok_or_else(|| DbError::Missing(format!("generation {id}")))?;
        Ok(GenerationInfo {
            id,
            version: g.version,
            weight: g.weight,
            draining: g.draining,
            in_flight: g.in_flight,
            ok: g.ok,
            err: g.err,
        })
    }

    pub fn set_weight(&self, id: u64, weight: u32) -> Result<()> {
        let mut state = self.lock()?;
        let g = state
            .gens
            .get_mut(&id)
            .ok_or_else(|| DbError::Missing(format!("generation {id}")))?;
        if g.draining {
            return Err(DbError::Busy(format!("generation {id} is draining")));
        }
        g.weight = weight;
        Ok(())
    }

    /// Deterministically route a request key to a live generation.
    pub fn route(&self, key: &str) -> Result<u64> {
        let state = self.lock()?;
        let total: u64 = state
            .gens
            .values()
            .filter(|g| !g.draining && g.weight > 0)
            .map(|g| u64::from(g.weight))
            .sum();
        if total == 0 {
            return Err(DbError::Busy("no generation accepts traffic".into()));
        }
        let mut pick = fnv1a(key) % total;
        for (&id, g) in state.gens.iter() {
            if g.draining || g.weight == 0 {
                continue;
            }
            if pick < u64::from(g.weight) {
                return Ok(id);
            }
            pick -= u64::from(g.weight);
        }
        Err(DbError::Plugin("routing weight mismatch".into()))
    }

    /// Admit a request against a generation; rejected while draining or at
    /// zero weight. The returned guard releases the in-flight slot on drop.
    pub fn request(&self, id: u64) -> Result<RequestGuard<'_>> {
        let mut state = self.lock()?;
        let g = state
            .gens
            .get_mut(&id)
            .ok_or_else(|| DbError::Missing(format!("generation {id}")))?;
        if g.draining {
            return Err(DbError::Busy(format!("generation {id} is draining")));
        }
        if g.weight == 0 {
            return Err(DbError::Busy(format!("generation {id} accepts no traffic")));
        }
        g.in_flight += 1;
        Ok(RequestGuard { registry: self, id })
    }

    fn release(&self, id: u64) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(g) = state.gens.get_mut(&id) {
                g.in_flight = g.in_flight.saturating_sub(1);
                if g.in_flight == 0 {
                    self.idle.notify_all();
                }
            }
        }
    }

    /// Record a request outcome for error-rate monitoring.
    pub fn record_result(&self, id: u64, ok: bool) -> Result<()> {
        let mut state = self.lock()?;
        let g = state
            .gens
            .get_mut(&id)
            .ok_or_else(|| DbError::Missing(format!("generation {id}")))?;
        if ok {
            g.ok += 1;
        } else {
            g.err += 1;
        }
        Ok(())
    }

    pub fn error_rate(&self, id: u64) -> Result<f64> {
        let state = self.lock()?;
        let g = state
            .gens
            .get(&id)
            .ok_or_else(|| DbError::Missing(format!("generation {id}")))?;
        let total = g.ok + g.err;
        if total == 0 {
            return Ok(0.0);
        }
        Ok(g.err as f64 / total as f64)
    }

    /// Canary promotion: all traffic moves to `id` atomically.
    pub fn promote(&self, id: u64) -> Result<()> {
        let mut state = self.lock()?;
        if !state.gens.contains_key(&id) {
            return Err(DbError::Missing(format!("generation {id}")));
        }
        let previous = state
            .gens
            .iter()
            .filter(|(&gid, g)| gid != id && !g.draining)
            .max_by_key(|(_, g)| g.weight)
            .map(|(&gid, _)| gid);
        for (&gid, g) in state.gens.iter_mut() {
            g.weight = if gid == id { 100 } else { 0 };
        }
        if let Some(from) = previous {
            state.last_switch = Some((from, id));
        }
        Ok(())
    }

    /// Blue/green instant switch: move all of `from`'s weight to `to`.
    pub fn switch_traffic(&self, from: u64, to: u64) -> Result<()> {
        let mut state = self.lock()?;
        if from == to {
            return Err(DbError::Invalid("switch source equals target".into()));
        }
        if !state.gens.contains_key(&from) || !state.gens.contains_key(&to) {
            return Err(DbError::Missing("switch generation".into()));
        }
        let weight = state.gens[&from].weight;
        state.gens.get_mut(&from).unwrap().weight = 0;
        state.gens.get_mut(&to).unwrap().weight += weight;
        state.last_switch = Some((from, to));
        Ok(())
    }

    /// Instant rollback of the last switch/promotion.
    pub fn rollback(&self) -> Result<(u64, u64)> {
        let mut state = self.lock()?;
        let (from, to) = state
            .last_switch
            .ok_or_else(|| DbError::Invalid("no switch to roll back".into()))?;
        let weight = state.gens[&to].weight;
        state.gens.get_mut(&to).unwrap().weight = 0;
        state.gens.get_mut(&from).unwrap().weight += weight;
        state.last_switch = None;
        Ok((to, from))
    }

    /// Stop routing new traffic to a generation.
    pub fn begin_drain(&self, id: u64) -> Result<()> {
        let mut state = self.lock()?;
        let g = state
            .gens
            .get_mut(&id)
            .ok_or_else(|| DbError::Missing(format!("generation {id}")))?;
        g.draining = true;
        g.weight = 0;
        Ok(())
    }

    /// Wait for in-flight requests to complete, up to `timeout`.
    pub fn finish_drain(&self, id: u64, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let mut state = self.lock()?;
        loop {
            let g = state
                .gens
                .get(&id)
                .ok_or_else(|| DbError::Missing(format!("generation {id}")))?;
            if g.in_flight == 0 {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(DbError::Busy(format!(
                    "drain timeout: generation {id} still has {} in-flight",
                    g.in_flight
                )));
            }
            let (next, wait) = self
                .idle
                .wait_timeout(state, remaining)
                .map_err(|_| DbError::Plugin("condition variable poisoned".into()))?;
            state = next;
            if wait.timed_out() {
                let g = state
                    .gens
                    .get(&id)
                    .ok_or_else(|| DbError::Missing(format!("generation {id}")))?;
                if g.in_flight > 0 {
                    return Err(DbError::Busy(format!(
                        "drain timeout: generation {id} still has {} in-flight",
                        g.in_flight
                    )));
                }
            }
        }
    }

    /// Drain = stop new traffic + wait for in-flight (max `timeout`).
    pub fn drain(&self, id: u64, timeout: Duration) -> Result<()> {
        self.begin_drain(id)?;
        self.finish_drain(id, timeout)
    }
}

/// In-flight request slot; releases on drop even if the request errored.
pub struct RequestGuard<'a> {
    registry: &'a GenerationRegistry,
    id: u64,
}

impl Drop for RequestGuard<'_> {
    fn drop(&mut self) {
        self.registry.release(self.id);
    }
}

#[cfg(test)]
mod generation_tests {
    use super::*;

    fn v(minor: u16) -> Version {
        Version {
            major: 1,
            minor,
            patch: 0,
        }
    }

    #[test]
    fn weighted_routing_is_deterministic_and_proportional() {
        let reg = GenerationRegistry::new();
        let old = reg.register_generation(v(0), 95).unwrap();
        let new = reg.register_generation(v(1), 5).unwrap();
        let mut to_new = 0;
        for i in 0..10_000 {
            let key = format!("key-{i}");
            let picked = reg.route(&key).unwrap();
            assert!(picked == old || picked == new);
            assert_eq!(reg.route(&key).unwrap(), picked); // stable per key
            if picked == new {
                to_new += 1;
            }
        }
        // ~5% canary traffic (tolerance for hash variance).
        assert!(
            (300..=700).contains(&to_new),
            "canary share was {to_new}/10000"
        );
    }

    #[test]
    fn drained_generation_fails_over_without_errors() {
        let reg = GenerationRegistry::new();
        let old = reg.register_generation(v(0), 95).unwrap();
        let new = reg.register_generation(v(1), 5).unwrap();
        reg.begin_drain(new).unwrap();
        for i in 0..1000 {
            assert_eq!(reg.route(&format!("k{i}")).unwrap(), old);
        }
        assert!(reg.request(new).is_err());
        assert!(reg.route("anything").is_ok());
    }

    #[test]
    fn drain_waits_for_in_flight_then_times_out() {
        let reg = GenerationRegistry::new();
        let g = reg.register_generation(v(0), 100).unwrap();
        let guard = reg.request(g).unwrap();
        reg.begin_drain(g).unwrap();
        // Still in flight: a short drain must time out.
        assert!(reg.finish_drain(g, Duration::from_millis(30)).is_err());
        drop(guard);
        reg.finish_drain(g, Duration::from_secs(1)).unwrap();
        assert_eq!(reg.generation(g).unwrap().in_flight, 0);
    }

    #[test]
    fn promote_and_rollback_are_instant() {
        let reg = GenerationRegistry::new();
        let old = reg.register_generation(v(0), 95).unwrap();
        let new = reg.register_generation(v(1), 5).unwrap();
        reg.promote(new).unwrap();
        assert_eq!(reg.generation(new).unwrap().weight, 100);
        assert_eq!(reg.generation(old).unwrap().weight, 0);
        for i in 0..100 {
            assert_eq!(reg.route(&format!("k{i}")).unwrap(), new);
        }
        let (from, to) = reg.rollback().unwrap();
        assert_eq!((from, to), (new, old));
        assert_eq!(reg.generation(old).unwrap().weight, 100);
        assert_eq!(reg.generation(new).unwrap().weight, 0);
        assert!(reg.rollback().is_err()); // nothing left to roll back
    }

    #[test]
    fn blue_green_switch_moves_all_weight() {
        let reg = GenerationRegistry::new();
        let blue = reg.register_generation(v(0), 100).unwrap();
        let green = reg.register_generation(v(1), 0).unwrap();
        assert!(reg.request(green).is_err()); // standby takes no traffic
        reg.switch_traffic(blue, green).unwrap();
        assert_eq!(reg.generation(blue).unwrap().weight, 0);
        assert_eq!(reg.generation(green).unwrap().weight, 100);
        reg.rollback().unwrap();
        assert_eq!(reg.generation(blue).unwrap().weight, 100);
    }

    #[test]
    fn error_rate_tracks_outcomes() {
        let reg = GenerationRegistry::new();
        let g = reg.register_generation(v(0), 100).unwrap();
        assert_eq!(reg.error_rate(g).unwrap(), 0.0);
        for _ in 0..9 {
            reg.record_result(g, true).unwrap();
        }
        reg.record_result(g, false).unwrap();
        assert!((reg.error_rate(g).unwrap() - 0.1).abs() < 1e-9);
    }

    #[test]
    fn no_live_generation_is_busy() {
        let reg = GenerationRegistry::new();
        assert!(reg.route("k").is_err());
        let g = reg.register_generation(v(0), 10).unwrap();
        reg.begin_drain(g).unwrap();
        assert!(reg.route("k").is_err());
    }
}
