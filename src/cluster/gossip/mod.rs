//! Gossip membership and phi-accrual failure detection.

use crate::{DbError, Result};
use std::collections::HashMap;

/// Member state as seen by the local node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemberState {
    Alive,
    Suspect,
    Confirmed,
    Left,
}

#[derive(Debug, Clone)]
struct MemberInfo {
    // Protocol bookkeeping kept for diagnostics and future failure reports;
    // the live failure-detection path uses state/last_seen_tick/suspicion.
    #[allow(dead_code)]
    id: usize, // index into interned ids
    #[allow(dead_code)]
    address: String,
    state: MemberState,
    last_seen_tick: u64,
    suspicion: u64,
    #[allow(dead_code)]
    reports: u64,
}

pub struct Gossip {
    self_id: crate::cluster::NodeId,
    tick: u64,
    members: HashMap<crate::cluster::NodeId, MemberInfo>,
    // phi threshold above which a member is suspected.
    phi_threshold: f64,
    // heartbeats received per member: list of arrival ticks.
    heartbeats: HashMap<crate::cluster::NodeId, Vec<u64>>,
    effects: Vec<GossipEffect>,
}

#[derive(Debug, Clone)]
pub enum GossipEffect {
    Suspect { id: crate::cluster::NodeId },
    Confirm { id: crate::cluster::NodeId },
    BroadcastHeartbeat { tick: u64 },
}

impl Gossip {
    pub fn new(self_id: crate::cluster::NodeId) -> Self {
        Self {
            self_id,
            tick: 0,
            members: HashMap::new(),
            phi_threshold: 4.0,
            heartbeats: HashMap::new(),
            effects: Vec::new(),
        }
    }

    pub fn self_id(&self) -> &crate::cluster::NodeId {
        &self.self_id
    }

    pub fn add_member(&mut self, id: crate::cluster::NodeId, address: String) {
        let _ = address; // address kept for future transport use.
        self.members.insert(
            id.clone(),
            MemberInfo {
                id: 0,
                address,
                state: MemberState::Alive,
                last_seen_tick: self.tick,
                suspicion: 0,
                reports: 0,
            },
        );
        self.heartbeats.entry(id.clone()).or_default();
    }

    pub fn remove_member(&mut self, id: &crate::cluster::NodeId) {
        self.members.remove(id);
        self.heartbeats.remove(id);
    }

    pub fn member_count(&self) -> usize {
        self.members.len()
    }

    /// Record a heartbeat from `id` at the current tick.
    pub fn heartbeat(&mut self, id: &crate::cluster::NodeId) {
        let entry = self.members.get_mut(id);
        if let Some(m) = entry {
            m.last_seen_tick = self.tick;
            m.state = MemberState::Alive;
            m.suspicion = 0;
        }
        self.heartbeats
            .entry(id.clone())
            .or_default()
            .push(self.tick);
        self.effects.push(GossipEffect::Confirm { id: id.clone() });
    }

    /// Advance one tick: decay suspicion, run phi accrual, mark suspects.
    pub fn tick(&mut self) {
        self.tick += 1;
        self.effects
            .push(GossipEffect::BroadcastHeartbeat { tick: self.tick });
        let member_ids: Vec<crate::cluster::NodeId> = self.members.keys().cloned().collect();
        for id in member_ids {
            if id == self.self_id {
                continue;
            }
            let age = self
                .tick
                .saturating_sub(self.members.get(&id).map(|m| m.last_seen_tick).unwrap_or(0));
            let phi = self.phi(age, &id);
            if let Some(m) = self.members.get_mut(&id) {
                m.suspicion = m.suspicion.saturating_add(phi as u64);
                if phi > self.phi_threshold && m.state == MemberState::Alive {
                    m.state = MemberState::Suspect;
                    self.effects.push(GossipEffect::Suspect { id: id.clone() });
                } else if m.state == MemberState::Suspect
                    && age > m.last_seen_tick.saturating_add(20)
                {
                    m.state = MemberState::Confirmed;
                }
            }
        }
    }

    /// Confirm a suspected member is alive (gossip reconciliation).
    pub fn confirm(&mut self, id: &crate::cluster::NodeId) {
        if let Some(m) = self.members.get_mut(id) {
            m.state = MemberState::Alive;
            m.last_seen_tick = self.tick;
            m.suspicion = 0;
        }
        self.effects.push(GossipEffect::Confirm { id: id.clone() });
    }

    /// Phi accrual: -log10(1 - CDF of inter-arrival times). Simplified using
    /// the recent heartbeat interval history.
    fn phi(&self, age: u64, id: &crate::cluster::NodeId) -> f64 {
        let intervals = self
            .heartbeats
            .get(id)
            .map(|h| {
                let mut iv = Vec::new();
                for w in h.windows(2) {
                    iv.push(w[1] - w[0]);
                }
                iv
            })
            .unwrap_or_default();
        if intervals.is_empty() {
            return (age as f64).ln().max(1.0) * 2.0;
        }
        let n = intervals.len() as f64;
        let mean: f64 = intervals.iter().map(|&x| x as f64).sum::<f64>() / n;
        let variance: f64 = intervals
            .iter()
            .map(|&x| {
                let d = x as f64 - mean;
                d * d
            })
            .sum::<f64>()
            / n.max(1.0);
        let _std = variance.sqrt().max(1.0);
        // Exponential-ish inter-arrival: P(T > age) = exp(-age/mean)
        let prob = (-(age as f64) / mean).exp();
        if prob <= 0.0 {
            return 10.0;
        }
        -prob.log10()
    }

    pub fn suspected(&self) -> Vec<crate::cluster::NodeId> {
        self.members
            .iter()
            .filter(|(_, m)| m.state == MemberState::Suspect)
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub fn alive(&self) -> Vec<crate::cluster::NodeId> {
        self.members
            .iter()
            .filter(|(_, m)| m.state == MemberState::Alive)
            .map(|(id, _)| id.clone())
            .collect()
    }

    pub fn drain_effects(&mut self) -> Vec<GossipEffect> {
        std::mem::take(&mut self.effects)
    }

    pub fn health(&self) -> Result<()> {
        let confirmed = self
            .members
            .values()
            .filter(|m| m.state == MemberState::Confirmed)
            .count();
        if confirmed > self.members.len() / 2 {
            return Err(DbError::Busy("majority of members confirmed dead".into()));
        }
        Ok(())
    }
}

impl Default for Gossip {
    fn default() -> Self {
        Self::new(crate::cluster::NodeId::new("self"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_marks_member_alive() {
        let mut g = Gossip::new(crate::cluster::NodeId::new("self"));
        let a = crate::cluster::NodeId::new("a");
        g.add_member(a.clone(), "addr".into());
        g.heartbeat(&a);
        assert!(g.alive().contains(&a));
        assert!(g.suspected().is_empty());
    }

    #[test]
    fn silence_eventually_suspects_member() {
        let mut g = Gossip::new(crate::cluster::NodeId::new("self"));
        let a = crate::cluster::NodeId::new("a");
        g.add_member(a.clone(), "addr".into());
        g.heartbeat(&a);
        // Advance many ticks with no heartbeat from `a`: it should be marked
        // as failing (no longer Alive).
        for _ in 0..60 {
            g.tick();
        }
        assert!(
            !g.alive().contains(&a),
            "expected `a` to be suspected/confirmed dead after silence"
        );
    }

    #[test]
    fn confirm_clears_suspicion() {
        let mut g = Gossip::new(crate::cluster::NodeId::new("self"));
        let a = crate::cluster::NodeId::new("a");
        g.add_member(a.clone(), "addr".into());
        g.heartbeat(&a);
        for _ in 0..60 {
            g.tick();
        }
        assert!(
            !g.alive().contains(&a),
            "expected `a` to be marked dead after silence"
        );
        g.confirm(&a);
        assert!(g.alive().contains(&a));
        assert!(!g.suspected().contains(&a));
    }

    #[test]
    fn self_is_never_suspected() {
        let mut g = Gossip::new(crate::cluster::NodeId::new("self"));
        for _ in 0..100 {
            g.tick();
        }
        assert!(!g.suspected().contains(&crate::cluster::NodeId::new("self")));
    }

    #[test]
    fn phi_rises_with_age() {
        let mut g = Gossip::new(crate::cluster::NodeId::new("self"));
        let a = crate::cluster::NodeId::new("a");
        g.add_member(a.clone(), "addr".into());
        g.heartbeat(&a);
        let early = g.phi(1, &a);
        g.tick();
        let late = g.phi(40, &a);
        assert!(
            late >= early,
            "phi should not decrease with age: {early} vs {late}"
        );
    }

    #[test]
    fn drain_effects_returns_heartbeat_broadcast() {
        let mut g = Gossip::new(crate::cluster::NodeId::new("self"));
        let a = crate::cluster::NodeId::new("a");
        g.add_member(a.clone(), "addr".into());
        g.tick();
        let eff = g.drain_effects();
        assert!(!eff.is_empty());
    }
}
