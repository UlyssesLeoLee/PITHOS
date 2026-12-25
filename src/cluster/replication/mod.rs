//! Replication: leader-follower async/sync log shipping with staleness bounds.

use crate::{DbError, Result};
use std::collections::{HashMap, VecDeque};

/// Replication consistency mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationMode {
    /// Leader acknowledges without waiting for followers.
    Async,
    /// Leader waits for a quorum of followers before acknowledging.
    SyncQuorum,
}

/// A single replicatable log entry.
#[derive(Debug, Clone)]
pub struct ReplicationEntry {
    pub index: u64,
    pub term: u64,
    pub payload: Vec<u8>,
}

/// Per-follower replication state.
#[derive(Debug, Clone)]
struct FollowerState {
    // Identity is carried for diagnostics; replication keys followers by id
    // in the owning map.
    #[allow(dead_code)]
    id: crate::cluster::NodeId,
    next_index: u64,
    match_index: u64,
    pending: VecDeque<ReplicationEntry>,
    acked: bool,
}

pub struct ReplicationStream {
    leader_id: crate::cluster::NodeId,
    peers: Vec<crate::cluster::NodeId>,
    mode: ReplicationMode,
    followers: HashMap<crate::cluster::NodeId, FollowerState>,
    log: Vec<ReplicationEntry>,
    commit_index: u64,
    // Incoming effects: (peer, entry) to ship, or (peer, ack index).
    effects: Vec<(crate::cluster::NodeId, ReplicationEffect)>,
}

#[derive(Debug, Clone)]
pub enum ReplicationEffect {
    Ship { entry: ReplicationEntry },
    Heartbeat { commit_index: u64 },
    Ack { index: u64 },
}

impl ReplicationStream {
    pub fn new(leader_id: crate::cluster::NodeId, peers: Vec<crate::cluster::NodeId>) -> Self {
        let mut followers = HashMap::new();
        for p in &peers {
            followers.insert(
                p.clone(),
                FollowerState {
                    id: p.clone(),
                    next_index: 1,
                    match_index: 0,
                    pending: VecDeque::new(),
                    acked: false,
                },
            );
        }
        Self {
            leader_id,
            peers,
            mode: ReplicationMode::Async,
            followers,
            log: Vec::new(),
            commit_index: 0,
            effects: Vec::new(),
        }
    }

    pub fn leader_id(&self) -> &crate::cluster::NodeId {
        &self.leader_id
    }

    pub fn mode(&self) -> ReplicationMode {
        self.mode
    }

    pub fn set_mode(&mut self, mode: ReplicationMode) {
        self.mode = mode;
    }

    pub fn peer_count(&self) -> usize {
        self.peers.len()
    }

    /// Append an entry to the replication log and schedule shipment to followers.
    pub fn append(&mut self, term: u64, payload: Vec<u8>) -> u64 {
        let index = self.log.last().map(|e| e.index).unwrap_or(0) + 1;
        let entry = ReplicationEntry {
            index,
            term,
            payload: payload.clone(),
        };
        self.log.push(entry.clone());
        for state in self.followers.values_mut() {
            if state.next_index <= index {
                state.pending.push_back(entry.clone());
            }
        }
        self.schedule_shipments();
        self.advance_commit_index();
        index
    }

    fn schedule_shipments(&mut self) {
        self.effects.clear();
        for (id, state) in &mut self.followers {
            while let Some(entry) = state.pending.pop_front() {
                self.effects
                    .push((id.clone(), ReplicationEffect::Ship { entry }));
            }
            self.effects.push((
                id.clone(),
                ReplicationEffect::Heartbeat {
                    commit_index: self.commit_index,
                },
            ));
        }
    }

    /// Drain effects to ship to the transport.
    pub fn drain_effects(&mut self) -> Vec<(crate::cluster::NodeId, ReplicationEffect)> {
        std::mem::take(&mut self.effects)
    }

    /// A follower acknowledges receipt+application up to `index`.
    pub fn ack_from(&mut self, follower: &crate::cluster::NodeId, index: u64) -> Result<()> {
        let state = self
            .followers
            .get_mut(follower)
            .ok_or_else(|| DbError::Missing(format!("unknown follower {follower:?}")))?;
        if index > state.match_index {
            state.match_index = index;
            state.next_index = index + 1;
            state.acked = true;
        }
        self.advance_commit_index();
        Ok(())
    }

    /// A follower reports a staleness-bound read request; return whether a
    /// follower read is safe within `max_staleness` entries of commit_index.
    pub fn follower_read_safe(
        &self,
        follower: &crate::cluster::NodeId,
        max_staleness: u64,
    ) -> bool {
        let state = match self.followers.get(follower) {
            Some(s) => s,
            None => return false,
        };
        self.commit_index.saturating_sub(state.match_index) <= max_staleness
    }

    fn advance_commit_index(&mut self) {
        match self.mode {
            ReplicationMode::Async => {
                // Leader commits locally immediately.
                if !self.log.is_empty() && self.commit_index < self.log.last().unwrap().index {
                    self.commit_index = self.log.last().unwrap().index;
                }
            }
            ReplicationMode::SyncQuorum => {
                // Commit only when a majority of followers have matched.
                let needed = (self.peers.len() / 2) + 1;
                let mut matched: Vec<u64> =
                    self.followers.values().map(|s| s.match_index).collect();
                matched.sort();
                matched.reverse();
                if matched.len() >= needed {
                    let target = matched[needed - 1];
                    if target > self.commit_index {
                        self.commit_index = target;
                    }
                }
            }
        }
    }

    pub fn commit_index(&self) -> u64 {
        self.commit_index
    }

    pub fn entry_at(&self, index: u64) -> Option<&ReplicationEntry> {
        if index == 0 {
            return None;
        }
        self.log
            .get((index - 1) as usize)
            .filter(|e| e.index == index)
    }

    pub fn health(&self) -> Result<()> {
        if self.log.len() > 1_000_000 {
            return Err(DbError::Invalid("replication log too large".into()));
        }
        Ok(())
    }

    pub fn add_peer(&mut self, id: crate::cluster::NodeId) {
        if !self.followers.contains_key(&id) && id != self.leader_id {
            self.peers.push(id.clone());
            self.followers.insert(
                id.clone(),
                FollowerState {
                    id,
                    next_index: self.log.last().map(|e| e.index).unwrap_or(0) + 1,
                    match_index: 0,
                    pending: VecDeque::new(),
                    acked: false,
                },
            );
        }
    }

    pub fn remove_peer(&mut self, id: &crate::cluster::NodeId) {
        self.peers.retain(|p| p != id);
        self.followers.remove(id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn append_and_ack_advances_commit_async() {
        let mut rs = ReplicationStream::new(
            crate::cluster::NodeId::new("leader"),
            vec![
                crate::cluster::NodeId::new("f1"),
                crate::cluster::NodeId::new("f2"),
            ],
        );
        rs.set_mode(ReplicationMode::Async);
        let idx = rs.append(1, b"payload".to_vec());
        assert_eq!(idx, 1);
        // Async mode commits locally right away.
        assert_eq!(rs.commit_index(), 1);
        rs.ack_from(&crate::cluster::NodeId::new("f1"), 1).unwrap();
        assert_eq!(rs.commit_index(), 1);
    }

    #[test]
    fn sync_quorum_waits_for_majority() {
        let mut rs = ReplicationStream::new(
            crate::cluster::NodeId::new("leader"),
            vec![
                crate::cluster::NodeId::new("f1"),
                crate::cluster::NodeId::new("f2"),
            ],
        );
        rs.set_mode(ReplicationMode::SyncQuorum);
        let idx = rs.append(1, b"p".to_vec());
        assert_eq!(rs.commit_index(), 0); // not yet acked by majority
        rs.ack_from(&crate::cluster::NodeId::new("f1"), idx)
            .unwrap();
        assert_eq!(rs.commit_index(), 0); // only 1 of 2 followers acked
        rs.ack_from(&crate::cluster::NodeId::new("f2"), idx)
            .unwrap();
        assert_eq!(rs.commit_index(), idx); // majority acked -> commit
    }

    #[test]
    fn follower_read_respects_staleness() {
        let mut rs = ReplicationStream::new(
            crate::cluster::NodeId::new("leader"),
            vec![crate::cluster::NodeId::new("f1")],
        );
        rs.append(1, b"p1".to_vec());
        rs.append(2, b"p2".to_vec());
        rs.ack_from(&crate::cluster::NodeId::new("f1"), 1).unwrap();
        // match_index=1, commit_index=2 -> staleness 1, not safe with bound 0.
        assert!(!rs.follower_read_safe(&crate::cluster::NodeId::new("f1"), 0));
        rs.ack_from(&crate::cluster::NodeId::new("f1"), 2).unwrap();
        // caught up -> safe.
        assert!(rs.follower_read_safe(&crate::cluster::NodeId::new("f1"), 0));
    }

    #[test]
    fn unknown_follower_ack_rejected() {
        let mut rs = ReplicationStream::new(crate::cluster::NodeId::new("leader"), vec![]);
        assert!(rs
            .ack_from(&crate::cluster::NodeId::new("ghost"), 1)
            .is_err());
    }

    #[test]
    fn entry_at_bounds() {
        let mut rs = ReplicationStream::new(crate::cluster::NodeId::new("leader"), vec![]);
        assert!(rs.entry_at(0).is_none());
        rs.append(1, b"x".to_vec());
        assert!(rs.entry_at(1).is_some());
        assert!(rs.entry_at(2).is_none());
    }
}
