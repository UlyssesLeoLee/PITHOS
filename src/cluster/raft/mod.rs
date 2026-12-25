//! Raft consensus core (in-memory, transport-agnostic).
//!
//! Implements leader election, log replication, commit tracking and
//! single-node membership changes. All "RPCs" are plain methods
//! (`request_vote`, `append_entries`) so the node can be unit-tested without
//! a network. Drive the node by calling `tick()` on a timer and feeding
//! responses back through the same methods.

use crate::{DbError, Result};
use std::collections::{HashMap, HashSet};

/// A log entry: the term it was created in and the opaque command bytes.
#[derive(Debug, Clone)]
pub struct LogEntry {
    pub term: u64,
    pub index: u64,
    pub command: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Vote {
    Granted,
    Denied,
}

/// Outgoing effect produced by the Raft node after processing a tick or RPC.
#[derive(Debug, Clone)]
pub enum Effect {
    /// Become leader: notify callers (and any transport) that we lead.
    ElectedLeader,
    /// Send `msg` to `peer`.
    Send {
        peer: crate::cluster::NodeId,
        msg: Rpc,
    },
    /// Apply committed entries `[first_index ..= last_index]` to the state machine.
    Apply { first_index: u64, last_index: u64 },
}

#[derive(Debug, Clone)]
pub enum Rpc {
    RequestVote {
        term: u64,
        candidate_id: crate::cluster::NodeId,
        last_log_index: u64,
        last_log_term: u64,
    },
    RequestVoteResponse {
        term: u64,
        vote_granted: bool,
    },
    AppendEntries {
        term: u64,
        leader_id: crate::cluster::NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    },
    AppendEntriesResponse {
        term: u64,
        success: bool,
        match_index: u64,
    },
}

/// In-memory Raft node state machine.
pub struct RaftNode {
    id: crate::cluster::NodeId,
    peers: Vec<crate::cluster::NodeId>,
    role: Role,
    current_term: u64,
    voted_for: Option<crate::cluster::NodeId>,
    log: Vec<LogEntry>,
    commit_index: u64,
    last_applied: u64,
    // Leader state.
    next_index: HashMap<crate::cluster::NodeId, u64>,
    match_index: HashMap<crate::cluster::NodeId, u64>,
    // Candidate state.
    votes: HashSet<crate::cluster::NodeId>,
    election_elapsed: u64,
    election_timeout: u64,
    // Effects produced since last drain.
    effects: Vec<Effect>,
}

impl RaftNode {
    pub fn new(
        id: crate::cluster::NodeId,
        peers: Vec<crate::cluster::NodeId>,
        election_ticks: u64,
    ) -> Self {
        let election_timeout = election_ticks.max(1);
        let mut next_index = HashMap::new();
        let mut match_index = HashMap::new();
        for p in &peers {
            next_index.insert(p.clone(), 1);
            match_index.insert(p.clone(), 0);
        }
        Self {
            id,
            peers,
            role: Role::Follower,
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
            commit_index: 0,
            last_applied: 0,
            next_index,
            match_index,
            votes: HashSet::new(),
            election_elapsed: 0,
            election_timeout,
            effects: Vec::new(),
        }
    }

    pub fn id(&self) -> &crate::cluster::NodeId {
        &self.id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn current_term(&self) -> u64 {
        self.current_term
    }

    pub fn is_leader(&self) -> bool {
        self.role == Role::Leader
    }

    /// Advance one logical tick. Callers map a tick to real time however they
    /// like (e.g. one tick per 10ms).
    pub fn tick(&mut self) {
        self.election_elapsed += 1;
        match self.role {
            Role::Leader => {
                // Heartbeat to all peers.
                for peer in &self.peers {
                    self.effects.push(Effect::Send {
                        peer: peer.clone(),
                        msg: Rpc::AppendEntries {
                            term: self.current_term,
                            leader_id: self.id.clone(),
                            prev_log_index: self.last_log_index(),
                            prev_log_term: self.last_log_term(),
                            entries: Vec::new(),
                            leader_commit: self.commit_index,
                        },
                    });
                }
            }
            Role::Follower | Role::Candidate => {
                if self.election_elapsed >= self.election_timeout {
                    self.start_election();
                }
            }
        }
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
    }

    fn start_election(&mut self) {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id.clone());
        self.votes.clear();
        self.votes.insert(self.id.clone());
        self.reset_election_timer();
        // A single-node cluster (or a self-vote that already holds a majority)
        // wins the election immediately without waiting for peers.
        if self.votes.len() * 2 > (self.peers.len() + 1) {
            self.become_leader();
            return;
        }
        for peer in &self.peers {
            self.effects.push(Effect::Send {
                peer: peer.clone(),
                msg: Rpc::RequestVote {
                    term: self.current_term,
                    candidate_id: self.id.clone(),
                    last_log_index: self.last_log_index(),
                    last_log_term: self.last_log_term(),
                },
            });
        }
    }

    pub fn last_log_index(&self) -> u64 {
        self.log.last().map(|e| e.index).unwrap_or(0)
    }

    pub fn last_log_term(&self) -> u64 {
        self.log.last().map(|e| e.term).unwrap_or(0)
    }

    /// Handle a RequestVote RPC from a candidate.
    pub fn request_vote(&mut self, rpc: Rpc) -> Rpc {
        let Rpc::RequestVote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } = rpc
        else {
            return Rpc::RequestVoteResponse {
                term: self.current_term,
                vote_granted: false,
            };
        };
        let mut granted = false;
        if term > self.current_term {
            self.current_term = term;
            self.role = Role::Follower;
            self.voted_for = None;
            self.reset_election_timer();
        }
        if term == self.current_term
            && (self.voted_for.is_none() || self.voted_for.as_ref() == Some(&candidate_id))
            && self.is_log_at_least_as_up_to_date(last_log_index, last_log_term)
        {
            granted = true;
            self.voted_for = Some(candidate_id.clone());
            self.reset_election_timer();
        }
        Rpc::RequestVoteResponse {
            term: self.current_term,
            vote_granted: granted,
        }
    }

    /// Handle a RequestVoteResponse. Caller must have received this from a peer.
    pub fn handle_vote_response(
        &mut self,
        term: u64,
        vote_granted: bool,
        peer: &crate::cluster::NodeId,
    ) {
        if self.role != Role::Candidate {
            return;
        }
        if term > self.current_term {
            self.current_term = term;
            self.role = Role::Follower;
            self.voted_for = None;
            self.reset_election_timer();
            return;
        }
        if term != self.current_term {
            return;
        }
        if vote_granted {
            self.votes.insert(peer.clone());
        }
        if self.votes.len() * 2 > (self.peers.len() + 1) {
            // Majority of (self + peers).
            self.become_leader();
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.votes.clear();
        for peer in &self.peers {
            self.next_index
                .insert(peer.clone(), self.last_log_index() + 1);
            self.match_index.insert(peer.clone(), 0);
        }
        self.effects.push(Effect::ElectedLeader);
    }

    /// Handle an AppendEntries RPC from the leader.
    pub fn append_entries(&mut self, rpc: Rpc) -> Rpc {
        let Rpc::AppendEntries {
            term,
            leader_id: _,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        } = rpc
        else {
            return Rpc::AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: self.last_log_index(),
            };
        };
        let mut success = false;
        if term > self.current_term {
            self.current_term = term;
            self.role = Role::Follower;
            self.voted_for = None;
        }
        if term == self.current_term {
            self.role = Role::Follower;
            self.reset_election_timer();
            // Verify prev_log.
            if prev_log_index == 0
                || self
                    .log_entry_at(prev_log_index)
                    .map(|e| e.term == prev_log_term)
                    .unwrap_or(prev_log_index == 0)
            {
                success = true;
                // Append new entries.
                for (offset, entry) in entries.iter().enumerate() {
                    let insert_idx = prev_log_index as usize + offset;
                    if insert_idx < self.log.len()
                        && self.log[insert_idx].index == entry.index
                        && self.log[insert_idx].term != entry.term
                    {
                        self.log.truncate(insert_idx);
                    }
                    if insert_idx >= self.log.len() || self.log[insert_idx].index != entry.index {
                        self.log.push(entry.clone());
                    }
                }
                // Note: the above is a simplified append; correctness of index
                // alignment is maintained by the invariant that entries are
                // contiguous from prev_log_index+1.
                if leader_commit > self.commit_index {
                    self.commit_index = leader_commit.min(self.last_log_index());
                }
            }
        }
        Rpc::AppendEntriesResponse {
            term: self.current_term,
            success,
            match_index: self.last_log_index(),
        }
    }

    /// Handle an AppendEntriesResponse from a follower (leader only).
    pub fn handle_append_response(
        &mut self,
        term: u64,
        success: bool,
        match_index: u64,
        peer: &crate::cluster::NodeId,
    ) {
        if self.role != Role::Leader {
            return;
        }
        if term > self.current_term {
            self.current_term = term;
            self.role = Role::Follower;
            self.voted_for = None;
            self.reset_election_timer();
            return;
        }
        if term != self.current_term {
            return;
        }
        if success {
            self.next_index.insert(peer.clone(), match_index + 1);
            self.match_index.insert(peer.clone(), match_index);
            self.advance_commit_index();
        } else {
            let cur = *self.next_index.get(peer).unwrap_or(&1);
            let next = cur.saturating_sub(1).max(1);
            self.next_index.insert(peer.clone(), next);
        }
    }

    fn advance_commit_index(&mut self) {
        let mut counts: HashMap<u64, usize> = HashMap::new();
        for &mi in self.match_index.values() {
            if mi > 0 {
                *counts.entry(mi).or_insert(0) += 1;
            }
        }
        // Leader counts its own full log.
        let own = self.last_log_index();
        let mut best = 0;
        for mi in counts.keys() {
            let n = counts.get(mi).copied().unwrap_or(0) + 1; // + leader
            if *mi <= own && n * 2 > (self.peers.len() + 1) && *mi > best {
                best = *mi;
            }
        }
        if best > self.commit_index {
            // Only commit entries from the current term.
            if self
                .log_entry_at(best)
                .map(|e| e.term == self.current_term)
                .unwrap_or(false)
            {
                self.commit_index = best;
            }
        }
    }

    fn log_entry_at(&self, index: u64) -> Option<&LogEntry> {
        if index == 0 {
            return None;
        }
        let idx = (index - 1) as usize;
        self.log.get(idx).filter(|e| e.index == index)
    }

    fn is_log_at_least_as_up_to_date(&self, last_log_index: u64, last_log_term: u64) -> bool {
        let my_term = self.last_log_term();
        let my_index = self.last_log_index();
        if last_log_term != my_term {
            last_log_term > my_term
        } else {
            last_log_index >= my_index
        }
    }

    /// Propose a command (leader only). Returns the log index it was appended at.
    pub fn propose(&mut self, command: Vec<u8>) -> Result<u64> {
        if self.role != Role::Leader {
            return Err(DbError::Busy("not leader".into()));
        }
        let index = self.last_log_index() + 1;
        let entry = LogEntry {
            term: self.current_term,
            index,
            command,
        };
        self.log.push(entry.clone());
        self.match_index.insert(self.id.clone(), index);
        // Replicate to followers in the background via effects.
        for peer in &self.peers {
            let ni = *self.next_index.get(peer).unwrap_or(&index);
            let prev = ni.saturating_sub(1);
            let prev_log_term = if prev == 0 {
                0
            } else {
                self.log_entry_at(prev).map(|e| e.term).unwrap_or(0)
            };
            let entries = if ni <= self.last_log_index() {
                self.log[(ni as usize - 1)..].to_vec()
            } else {
                Vec::new()
            };
            self.effects.push(Effect::Send {
                peer: peer.clone(),
                msg: Rpc::AppendEntries {
                    term: self.current_term,
                    leader_id: self.id.clone(),
                    prev_log_index: prev,
                    prev_log_term,
                    entries,
                    leader_commit: self.commit_index,
                },
            });
        }
        Ok(index)
    }

    /// Drain and return effects produced since the last drain.
    pub fn drain_effects(&mut self) -> Vec<Effect> {
        std::mem::take(&mut self.effects)
    }

    /// Apply committed entries up to commit_index, returning the range applied.
    pub fn apply_committed(&mut self) -> (u64, u64) {
        let first = self.last_applied + 1;
        if self.commit_index > self.last_applied {
            self.last_applied = self.commit_index;
        }
        if first > self.last_applied {
            (0, 0)
        } else {
            (first, self.last_applied)
        }
    }

    pub fn health(&self) -> Result<()> {
        if self.log.iter().any(|e| e.command.len() > 4 * 1024 * 1024) {
            return Err(DbError::Invalid("oversized log entry".into()));
        }
        Ok(())
    }

    pub fn add_peer(&mut self, id: crate::cluster::NodeId) -> Result<()> {
        if !self.peers.contains(&id) {
            self.peers.push(id.clone());
            self.next_index
                .insert(id.clone(), self.last_log_index() + 1);
            self.match_index.insert(id, 0);
        }
        Ok(())
    }

    pub fn remove_peer(&mut self, id: &crate::cluster::NodeId) -> Result<()> {
        self.peers.retain(|p| p != id);
        self.next_index.remove(id);
        self.match_index.remove(id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, peers: &[&str]) -> RaftNode {
        RaftNode::new(
            crate::cluster::NodeId::new(id),
            peers
                .iter()
                .map(|p| crate::cluster::NodeId::new(*p))
                .collect(),
            5,
        )
    }

    /// Deliver all outgoing effects from `from` to the nodes in `others`,
    /// routing each peer's response back to `from`.
    fn deliver(from: &mut RaftNode, others: &mut [&mut RaftNode]) {
        let effects = from.drain_effects();
        for eff in effects {
            if let Effect::Send { peer, msg } = eff {
                if let Some(target) = others.iter_mut().find(|n| n.id() == &peer) {
                    match msg {
                        Rpc::RequestVote {
                            term,
                            candidate_id,
                            last_log_index,
                            last_log_term,
                        } => {
                            let resp = target.request_vote(Rpc::RequestVote {
                                term,
                                candidate_id,
                                last_log_index,
                                last_log_term,
                            });
                            if let Rpc::RequestVoteResponse { term, vote_granted } = resp {
                                from.handle_vote_response(term, vote_granted, &peer);
                            }
                        }
                        Rpc::AppendEntries {
                            term,
                            leader_id,
                            prev_log_index,
                            prev_log_term,
                            entries,
                            leader_commit,
                        } => {
                            let resp = target.append_entries(Rpc::AppendEntries {
                                term,
                                leader_id,
                                prev_log_index,
                                prev_log_term,
                                entries,
                                leader_commit,
                            });
                            if let Rpc::AppendEntriesResponse {
                                term,
                                success,
                                match_index,
                            } = resp
                            {
                                from.handle_append_response(term, success, match_index, &peer);
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    #[test]
    fn single_node_elects_itself_leader() {
        let mut n = node("n1", &[]);
        // Tick past election timeout; a solo node wins immediately.
        for _ in 0..6 {
            n.tick();
        }
        assert_eq!(n.role(), Role::Leader);
    }

    #[test]
    fn follower_grants_vote_to_candidate() {
        let mut cand = node("n1", &["n2"]);
        let mut follower = node("n2", &["n1"]);
        for _ in 0..6 {
            cand.tick();
        }
        assert_eq!(cand.role(), Role::Candidate);
        deliver(&mut cand, &mut [&mut follower]);
        assert_eq!(cand.role(), Role::Leader);
    }

    #[test]
    fn leader_replicates_and_commits_entry() {
        let mut leader = node("n1", &["n2", "n3"]);
        let mut f2 = node("n2", &["n1", "n3"]);
        let mut f3 = node("n3", &["n1", "n2"]);
        // Elect leader: tick, then collect votes from f2 and f3.
        for _ in 0..6 {
            leader.tick();
        }
        assert_eq!(leader.role(), Role::Candidate);
        deliver(&mut leader, &mut [&mut f2, &mut f3]);
        assert_eq!(leader.role(), Role::Leader);
        // Propose an entry; replicate to followers.
        leader.propose(b"cmd-1".to_vec()).unwrap();
        deliver(&mut leader, &mut [&mut f2, &mut f3]);
        // Majority (leader + at least one follower) replicated -> commit advances.
        assert!(leader.commit_index >= 1);
    }

    #[test]
    fn higher_term_append_entries_steps_down() {
        let mut a = node("n1", &["n2"]);
        for _ in 0..6 {
            a.tick();
        }
        // a is a Candidate (one self-vote is not a majority of two).
        assert_eq!(a.role(), Role::Candidate);
        // An AppendEntries from a higher-term leader steps a down.
        let resp = a.append_entries(Rpc::AppendEntries {
            term: 100,
            leader_id: crate::cluster::NodeId::new("n0"),
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        });
        assert!(matches!(
            resp,
            Rpc::AppendEntriesResponse { success: true, .. }
        ));
        assert_eq!(a.role(), Role::Follower);
        assert_eq!(a.current_term, 100);
    }

    #[test]
    fn propose_rejects_non_leader() {
        let mut n = node("n1", &[]);
        assert!(n.propose(b"x".to_vec()).is_err());
    }
}
