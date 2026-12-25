//! Two-phase commit coordinator for distributed transactions.

use crate::{DbError, Result};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TxnId(pub u64);

impl TxnId {
    pub fn new(v: u64) -> Self {
        Self(v)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    Voting,
    Committed,
    Aborted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Vote {
    Yes,
    No,
}

#[derive(Debug, Clone)]
struct Transaction {
    id: TxnId,
    participants: HashSet<crate::cluster::NodeId>,
    votes: HashMap<crate::cluster::NodeId, Vote>,
    state: TxnState,
    coordinator: crate::cluster::NodeId,
}

/// Two-phase commit coordinator. Participants vote; the coordinator decides
/// commit/abort once unanimity (or any NO/timeout) is observed.
pub struct TwoPhaseCoordinator {
    next_id: u64,
    transactions: HashMap<TxnId, Transaction>,
    decided: Vec<TxnId>,
}

impl TwoPhaseCoordinator {
    pub fn new() -> Self {
        Self {
            next_id: 1,
            transactions: HashMap::new(),
            decided: Vec::new(),
        }
    }

    /// Begin a new transaction with the given participants. Returns the txn id.
    pub fn begin(
        &mut self,
        participants: Vec<crate::cluster::NodeId>,
        coordinator: crate::cluster::NodeId,
    ) -> TxnId {
        let id = TxnId::new(self.next_id);
        self.next_id += 1;
        let participants_set: HashSet<crate::cluster::NodeId> = participants.into_iter().collect();
        self.transactions.insert(
            id,
            Transaction {
                id,
                participants: participants_set.clone(),
                votes: HashMap::new(),
                state: TxnState::Voting,
                coordinator,
            },
        );
        id
    }

    /// Record a participant's vote. Returns the decision if the txn is now decided.
    pub fn vote(
        &mut self,
        txn: TxnId,
        participant: crate::cluster::NodeId,
        vote: Vote,
    ) -> Result<Option<TxnState>> {
        let txn = self
            .transactions
            .get_mut(&txn)
            .ok_or_else(|| DbError::Missing(format!("unknown transaction {txn:?}")))?;
        if txn.state != TxnState::Voting {
            return Ok(Some(txn.state));
        }
        if !txn.participants.contains(&participant) {
            return Err(DbError::Invalid(format!(
                "{participant:?} is not a participant of {txn:?}"
            )));
        }
        txn.votes.insert(participant, vote);
        match vote {
            Vote::No => {
                txn.state = TxnState::Aborted;
                self.decided.push(txn.id);
                Ok(Some(TxnState::Aborted))
            }
            Vote::Yes => {
                if txn.votes.len() == txn.participants.len() {
                    // Unanimous yes -> commit.
                    txn.state = TxnState::Committed;
                    self.decided.push(txn.id);
                    Ok(Some(TxnState::Committed))
                } else {
                    Ok(None)
                }
            }
        }
    }

    pub fn state(&self, txn: TxnId) -> Result<TxnState> {
        self.transactions
            .get(&txn)
            .map(|t| t.state)
            .ok_or_else(|| DbError::Missing(format!("unknown transaction {txn:?}")))
    }

    pub fn is_decided(&self, txn: TxnId) -> bool {
        self.transactions
            .get(&txn)
            .map(|t| t.state != TxnState::Voting)
            .unwrap_or(false)
    }

    pub fn coordinator_of(&self, txn: TxnId) -> Result<crate::cluster::NodeId> {
        self.transactions
            .get(&txn)
            .map(|t| t.coordinator.clone())
            .ok_or_else(|| DbError::Missing(format!("unknown transaction {txn:?}")))
    }

    pub fn decided_transactions(&self) -> &[TxnId] {
        &self.decided
    }

    pub fn participant_vote(
        &self,
        txn: TxnId,
        participant: &crate::cluster::NodeId,
    ) -> Result<Vote> {
        let txn = self
            .transactions
            .get(&txn)
            .ok_or_else(|| DbError::Missing(format!("unknown transaction {txn:?}")))?;
        txn.votes
            .get(participant)
            .copied()
            .ok_or_else(|| DbError::Missing(format!("no vote from {participant:?} on {txn:?}")))
    }

    pub fn health(&self) -> Result<()> {
        let voting = self
            .transactions
            .values()
            .filter(|t| t.state == TxnState::Voting)
            .count();
        if voting > 10_000 {
            return Err(DbError::Busy("too many in-flight transactions".into()));
        }
        Ok(())
    }
}

impl Default for TwoPhaseCoordinator {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unanimous_yes_commits() {
        let mut c = TwoPhaseCoordinator::new();
        let txn = c.begin(
            vec![
                crate::cluster::NodeId::new("p1"),
                crate::cluster::NodeId::new("p2"),
            ],
            crate::cluster::NodeId::new("coord"),
        );
        assert_eq!(c.state(txn).unwrap(), TxnState::Voting);
        c.vote(txn, crate::cluster::NodeId::new("p1"), Vote::Yes)
            .unwrap();
        assert_eq!(c.state(txn).unwrap(), TxnState::Voting);
        let decision = c
            .vote(txn, crate::cluster::NodeId::new("p2"), Vote::Yes)
            .unwrap();
        assert_eq!(decision, Some(TxnState::Committed));
        assert!(c.is_decided(txn));
    }

    #[test]
    fn any_no_aborts() {
        let mut c = TwoPhaseCoordinator::new();
        let txn = c.begin(
            vec![
                crate::cluster::NodeId::new("p1"),
                crate::cluster::NodeId::new("p2"),
            ],
            crate::cluster::NodeId::new("coord"),
        );
        c.vote(txn, crate::cluster::NodeId::new("p1"), Vote::Yes)
            .unwrap();
        let decision = c
            .vote(txn, crate::cluster::NodeId::new("p2"), Vote::No)
            .unwrap();
        assert_eq!(decision, Some(TxnState::Aborted));
        assert_eq!(c.state(txn).unwrap(), TxnState::Aborted);
    }

    #[test]
    fn non_participant_vote_rejected() {
        let mut c = TwoPhaseCoordinator::new();
        let txn = c.begin(
            vec![crate::cluster::NodeId::new("p1")],
            crate::cluster::NodeId::new("coord"),
        );
        assert!(c
            .vote(txn, crate::cluster::NodeId::new("outsider"), Vote::Yes)
            .is_err());
    }

    #[test]
    fn unknown_transaction_rejected() {
        let mut c = TwoPhaseCoordinator::new();
        assert!(c
            .vote(
                TxnId::new(999),
                crate::cluster::NodeId::new("p1"),
                Vote::Yes
            )
            .is_err());
    }

    #[test]
    fn voting_txn_counts_bounded_for_health() {
        let c = TwoPhaseCoordinator::new();
        c.health().unwrap();
    }
}
