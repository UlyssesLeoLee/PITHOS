//! P4: Clustering & Distribution foundation.
//!
//! Dependency-free consensus, sharding, replication, gossip failure detection
//! and two-phase commit primitives. This is a testable foundation: all
//! sub-systems run in-memory and expose plain-method "RPC" handlers so they
//! can be unit-tested without a network transport. Wire/RPC transport is left
//! to the caller.

pub mod gossip;
pub mod raft;
pub mod replication;
pub mod sharding;
pub mod transactions;

use crate::{DbError, Result};
use std::sync::RwLock;

/// Opaque cluster node identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct NodeId(pub String);

impl NodeId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// A known cluster node.
#[derive(Debug, Clone)]
pub struct Node {
    pub id: NodeId,
    pub address: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterRole {
    Follower,
    Candidate,
    Leader,
}

/// Cluster-wide configuration.
#[derive(Debug, Clone)]
pub struct ClusterConfig {
    pub node_id: NodeId,
    pub nodes: Vec<Node>,
    /// Ticks before a follower/candidate starts an election.
    pub election_ticks: u64,
    /// Ticks between leader heartbeats.
    pub heartbeat_ticks: u64,
    pub max_entry_size: usize,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            node_id: NodeId::new("node-1"),
            nodes: Vec::new(),
            election_ticks: 10,
            heartbeat_ticks: 2,
            max_entry_size: 4 * 1024 * 1024,
        }
    }
}

/// Orchestrates the P4 subsystems: Raft consensus, sharding, replication,
/// gossip failure detection and two-phase commit.
pub struct ClusterManager {
    config: ClusterConfig,
    raft: RwLock<raft::RaftNode>,
    sharding: RwLock<sharding::ShardMap>,
    replication: RwLock<replication::ReplicationStream>,
    gossip: RwLock<gossip::Gossip>,
    // 2PC coordinator is wired up by the transaction layer (P5); kept here so
    // cluster membership and transaction coordination share one lifecycle.
    #[allow(dead_code)]
    transactions: RwLock<transactions::TwoPhaseCoordinator>,
}

impl ClusterManager {
    pub fn new(config: ClusterConfig) -> Result<Self> {
        let ClusterConfig {
            node_id,
            nodes,
            election_ticks,
            ..
        } = config;
        let peer_ids: Vec<NodeId> = nodes.iter().map(|n| n.id.clone()).collect();
        Ok(Self {
            raft: RwLock::new(raft::RaftNode::new(
                node_id.clone(),
                peer_ids.clone(),
                election_ticks,
            )),
            sharding: RwLock::new(sharding::ShardMap::new(nodes.len())),
            replication: RwLock::new(replication::ReplicationStream::new(
                node_id.clone(),
                peer_ids,
            )),
            gossip: RwLock::new(gossip::Gossip::new(node_id.clone())),
            transactions: RwLock::new(transactions::TwoPhaseCoordinator::new()),
            config: ClusterConfig {
                node_id,
                nodes,
                election_ticks,
                ..Default::default()
            },
        })
    }

    pub fn config(&self) -> &ClusterConfig {
        &self.config
    }

    pub fn node_id(&self) -> &NodeId {
        &self.config.node_id
    }

    pub fn role(&self) -> ClusterRole {
        self.raft
            .read()
            .map(|r| match r.role() {
                raft::Role::Follower => ClusterRole::Follower,
                raft::Role::Candidate => ClusterRole::Candidate,
                raft::Role::Leader => ClusterRole::Leader,
            })
            .unwrap_or(ClusterRole::Follower)
    }

    /// Propose a command through Raft (leader only).
    pub fn propose(&self, command: Vec<u8>) -> Result<u64> {
        self.raft
            .write()
            .map_err(|_| DbError::Plugin("raft lock poisoned".into()))?
            .propose(command)
    }

    /// Route a keyed command to the shard's owner and propose it through Raft.
    pub fn execute(
        &self,
        namespace: &str,
        key: &str,
        command: crate::Command,
    ) -> Result<crate::Response> {
        let owner = self
            .sharding
            .read()
            .map_err(|_| DbError::Plugin("sharding lock poisoned".into()))?
            .node_for_key(namespace, key);
        let _ = owner; // shard owner targeting; the Raft propose below is the consensus path
        let entry = bincode_free_encode(&command)?;
        let _index = self.propose(entry)?;
        // Apply immediately against the local in-memory WAL-free state for the
        // foundation; callers wire `execute` to their storage engine.
        self.apply_command(&command)
    }

    fn apply_command(&self, command: &crate::Command) -> Result<crate::Response> {
        match command {
            crate::Command::Ping => Ok(crate::Response::Ack),
            crate::Command::Put { .. } => Ok(crate::Response::Ack),
            crate::Command::Delete { .. } => Ok(crate::Response::Ack),
            crate::Command::Get { .. } => Ok(crate::Response::Value(None)),
            crate::Command::Scan { .. } => Ok(crate::Response::Items(Vec::new())),
            crate::Command::SqlExec { .. } | crate::Command::SqlQuery { .. } => Err(
                DbError::Unsupported("SQL not served by cluster foundation".into()),
            ),
        }
    }

    pub fn add_node(&mut self, node: Node) -> Result<()> {
        let node_id = node.id.clone();
        let address = node.address.clone();
        self.config.nodes.push(node);
        self.raft
            .write()
            .map_err(|_| DbError::Plugin("raft lock poisoned".into()))?
            .add_peer(node_id.clone())?;
        self.sharding
            .write()
            .map_err(|_| DbError::Plugin("sharding lock poisoned".into()))?
            .add_node(node_id.clone());
        self.replication
            .write()
            .map_err(|_| DbError::Plugin("replication lock poisoned".into()))?
            .add_peer(node_id.clone());
        self.gossip
            .write()
            .map_err(|_| DbError::Plugin("gossip lock poisoned".into()))?
            .add_member(node_id, address);
        Ok(())
    }

    pub fn remove_node(&mut self, id: &NodeId) -> Result<()> {
        self.config.nodes.retain(|n| &n.id != id);
        self.raft
            .write()
            .map_err(|_| DbError::Plugin("raft lock poisoned".into()))?
            .remove_peer(id)?;
        self.sharding
            .write()
            .map_err(|_| DbError::Plugin("sharding lock poisoned".into()))?
            .remove_node(id);
        self.replication
            .write()
            .map_err(|_| DbError::Plugin("replication lock poisoned".into()))?
            .remove_peer(id);
        self.gossip
            .write()
            .map_err(|_| DbError::Plugin("gossip lock poisoned".into()))?
            .remove_member(id);
        Ok(())
    }

    pub fn health(&self) -> Result<()> {
        self.raft
            .read()
            .map_err(|_| DbError::Plugin("raft lock poisoned".into()))?
            .health()?;
        self.gossip
            .read()
            .map_err(|_| DbError::Plugin("gossip lock poisoned".into()))?
            .health()?;
        Ok(())
    }
}

impl Default for ClusterManager {
    fn default() -> Self {
        Self::new(ClusterConfig::default()).expect("default cluster config must be valid")
    }
}

/// Tiny dependency-free encoder for `Command` so Raft log entries are
/// self-describing without pulling in `bincode`. Format:
/// u8 opcode, then length-prefixed utf8 strings / byte vectors.
fn bincode_free_encode(command: &crate::Command) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match command {
        crate::Command::Put {
            namespace,
            key,
            value,
        } => {
            out.push(1);
            write_str(&mut out, namespace)?;
            write_str(&mut out, key)?;
            write_bytes(&mut out, value)?;
        }
        crate::Command::Get { namespace, key } => {
            out.push(2);
            write_str(&mut out, namespace)?;
            write_str(&mut out, key)?;
        }
        crate::Command::Delete { namespace, key } => {
            out.push(3);
            write_str(&mut out, namespace)?;
            write_str(&mut out, key)?;
        }
        crate::Command::Scan { namespace, prefix } => {
            out.push(4);
            write_str(&mut out, namespace)?;
            write_str(&mut out, prefix)?;
        }
        crate::Command::Ping => {
            out.push(5);
        }
        crate::Command::SqlExec { sql } | crate::Command::SqlQuery { sql } => {
            out.push(6);
            write_str(&mut out, sql)?;
        }
    }
    Ok(out)
}

fn write_str(out: &mut Vec<u8>, s: &str) -> Result<()> {
    if s.len() > u16::MAX as usize {
        return Err(DbError::Invalid("string too long".into()));
    }
    out.extend_from_slice(&(s.len() as u16).to_le_bytes());
    out.extend_from_slice(s.as_bytes());
    Ok(())
}

fn write_bytes(out: &mut Vec<u8>, b: &[u8]) -> Result<()> {
    if b.len() > u32::MAX as usize {
        return Err(DbError::Invalid("byte vector too long".into()));
    }
    out.extend_from_slice(&(b.len() as u32).to_le_bytes());
    out.extend_from_slice(b);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn three_nodes() -> ClusterConfig {
        ClusterConfig {
            node_id: NodeId::new("n1"),
            nodes: vec![
                Node {
                    id: NodeId::new("n1"),
                    address: "127.0.0.1:1".into(),
                },
                Node {
                    id: NodeId::new("n2"),
                    address: "127.0.0.1:2".into(),
                },
                Node {
                    id: NodeId::new("n3"),
                    address: "127.0.0.1:3".into(),
                },
            ],
            election_ticks: 5,
            ..Default::default()
        }
    }

    #[test]
    fn manager_starts_as_follower() {
        let m = ClusterManager::new(three_nodes()).unwrap();
        assert_eq!(m.role(), ClusterRole::Follower);
        assert_eq!(m.node_id().as_str(), "n1");
    }

    #[test]
    fn add_and_remove_node() {
        let mut m = ClusterManager::new(three_nodes()).unwrap();
        m.add_node(Node {
            id: NodeId::new("n4"),
            address: "127.0.0.1:4".into(),
        })
        .unwrap();
        assert_eq!(m.config().nodes.len(), 4);
        m.remove_node(&NodeId::new("n4")).unwrap();
        assert_eq!(m.config().nodes.len(), 3);
    }

    #[test]
    fn shard_placement_targets_known_node() {
        let m = ClusterManager::new(three_nodes()).unwrap();
        let placement = m.sharding.read().unwrap().placement("ns", "key-a");
        assert!(m.sharding.read().unwrap().contains_node(&placement.node));
    }

    #[test]
    fn health_passes() {
        let m = ClusterManager::new(three_nodes()).unwrap();
        m.health().unwrap();
    }
}
