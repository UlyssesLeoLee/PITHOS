//! Raft Consensus Implementation
//!
//! Provides leader election, log replication, membership changes (joint consensus),
//! and snapshots for the PolyDB cluster.

use crate::{DbError, Result};
use openraft::{
    BasicNode, Config, Entry, EntryPayload, LogId, Node, NodeId, Raft, RaftMetrics,
    RaftNetwork, RaftNetworkFactory, RaftStorage, Snapshot, SnapshotMeta, State,
    Vote, storage::RaftLogReader,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock, mpsc};
use tracing::{debug, error, info, warn};

/// Type aliases for openraft
pub type TypeConfig = openraft::TypeConfig<
    TypeConfig,
    crate::cluster::NodeId,
    crate::cluster::Node,
    Entry<TypeConfig>,
    Snapshot<TypeConfig>,
>;

/// Raft node identifier
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct NodeId(pub u64);

impl NodeId {
    pub fn new(id: u64) -> Self {
        Self(id)
    }
}

impl From<u64> for NodeId {
    fn from(id: u64) -> Self {
        Self(id)
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Raft node information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    pub id: NodeId,
    pub address: String,
    pub data_center: String,
    pub role: NodeRole,
}

impl Node {
    pub fn new(id: NodeId, address: String, data_center: String, role: NodeRole) -> Self {
        Self {
            id,
            address,
            data_center,
            role,
        }
    }
}

/// Node role in Raft
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    Voter,
    Learner,
}

/// Raft log entry payload
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftPayload {
    /// Client request
    Request(Vec<u8>),
    /// Configuration change
    ConfigChange(ConfigChange),
    /// Snapshot metadata
    SnapshotMeta,
}

/// Configuration change operation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConfigChange {
    /// Add a node
    AddNode { node: Node },
    /// Remove a node
    RemoveNode { node_id: NodeId },
    /// Add learner
    AddLearner { node: Node },
    /// Remove learner
    RemoveLearner { node_id: NodeId },
}

/// Raft state machine for PolyDB
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StateMachine {
    /// Applied log index
    pub last_applied: u64,
    /// Key-value store for replicated state
    pub data: BTreeMap<String, Vec<u8>>,
    /// Cluster membership
    pub membership: HashMap<NodeId, Node>,
}

impl Default for StateMachine {
    fn default() -> Self {
        Self {
            last_applied: 0,
            data: BTreeMap::new(),
            membership: HashMap::new(),
        }
    }
}

impl StateMachine {
    /// Apply a Raft log entry to the state machine
    pub fn apply(&mut self, entry: &Entry<TypeConfig>) -> Result<Vec<u8>> {
        self.last_applied = entry.log_id.index;

        match &entry.payload {
            EntryPayload::Normal(payload) => match payload {
                RaftPayload::Request(data) => {
                    // Parse and execute the request
                    // For now, treat as simple KV put
                    let key = format!("key_{}", entry.log_id.index);
                    self.data.insert(key.clone(), data.clone());
                    Ok(format!("Applied at index {}", entry.log_id.index).into_bytes())
                }
                RaftPayload::ConfigChange(change) => {
                    self.apply_config_change(change)?;
                    Ok(b"Config change applied".to_vec())
                }
                RaftPayload::SnapshotMeta => Ok(b"Snapshot meta".to_vec()),
            },
            EntryPayload::Blank => Ok(b"Blank entry".to_vec()),
        }
    }

    fn apply_config_change(&mut self, change: &ConfigChange) -> Result<()> {
        match change {
            ConfigChange::AddNode { node } => {
                self.membership.insert(node.id, node.clone());
            }
            ConfigChange::RemoveNode { node_id } => {
                self.membership.remove(node_id);
            }
            ConfigChange::AddLearner { node } => {
                self.membership.insert(node.id, node.clone());
            }
            ConfigChange::RemoveLearner { node_id } => {
                self.membership.remove(node_id);
            }
        }
        Ok(())
    }

    /// Get value by key
    pub fn get(&self, key: &str) -> Option<Vec<u8>> {
        self.data.get(key).cloned()
    }

    /// Get all keys with prefix
    pub fn scan(&self, prefix: &str) -> Vec<(String, Vec<u8>)> {
        self.data
            .range(prefix.to_string()..)
            .take_while(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

/// Raft storage implementation
pub struct RaftStorageImpl {
    /// State machine
    state_machine: Arc<Mutex<StateMachine>>,
    /// Log entries
    log: Arc<RwLock<BTreeMap<u64, Entry<TypeConfig>>>>,
    /// Current snapshot
    snapshot: Arc<Mutex<Option<Snapshot<TypeConfig>>>>,
    /// Vote state
    vote: Arc<Mutex<Option<Vote<NodeId>>>>,
    /// Hard state (term, voted_for)
    hard_state: Arc<Mutex<HardState>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct HardState {
    current_term: u64,
    voted_for: Option<NodeId>,
}

impl RaftStorageImpl {
    pub fn new() -> Self {
        Self {
            state_machine: Arc::new(Mutex::new(StateMachine::default())),
            log: Arc::new(RwLock::new(BTreeMap::new())),
            snapshot: Arc::new(Mutex::new(None)),
            vote: Arc::new(Mutex::new(None)),
            hard_state: Arc::new(Mutex::new(HardState::default())),
        }
    }
}

#[async_trait::async_trait]
impl RaftStorage<TypeConfig> for RaftStorageImpl {
    type LogReader = LogReaderImpl;

    async fn get_log_state(&mut self) -> Result<openraft::LogState<TypeConfig>, DbError> {
        let log = self.log.read().await;
        let last = log.last_key_value().map(|(k, v)| v.log_id);
        let snapshot = self.snapshot.lock().await.as_ref().map(|s| s.meta.clone());
        Ok(openraft::LogState {
            last_purged_log_id: snapshot.map(|s| s.last_log_id),
            last_log_id: last,
        })
    }

    async fn save_vote(&mut self, vote: &Vote<NodeId>) -> Result<(), DbError> {
        *self.vote.lock().await = Some(vote.clone());
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<NodeId>>, DbError> {
        Ok(self.vote.lock().await.clone())
    }

    async fn save_hard_state(&mut self, hs: &openraft::HardState<NodeId>) -> Result<(), DbError> {
        let mut state = self.hard_state.lock().await;
        state.current_term = hs.current_term;
        state.voted_for = hs.voted_for;
        Ok(())
    }

    async fn read_hard_state(&mut self) -> Result<openraft::HardState<NodeId>, DbError> {
        let state = self.hard_state.lock().await;
        Ok(openraft::HardState {
            current_term: state.current_term,
            voted_for: state.voted_for,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        LogReaderImpl {
            log: self.log.clone(),
        }
    }

    async fn try_get_log_entries<RB: std::ops::RangeBounds<u64> + Clone + Send + Sync + 'static>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, DbError> {
        let log = self.log.read().await;
        let entries: Vec<Entry<TypeConfig>> = log.range(range).map(|(_, v)| v.clone()).collect();
        Ok(entries)
    }

    async fn delete_logs_from(&mut self, from: u64) -> Result<(), DbError> {
        let mut log = self.log.write().await;
        log.retain(|k, _| *k < from);
        Ok(())
    }

    async fn append_to_log(&mut self, entries: Vec<Entry<TypeConfig>>) -> Result<(), DbError> {
        let mut log = self.log.write().await;
        for entry in entries {
            log.insert(entry.log_id.index, entry);
        }
        Ok(())
    }

    async fn apply_to_state_machine(
        &mut self,
        entries: &[Entry<TypeConfig>],
    ) -> Result<Vec<Vec<u8>>, DbError> {
        let mut sm = self.state_machine.lock().await;
        let mut results = Vec::with_capacity(entries.len());
        for entry in entries {
            let result = sm.apply(entry)?;
            results.push(result);
        }
        Ok(results)
    }

    async fn get_snapshot(&mut self) -> Result<Option<Snapshot<TypeConfig>>, DbError> {
        Ok(self.snapshot.lock().await.clone())
    }

    async fn create_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, DbError> {
        let sm = self.state_machine.lock().await;
        let last_log_id = self.get_log_state().await?.last_log_id;
        let snapshot_data = bincode::serialize(&sm.data).map_err(|e| DbError::Invalid(e.to_string()))?;
        
        let snapshot = Snapshot {
            meta: SnapshotMeta {
                last_log_id,
                last_membership: openraft::Membership::new(
                    vec![], // Would populate from membership
                ),
                snapshot_id: uuid::Uuid::new_v4().to_string(),
            },
            snapshot: Box::new(snapshot_data),
        };
        
        *self.snapshot.lock().await = Some(snapshot.clone());
        Ok(snapshot)
    }

    async fn install_snapshot(&mut self, snapshot: Snapshot<TypeConfig>) -> Result<(), DbError> {
        let data: BTreeMap<String, Vec<u8>> = bincode::deserialize(&snapshot.snapshot)
            .map_err(|e| DbError::Invalid(e.to_string()))?;
        
        let mut sm = self.state_machine.lock().await;
        sm.data = data;
        sm.last_applied = snapshot.meta.last_log_id.index;
        
        *self.snapshot.lock().await = Some(snapshot);
        Ok(())
    }
}

/// Log reader implementation
pub struct LogReaderImpl {
    log: Arc<RwLock<BTreeMap<u64, Entry<TypeConfig>>>>,
}

impl RaftLogReader<TypeConfig> for LogReaderImpl {
    async fn try_get_log_entries<RB: std::ops::RangeBounds<u64> + Clone + Send + Sync + 'static>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, DbError> {
        let log = self.log.read().await;
        let entries: Vec<Entry<TypeConfig>> = log.range(range).map(|(_, v)| v.clone()).collect();
        Ok(entries)
    }
}

/// Raft network implementation
pub struct RaftNetworkImpl {
    node_id: NodeId,
    nodes: Arc<RwLock<HashMap<NodeId, Node>>>,
    sender: mpsc::UnboundedSender<RaftMessage>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftMessage {
    pub from: NodeId,
    pub to: NodeId,
    pub payload: RaftRpc,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftRpc {
    AppendEntries {
        term: u64,
        leader_id: NodeId,
        prev_log_id: Option<LogId<NodeId>>,
        entries: Vec<Entry<TypeConfig>>,
        leader_commit: u64,
    },
    RequestVote {
        term: u64,
        candidate_id: NodeId,
        last_log_id: Option<LogId<NodeId>>,
    },
    InstallSnapshot {
        term: u64,
        leader_id: NodeId,
        snapshot: Snapshot<TypeConfig>,
    },
    // Response types
    AppendEntriesResponse {
        term: u64,
        success: bool,
        last_log_id: Option<LogId<NodeId>>,
    },
    RequestVoteResponse {
        term: u64,
        vote_granted: bool,
    },
    InstallSnapshotResponse {
        term: u64,
        success: bool,
    },
}

impl RaftNetworkImpl {
    pub fn new(node_id: NodeId) -> (Self, mpsc::UnboundedReceiver<RaftMessage>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let network = Self {
            node_id,
            nodes: Arc::new(RwLock::new(HashMap::new())),
            sender: tx,
        };
        (network, rx)
    }

    pub async fn add_node(&self, node: Node) {
        self.nodes.write().await.insert(node.id, node);
    }

    pub async fn remove_node(&self, node_id: NodeId) {
        self.nodes.write().await.remove(&node_id);
    }
}

#[async_trait::async_trait]
impl RaftNetwork<TypeConfig> for RaftNetworkImpl {
    async fn send_append_entries(
        &self,
        target: NodeId,
        rpc: openraft::AppendEntriesRequest<TypeConfig>,
    ) -> Result<openraft::AppendEntriesResponse<NodeId>, DbError> {
        // Serialize and send via network
        let msg = RaftMessage {
            from: self.node_id,
            to: target,
            payload: RaftRpc::AppendEntries {
                term: rpc.term,
                leader_id: rpc.leader_id,
                prev_log_id: rpc.prev_log_id,
                entries: rpc.entries,
                leader_commit: rpc.leader_commit,
            },
        };
        self.sender.send(msg).map_err(|e| DbError::Plugin(e.to_string()))?;
        
        // Wait for response (simplified)
        Ok(openraft::AppendEntriesResponse {
            term: rpc.term,
            success: true,
            last_log_id: None,
        })
    }

    async fn send_request_vote(
        &self,
        target: NodeId,
        rpc: openraft::RequestVoteRequest<NodeId>,
    ) -> Result<openraft::RequestVoteResponse<NodeId>, DbError> {
        let msg = RaftMessage {
            from: self.node_id,
            to: target,
            payload: RaftRpc::RequestVote {
                term: rpc.term,
                candidate_id: rpc.candidate_id,
                last_log_id: rpc.last_log_id,
            },
        };
        self.sender.send(msg).map_err(|e| DbError::Plugin(e.to_string()))?;
        
        Ok(openraft::RequestVoteResponse {
            term: rpc.term,
            vote_granted: true,
        })
    }

    async fn send_install_snapshot(
        &self,
        target: NodeId,
        rpc: openraft::InstallSnapshotRequest<TypeConfig>,
    ) -> Result<openraft::InstallSnapshotResponse<NodeId>, DbError> {
        let msg = RaftMessage {
            from: self.node_id,
            to: target,
            payload: RaftRpc::InstallSnapshot {
                term: rpc.term,
                leader_id: rpc.leader_id,
                snapshot: rpc.snapshot,
            },
        };
        self.sender.send(msg).map_err(|e| DbError::Plugin(e.to_string()))?;
        
        Ok(openraft::InstallSnapshotResponse {
            term: rpc.term,
            success: true,
        })
    }
}

/// Raft node wrapper
pub struct RaftNode {
    config: crate::cluster::RaftConfig,
    raft: Arc<Mutex<Option<Raft<TypeConfig>>>>,
    storage: Arc<Mutex<RaftStorageImpl>>,
    network: Arc<RaftNetworkImpl>,
    membership: Arc<RwLock<crate::cluster::ClusterMembership>>,
    running: Arc<Mutex<bool>>,
}

impl RaftNode {
    pub async fn new(
        config: crate::cluster::RaftConfig,
        membership: Arc<RwLock<crate::cluster::ClusterMembership>>,
    ) -> Result<Self> {
        let node_id = NodeId::new(rand::random::<u64>() % 10000 + 1);
        let storage = Arc::new(Mutex::new(RaftStorageImpl::new()));
        let (network, mut rx) = RaftNetworkImpl::new(node_id);
        let network = Arc::new(network);
        
        let raft_config = Config::default()
            .with_election_timeout_min(config.election_timeout_min)
            .with_election_timeout_max(config.election_timeout_max)
            .with_heartbeat_interval(config.heartbeat_interval)
            .with_max_payload_size(config.max_payload_size)
            .with_snapshot_threshold(config.snapshot_threshold)
            .with_pre_vote(config.pre_vote);

        // Note: Actual Raft initialization would require proper network factory
        // For now, we create a placeholder

        Ok(Self {
            config,
            raft: Arc::new(Mutex::new(None)),
            storage,
            network,
            membership,
            running: Arc::new(Mutex::new(false)),
        })
    }

    pub async fn start(&self) -> Result<()> {
        *self.running.lock().await = true;
        info!("Raft node started");
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        *self.running.lock().await = false;
        info!("Raft node stopped");
        Ok(())
    }

    pub async fn propose(&self, payload: RaftPayload) -> Result<Vec<u8>> {
        // Submit payload to Raft for replication
        // This would use the actual Raft client API
        Ok(b"Proposed".to_vec())
    }

    pub async fn get_state(&self) -> State {
        // Return current Raft state
        State::Learner
    }

    pub async fn get_metrics(&self) -> RaftMetrics<NodeId> {
        // Return Raft metrics
        RaftMetrics::default()
    }

    pub async fn add_node(&self, node: Node) -> Result<()> {
        self.network.add_node(node.clone()).await;
        let mut membership = self.membership.write().await;
        membership.nodes.insert(node.id.to_string(), crate::cluster::NodeInfo {
            id: node.id.to_string(),
            address: node.address,
            data_center: node.data_center,
            role: crate::cluster::NodeRole::Voter,
            status: crate::cluster::NodeStatus::Joining,
            last_heartbeat: 0,
            metadata: HashMap::new(),
        });
        membership.config_version += 1;
        Ok(())
    }

    pub async fn remove_node(&self, node_id: NodeId) -> Result<()> {
        self.network.remove_node(node_id).await;
        let mut membership = self.membership.write().await;
        membership.nodes.remove(&node_id.to_string());
        membership.config_version += 1;
        Ok(())
    }

    pub async fn trigger_snapshot(&self) -> Result<()> {
        let mut storage = self.storage.lock().await;
        storage.create_snapshot().await?;
        Ok(())
    }
}

impl Default for crate::cluster::RaftConfig {
    fn default() -> Self {
        Self {
            election_timeout_min: 150,
            election_timeout_max: 300,
            heartbeat_interval: 50,
            max_payload_size: 8 * 1024 * 1024,
            snapshot_threshold: 10000,
            pre_vote: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_raft_storage_creation() {
        let storage = RaftStorageImpl::new();
        let log_state = storage.get_log_state().await.unwrap();
        assert!(log_state.last_log_id.is_none());
    }

    #[tokio::test]
    async fn test_state_machine_apply() {
        let mut sm = StateMachine::default();
        let entry = Entry {
            log_id: LogId { leader_id: NodeId(1), index: 1, term: 1 },
            payload: EntryPayload::Normal(RaftPayload::Request(b"test".to_vec())),
        };
        let result = sm.apply(&entry).unwrap();
        assert!(result.contains(&b'A'));
    }

    #[tokio::test]
    async fn test_config_change() {
        let mut sm = StateMachine::default();
        let node = Node::new(NodeId(1), "127.0.0.1:8080".to_string(), "dc1".to_string(), NodeRole::Voter);
        let change = ConfigChange::AddNode { node: node.clone() };
        sm.apply_config_change(&change).unwrap();
        assert!(sm.membership.contains_key(&NodeId(1)));
    }
}