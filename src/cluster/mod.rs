//! Clustering & Distribution module for PolyDB
//!
//! This module provides:
//! - Raft consensus for leader election and log replication
//! - Sharding with consistent hashing and range partitioning
//! - Read replicas with async replication and staleness bounds
//! - Cross-DC replication with synchronous quorum and async conflict resolution
//! - Distributed transactions with 2PC and Percolator-style coordination

pub mod gossip;
pub mod raft;
pub mod replication;
pub mod sharding;
pub mod transactions;

// Re-export key types
pub use gossip::GossipManager;
pub use raft::{NodeId, Node, NodeRole, RaftNode, RaftConfig as RaftNodeConfig, RaftPayload, ConfigChange};
pub use replication::{ReplicationManager, ReplicationConfig as ReplicationManagerConfig, ReplicationEntry, ReplicationOp, VectorClock, ConflictEntry, ResolvedConflict, ConflictResolution, ReadReplicaState, CrossDcReplicationState};
pub use sharding::{ShardManager, Shard, ShardId, ShardStatus, ShardingConfig as ShardingManagerConfig, ShardingStrategy};
pub use transactions::{TransactionCoordinator, TransactionId, TransactionState, IsolationLevel, TxOperation, LockType, LockKey, TwoPCCoordinator, PercolatorCoordinator, DeadlockDetector};

use crate::{DbError, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

/// Cluster configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterConfig {
    /// Unique cluster identifier
    pub cluster_id: String,
    /// This node's identifier
    pub node_id: String,
    /// Raft configuration
    pub raft: RaftConfig,
    /// Sharding configuration
    pub sharding: ShardingConfig,
    /// Replication configuration
    pub replication: ReplicationConfig,
    /// Cross-DC configuration
    pub cross_dc: CrossDcConfig,
    /// Distributed transaction configuration
    pub transactions: TransactionConfig,
}

/// Raft consensus configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftConfig {
    /// Election timeout range (ms)
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    /// Heartbeat interval (ms)
    pub heartbeat_interval: u64,
    /// Max payload size for replication
    pub max_payload_size: usize,
    /// Snapshot threshold (log entries)
    pub snapshot_threshold: u64,
    /// Enable pre-vote for stability
    pub pre_vote: bool,
}

/// Sharding configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardingConfig {
    /// Sharding strategy
    pub strategy: ShardingStrategy,
    /// Number of virtual nodes for consistent hashing
    pub virtual_nodes: usize,
    /// Shard split threshold (keys)
    pub split_threshold: usize,
    /// Shard merge threshold (keys)
    pub merge_threshold: usize,
    /// Rebalancing enabled
    pub auto_rebalance: bool,
}

/// Sharding strategy
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardingStrategy {
    /// Jump consistent hashing
    JumpHash,
    /// Rendezvous hashing
    RendezvousHash,
    /// Range partitioning
    RangePartition,
}

/// Replication configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationConfig {
    /// Replication factor
    pub factor: usize,
    /// Sync replication (Raft) or async
    pub sync: bool,
    /// Max replication lag (ms) for async
    pub max_lag_ms: u64,
    /// Enable cascade replication
    pub cascade: bool,
}

/// Cross-DC configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossDcConfig {
    /// Enable cross-DC replication
    pub enabled: bool,
    /// Local data center
    pub local_dc: String,
    /// Remote data centers
    pub remote_dcs: Vec<String>,
    /// Synchronous quorum for cross-DC
    pub sync_quorum: bool,
    /// Async replication with vector clocks
    pub vector_clocks: bool,
    /// Conflict resolution strategy
    pub conflict_resolution: ConflictResolution,
}

/// Conflict resolution strategy
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ConflictResolution {
    /// Last Writer Wins
    LWW,
    /// CRDT-based
    CRDT,
    /// Application-defined
    Application,
}

/// Distributed transaction configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransactionConfig {
    /// Transaction coordinator type
    pub coordinator: TransactionCoordinator,
    /// Lock service configuration
    pub lock_service: LockServiceConfig,
    /// Transaction timeout (ms)
    pub timeout_ms: u64,
    /// Deadlock detection interval (ms)
    pub deadlock_interval_ms: u64,
}

/// Transaction coordinator type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransactionCoordinator {
    /// Two-Phase Commit
    TwoPC,
    /// Percolator-style (lock + write + commit)
    Percolator,
}

/// Lock service configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockServiceConfig {
    /// Lock service endpoints (Raft group)
    pub endpoints: Vec<String>,
    /// Lock TTL (ms)
    pub lock_ttl_ms: u64,
    /// Max retries
    pub max_retries: usize,
}

/// Cluster membership information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterMembership {
    /// Node ID -> Node info
    pub nodes: HashMap<String, NodeInfo>,
    /// Current term
    pub term: u64,
    /// Leader node ID
    pub leader: Option<String>,
    /// Configuration version
    pub config_version: u64,
}

/// Node information
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    pub id: String,
    pub address: String,
    pub data_center: String,
    pub role: NodeRole,
    pub status: NodeStatus,
    pub last_heartbeat: u64,
    pub metadata: HashMap<String, String>,
}

/// Node role in cluster
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeRole {
    /// Voting member
    Voter,
    /// Non-voting learner
    Learner,
    /// Read replica
    ReadReplica,
}

/// Node status
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeStatus {
    /// Healthy and active
    Healthy,
    /// Suspected failure
    Suspect,
    /// Confirmed down
    Down,
    /// Joining cluster
    Joining,
    /// Leaving cluster
    Leaving,
}

/// Cluster manager - main entry point for clustering operations
pub struct ClusterManager {
    config: ClusterConfig,
    membership: Arc<RwLock<ClusterMembership>>,
    raft: Arc<raft::RaftNode>,
    sharding: Arc<sharding::ShardManager>,
    replication: Arc<replication::ReplicationManager>,
    transactions: Arc<transactions::TransactionCoordinator>,
}

impl ClusterManager {
    /// Create a new cluster manager
    pub async fn new(config: ClusterConfig) -> Result<Self> {
        let membership = Arc::new(RwLock::new(ClusterMembership {
            nodes: HashMap::new(),
            term: 0,
            leader: None,
            config_version: 0,
        }));

        // Initialize sub-components
        let raft = Arc::new(raft::RaftNode::new(config.raft.clone(), membership.clone()).await?);
        let sharding = Arc::new(sharding::ShardManager::new(config.sharding.clone()).await?);
        let replication = Arc::new(replication::ReplicationManager::new(
            config.replication.clone(),
            raft.clone(),
        ).await?);
        let transactions = Arc::new(transactions::TransactionCoordinator::new(
            config.transactions.clone(),
            raft.clone(),
        ).await?);

        Ok(Self {
            config,
            membership,
            raft,
            sharding,
            replication,
            transactions,
        })
    }

    /// Start the cluster manager
    pub async fn start(&self) -> Result<()> {
        self.raft.start().await?;
        self.sharding.start().await?;
        self.replication.start().await?;
        self.transactions.start().await?;
        Ok(())
    }

    /// Stop the cluster manager
    pub async fn stop(&self) -> Result<()> {
        self.transactions.stop().await?;
        self.replication.stop().await?;
        self.sharding.stop().await?;
        self.raft.stop().await?;
        Ok(())
    }

    /// Get cluster membership
    pub async fn membership(&self) -> ClusterMembership {
        self.membership.read().await.clone()
    }

    /// Add a node to the cluster
    pub async fn add_node(&self, node: NodeInfo) -> Result<()> {
        let mut membership = self.membership.write().await;
        membership.nodes.insert(node.id.clone(), node);
        membership.config_version += 1;
        Ok(())
    }

    /// Remove a node from the cluster
    pub async fn remove_node(&self, node_id: &str) -> Result<()> {
        let mut membership = self.membership.write().await;
        membership.nodes.remove(node_id);
        membership.config_version += 1;
        Ok(())
    }

    /// Get Raft node reference
    pub fn raft(&self) -> &Arc<raft::RaftNode> {
        &self.raft
    }

    /// Get shard manager reference
    pub fn sharding(&self) -> &Arc<sharding::ShardManager> {
        &self.sharding
    }

    /// Get replication manager reference
    pub fn replication(&self) -> &Arc<replication::ReplicationManager> {
        &self.replication
    }

    /// Get transaction coordinator reference
    pub fn transactions(&self) -> &Arc<transactions::TransactionCoordinator> {
        &self.transactions
    }
}

impl Default for ClusterConfig {
    fn default() -> Self {
        Self {
            cluster_id: uuid::Uuid::new_v4().to_string(),
            node_id: uuid::Uuid::new_v4().to_string(),
            raft: RaftConfig::default(),
            sharding: ShardingConfig::default(),
            replication: ReplicationConfig::default(),
            cross_dc: CrossDcConfig::default(),
            transactions: TransactionConfig::default(),
        }
    }
}

impl Default for RaftConfig {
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

impl Default for ShardingConfig {
    fn default() -> Self {
        Self {
            strategy: ShardingStrategy::JumpHash,
            virtual_nodes: 150,
            split_threshold: 100000,
            merge_threshold: 10000,
            auto_rebalance: true,
        }
    }
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self {
            factor: 3,
            sync: true,
            max_lag_ms: 100,
            cascade: false,
        }
    }
}

impl Default for CrossDcConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            local_dc: "dc1".to_string(),
            remote_dcs: vec![],
            sync_quorum: false,
            vector_clocks: true,
            conflict_resolution: ConflictResolution::LWW,
        }
    }
}

impl Default for TransactionConfig {
    fn default() -> Self {
        Self {
            coordinator: TransactionCoordinator::Percolator,
            lock_service: LockServiceConfig {
                endpoints: vec![],
                lock_ttl_ms: 30000,
                max_retries: 3,
            },
            timeout_ms: 60000,
            deadlock_interval_ms: 5000,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cluster_config_default() {
        let config = ClusterConfig::default();
        assert!(!config.cluster_id.is_empty());
        assert!(!config.node_id.is_empty());
        assert_eq!(config.raft.election_timeout_min, 150);
        assert_eq!(config.sharding.strategy, ShardingStrategy::JumpHash);
        assert_eq!(config.replication.factor, 3);
    }

    #[tokio::test]
    async fn test_cluster_manager_creation() {
        let config = ClusterConfig::default();
        let manager = ClusterManager::new(config).await;
        assert!(manager.is_ok());
    }
}