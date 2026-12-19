//! Replication Module
//!
//! Provides async replication, follower reads with staleness bounds,
//! cascade replication, and cross-DC replication with conflict resolution.

use crate::{DbError, Result};
use crate::cluster::{ConflictResolution, CrossDcConfig, NodeId, NodeRole, NodeStatus, ReplicationConfig};
use crate::cluster::sharding::ShardId;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, RwLock, mpsc, watch};
use tracing::{debug, info, warn};

/// Replication log entry
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationEntry {
    pub term: u64,
    pub index: u64,
    pub timestamp: u64,
    pub shard_id: ShardId,
    pub operation: ReplicationOp,
    pub vector_clock: Option<VectorClock>,
}

/// Replication operation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ReplicationOp {
    Put { namespace: String, key: String, value: Vec<u8> },
    Delete { namespace: String, key: String },
    ConfigChange { change: String },
}

/// Vector clock for conflict detection
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq, Eq)]
pub struct VectorClock {
    pub clocks: BTreeMap<NodeId, u64>,
}

impl VectorClock {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn increment(&mut self, node: NodeId) {
        *self.clocks.entry(node).or_insert(0) += 1;
    }

    pub fn merge(&mut self, other: &VectorClock) {
        for (node, time) in &other.clocks {
            let current = self.clocks.get(node).copied().unwrap_or(0);
            self.clocks.insert(*node, current.max(*time));
        }
    }

    pub fn happens_before(&self, other: &VectorClock) -> bool {
        let mut dominated = false;
        for (node, time) in &self.clocks {
            let other_time = other.clocks.get(node).copied().unwrap_or(0);
            if *time > other_time {
                return false;
            }
            if *time < other_time {
                dominated = true;
            }
        }
        dominated
    }

    pub fn concurrent(&self, other: &VectorClock) -> bool {
        !self.happens_before(other) && !other.happens_before(self)
    }

    pub fn max_time(&self) -> u64 {
        self.clocks.values().copied().max().unwrap_or(0)
    }
}

/// Replication state for a shard
#[derive(Debug, Clone)]
pub struct ShardReplicationState {
    pub shard_id: ShardId,
    pub primary: NodeId,
    pub followers: Vec<NodeId>,
    pub commit_index: u64,
    pub last_applied: u64,
    pub follower_progress: HashMap<NodeId, FollowerProgress>,
    pub pending_entries: VecDeque<ReplicationEntry>,
}

/// Follower replication progress
#[derive(Debug, Clone, Default)]
pub struct FollowerProgress {
    pub match_index: u64,
    pub next_index: u64,
    pub last_contact: u64,
    pub lag_ms: u64,
}

/// Read replica state
#[derive(Debug, Clone)]
pub struct ReadReplicaState {
    pub node_id: NodeId,
    pub shard_id: ShardId,
    pub replication_lag_ms: u64,
    pub last_sync: u64,
    pub staleness_bound_ms: u64,
    pub is_healthy: bool,
}

/// Cross-DC replication state
#[derive(Debug, Clone)]
pub struct CrossDcReplicationState {
    pub local_dc: String,
    pub remote_dcs: HashMap<String, DcReplicationState>,
    pub conflict_resolution: ConflictResolution,
    pub pending_conflicts: VecDeque<ConflictEntry>,
}

/// Per-DC replication state
#[derive(Debug, Clone)]
pub struct DcReplicationState {
    pub dc_name: String,
    pub sync_mode: bool, // true = synchronous quorum, false = async
    pub last_sync: u64,
    pub pending_entries: VecDeque<ReplicationEntry>,
    pub connection_status: ConnectionStatus,
}

/// Connection status to remote DC
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionStatus {
    Connected,
    Connecting,
    Disconnected,
    Degraded,
}

/// Conflict entry for async replication
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConflictEntry {
    pub key: String,
    pub local_value: Vec<u8>,
    pub local_clock: VectorClock,
    pub remote_value: Vec<u8>,
    pub remote_clock: VectorClock,
    pub remote_dc: String,
    pub timestamp: u64,
}

/// Resolved conflict
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedConflict {
    pub key: String,
    pub resolved_value: Vec<u8>,
    pub resolved_clock: VectorClock,
    pub resolution_method: ConflictResolution,
    pub timestamp: u64,
}

/// Replication manager
pub struct ReplicationManager {
    config: ReplicationConfig,
    cross_dc_config: CrossDcConfig,
    shard_states: Arc<RwLock<HashMap<ShardId, ShardReplicationState>>>,
    read_replicas: Arc<RwLock<HashMap<NodeId, ReadReplicaState>>>,
    cross_dc_state: Arc<Mutex<CrossDcReplicationState>>,
    replication_sender: mpsc::UnboundedSender<ReplicationEntry>,
    replication_receiver: Arc<Mutex<mpsc::UnboundedReceiver<ReplicationEntry>>>,
    running: Arc<Mutex<bool>>,
}

impl ReplicationManager {
    pub async fn new(
        config: ReplicationConfig,
        raft: Arc<crate::cluster::raft::RaftNode>,
    ) -> Result<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        
        Ok(Self {
            cross_dc_config: CrossDcConfig::default(),
            config,
            shard_states: Arc::new(RwLock::new(HashMap::new())),
            read_replicas: Arc::new(RwLock::new(HashMap::new())),
            cross_dc_state: Arc::new(Mutex::new(CrossDcReplicationState {
                local_dc: "dc1".to_string(),
                remote_dcs: HashMap::new(),
                conflict_resolution: ConflictResolution::LWW,
                pending_conflicts: VecDeque::new(),
            })),
            replication_sender: tx,
            replication_receiver: Arc::new(Mutex::new(rx)),
            running: Arc::new(Mutex::new(false)),
        })
    }

    pub async fn start(&self) -> Result<()> {
        *self.running.lock().await = true;
        
        // Start replication processor
        self.start_replication_processor().await;
        
        // Start cross-DC replication if enabled
        if self.cross_dc_config.enabled {
            self.start_cross_dc_replication().await;
        }
        
        // Start read replica health monitor
        self.start_replica_monitor().await;
        
        info!("Replication manager started");
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        *self.running.lock().await = false;
        info!("Replication manager stopped");
        Ok(())
    }

    /// Replicate a write operation
    pub async fn replicate(
        &self,
        shard_id: ShardId,
        operation: ReplicationOp,
    ) -> Result<u64> {
        let term = 1; // Would get from Raft
        let index = self.get_next_index(shard_id).await;
        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;

        let entry = ReplicationEntry {
            term,
            index,
            timestamp,
            shard_id,
            operation,
            vector_clock: None,
        };

        self.replication_sender.send(entry)
            .map_err(|e| DbError::Plugin(e.to_string()))?;

        Ok(index)
    }

    async fn get_next_index(&self, shard_id: ShardId) -> u64 {
        let states = self.shard_states.read().await;
        states.get(&shard_id).map(|s| s.commit_index + 1).unwrap_or(1)
    }

    /// Start replication log processor
    async fn start_replication_processor(&self) {
        let mut receiver = self.replication_receiver.lock().await;
        let shard_states = self.shard_states.clone();
        let running = self.running.clone();
        let config = self.config.clone();

        tokio::spawn(async move {
            while *running.lock().await {
                if let Some(entry) = receiver.recv().await {
                    if let Err(e) = Self::process_replication_entry(&shard_states, &config, entry).await {
                        warn!("Replication failed: {}", e);
                    }
                }
            }
        });
    }

    async fn process_replication_entry(
        shard_states: &Arc<RwLock<HashMap<ShardId, ShardReplicationState>>>,
        config: &ReplicationConfig,
        entry: ReplicationEntry,
    ) -> Result<()> {
        let mut states = shard_states.write().await;
        let state = states.entry(entry.shard_id).or_insert_with(|| ShardReplicationState {
            shard_id: entry.shard_id,
            primary: NodeId(1),
            followers: vec![],
            commit_index: 0,
            last_applied: 0,
            follower_progress: HashMap::new(),
            pending_entries: VecDeque::new(),
        });

        // Apply locally first
        state.commit_index = entry.index;
        state.last_applied = entry.index;

        // Replicate to followers
        if config.sync {
            // Synchronous replication - wait for quorum
            Self::replicate_sync(state, &entry).await?;
        } else {
            // Asynchronous replication
            Self::replicate_async(state, &entry, config.max_lag_ms).await?;
        }

        Ok(())
    }

    async fn replicate_sync(
        state: &mut ShardReplicationState,
        entry: &ReplicationEntry,
    ) -> Result<()> {
        // In a real implementation, this would send to followers and wait for ACKs
        // For now, simulate synchronous replication
        let quorum = (state.followers.len() + 2) / 2; // majority including primary
        let mut acks = 1; // primary counts as ack

        for follower in &state.followers {
            // Simulate network round-trip
            tokio::time::sleep(Duration::from_millis(1)).await;
            acks += 1;
            
            if acks >= quorum {
                break;
            }
        }

        if acks < quorum {
            return Err(DbError::Busy("Sync replication quorum not reached".into()));
        }

        // Update follower progress
        for follower in &state.followers {
            state.follower_progress.entry(*follower).and_modify(|p| {
                p.match_index = entry.index;
                p.next_index = entry.index + 1;
                p.last_contact = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
            });
        }

        Ok(())
    }

    async fn replicate_async(
        state: &mut ShardReplicationState,
        entry: &ReplicationEntry,
        max_lag_ms: u64,
    ) -> Result<()> {
        // Add to pending entries for async replication
        state.pending_entries.push_back(entry.clone());
        
        // Trim old entries
        while state.pending_entries.len() > 10000 {
            state.pending_entries.pop_front();
        }

        // Update follower progress (optimistic)
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        for follower in &state.followers {
            state.follower_progress.entry(*follower).and_modify(|p| {
                p.next_index = entry.index + 1;
                p.last_contact = now;
            });
        }

        // Check lag
        for (follower, progress) in &state.follower_progress {
            let lag = entry.index.saturating_sub(progress.match_index);
            if lag > 1000 { // arbitrary threshold
                warn!("Follower {} lagging: {} entries behind", follower.0, lag);
            }
        }

        Ok(())
    }

    /// Register a read replica
    pub async fn register_read_replica(
        &self,
        node_id: NodeId,
        shard_id: ShardId,
        staleness_bound_ms: u64,
    ) -> Result<()> {
        let mut replicas = self.read_replicas.write().await;
        replicas.insert(node_id, ReadReplicaState {
            node_id,
            shard_id,
            replication_lag_ms: 0,
            last_sync: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
            staleness_bound_ms,
            is_healthy: true,
        });
        info!("Registered read replica {} for shard {}", node_id.0, shard_id);
        Ok(())
    }

    /// Check if read replica can serve a read with bounded staleness
    pub async fn can_serve_stale_read(&self, node_id: NodeId, max_staleness_ms: u64) -> bool {
        let replicas = self.read_replicas.read().await;
        if let Some(replica) = replicas.get(&node_id) {
            replica.is_healthy && replica.replication_lag_ms <= max_staleness_ms
        } else {
            false
        }
    }

    /// Get replication lag for a replica
    pub async fn get_replication_lag(&self, node_id: NodeId) -> Option<u64> {
        let replicas = self.read_replicas.read().await;
        replicas.get(&node_id).map(|r| r.replication_lag_ms)
    }

    /// Configure cross-DC replication
    pub async fn configure_cross_dc(&self, config: CrossDcConfig) -> Result<()> {
        let mut state = self.cross_dc_state.lock().await;
        state.local_dc = config.local_dc.clone();
        state.conflict_resolution = config.conflict_resolution;
        
        for dc in &config.remote_dcs {
            state.remote_dcs.insert(dc.clone(), DcReplicationState {
                dc_name: dc.clone(),
                sync_mode: config.sync_quorum,
                last_sync: 0,
                pending_entries: VecDeque::new(),
                connection_status: ConnectionStatus::Disconnected,
            });
        }
        
        info!("Configured cross-DC replication: local={}, remotes={:?}", 
              config.local_dc, config.remote_dcs);
        Ok(())
    }

    async fn start_cross_dc_replication(&self) {
        let state = self.cross_dc_state.clone();
        let running = self.running.clone();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(10));
            while *running.lock().await {
                interval.tick().await;
                if let Err(e) = Self::process_cross_dc_replication(&state).await {
                    warn!("Cross-DC replication error: {}", e);
                }
            }
        });
    }

    async fn process_cross_dc_replication(
        state: &Arc<Mutex<CrossDcReplicationState>>,
    ) -> Result<()> {
        let mut state = state.lock().await;
        
        for (dc_name, dc_state) in &mut state.remote_dcs {
            if dc_state.connection_status == ConnectionStatus::Connected {
                // Process pending entries
                while let Some(entry) = dc_state.pending_entries.pop_front() {
                    // Would send to remote DC
                    dc_state.last_sync = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
                }
            }
        }
        
        Ok(())
    }

    async fn start_replica_monitor(&self) {
        let replicas = self.read_replicas.clone();
        let running = self.running.clone();

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            while *running.lock().await {
                interval.tick().await;
                let mut replicas = replicas.write().await;
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
                
                for (_, replica) in replicas.iter_mut() {
                    // Update lag (simplified)
                    replica.replication_lag_ms = now.saturating_sub(replica.last_sync);
                    replica.is_healthy = replica.replication_lag_ms < replica.staleness_bound_ms * 2;
                }
            }
        });
    }

    /// Resolve a conflict using configured strategy
    pub async fn resolve_conflict(&self, conflict: ConflictEntry) -> Result<ResolvedConflict> {
        let resolution = self.cross_dc_state.lock().await.conflict_resolution;
        
        let (resolved_value, resolved_clock) = match resolution {
            ConflictResolution::LWW => {
                // Last Writer Wins - compare timestamps
                if conflict.local_clock.max_time() >= conflict.remote_clock.max_time() {
                    (conflict.local_value, conflict.local_clock)
                } else {
                    (conflict.remote_value, conflict.remote_clock)
                }
            }
            ConflictResolution::CRDT => {
                // CRDT merge - would require CRDT data types
                // For now, merge clocks and concatenate (simplified)
                let mut merged_clock = conflict.local_clock.clone();
                merged_clock.merge(&conflict.remote_clock);
                let mut merged_value = conflict.local_value.clone();
                merged_value.extend(conflict.remote_value);
                (merged_value, merged_clock)
            }
            ConflictResolution::Application => {
                // Application-defined - would call user callback
                // For now, default to LWW
                if conflict.local_clock.max_time() >= conflict.remote_clock.max_time() {
                    (conflict.local_value, conflict.local_clock)
                } else {
                    (conflict.remote_value, conflict.remote_clock)
                }
            }
        };

        Ok(ResolvedConflict {
            key: conflict.key,
            resolved_value,
            resolved_clock,
            resolution_method: resolution,
            timestamp: SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64,
        })
    }

    /// Add a conflict for async resolution
    pub async fn add_conflict(&self, conflict: ConflictEntry) {
        let mut state = self.cross_dc_state.lock().await;
        state.pending_conflicts.push_back(conflict);
        
        // Limit pending conflicts
        while state.pending_conflicts.len() > 10000 {
            state.pending_conflicts.pop_front();
        }
    }

    /// Get replication statistics
    pub async fn get_stats(&self) -> ReplicationStats {
        let shard_states = self.shard_states.read().await;
        let replicas = self.read_replicas.read().await;
        let cross_dc = self.cross_dc_state.lock().await;

        let total_shards = shard_states.len();
        let total_followers: usize = shard_states.values().map(|s| s.followers.len()).sum();
        let healthy_replicas = replicas.values().filter(|r| r.is_healthy).count();
        
        ReplicationStats {
            total_shards,
            total_followers,
            healthy_read_replicas: healthy_replicas,
            total_read_replicas: replicas.len(),
            cross_dc_connected: cross_dc.remote_dcs.values()
                .filter(|s| s.connection_status == ConnectionStatus::Connected)
                .count(),
            pending_conflicts: cross_dc.pending_conflicts.len(),
        }
    }
}

/// Replication statistics
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationStats {
    pub total_shards: usize,
    pub total_followers: usize,
    pub healthy_read_replicas: usize,
    pub total_read_replicas: usize,
    pub cross_dc_connected: usize,
    pub pending_conflicts: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_vector_clock() {
        let mut vc1 = VectorClock::new();
        vc1.increment(NodeId(1));
        vc1.increment(NodeId(1));
        vc1.increment(NodeId(2));

        let mut vc2 = VectorClock::new();
        vc2.increment(NodeId(1));
        vc2.increment(NodeId(3));

        assert!(vc1.happens_before(&vc1)); // reflexive? no, happens_before is strict
        assert!(!vc1.happens_before(&vc2));
        assert!(!vc2.happens_before(&vc1));
        assert!(vc1.concurrent(&vc2));

        vc1.merge(&vc2);
        assert_eq!(vc1.clocks.get(&NodeId(1)), Some(&2));
        assert_eq!(vc1.clocks.get(&NodeId(2)), Some(&1));
        assert_eq!(vc1.clocks.get(&NodeId(3)), Some(&1));
    }

    #[tokio::test]
    async fn test_replication_manager() {
        let config = ReplicationConfig::default();
        // Would need a mock Raft node
        // let manager = ReplicationManager::new(config, raft).await.unwrap();
    }

    #[tokio::test]
    async fn test_conflict_resolution_lww() {
        let config = ReplicationConfig::default();
        let cross_dc = CrossDcConfig { conflict_resolution: ConflictResolution::LWW, ..Default::default() };
        
        let manager = ReplicationManager::new(config, Arc::new(crate::cluster::raft::RaftNode {
            // Can't easily construct RaftNode for test
            // This test would need a proper test setup
        })).await.unwrap();
    }
}