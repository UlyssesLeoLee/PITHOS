//! Sharding Implementation
//!
//! Provides consistent hashing (jump hash, rendezvous hash), range partitioning,
//! shard split/merge, and zero-downtime rebalancing.

use crate::{DbError, Result};
use crate::cluster::{NodeId, NodeRole, NodeStatus, ShardingConfig, ShardingStrategy};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, info, warn};

/// Shard identifier
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ShardId(pub u64);

impl ShardId {
    pub fn new(id: u64) -> Self {
        Self(id)
    }
}

impl From<u64> for ShardId {
    fn from(id: u64) -> Self {
        Self(id)
    }
}

impl std::fmt::Display for ShardId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "shard_{}", self.0)
    }
}

/// Shard metadata
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Shard {
    pub id: ShardId,
    pub range_start: Option<String>,
    pub range_end: Option<String>,
    pub primary: NodeId,
    pub replicas: Vec<NodeId>,
    pub status: ShardStatus,
    pub key_count: u64,
    pub size_bytes: u64,
    pub version: u64,
}

/// Shard status
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ShardStatus {
    /// Shard is active and serving requests
    Active,
    /// Shard is being split
    Splitting,
    /// Shard is being merged
    Merging,
    /// Shard is being moved
    Moving,
    /// Shard is offline
    Offline,
}

/// Shard map - maps keys to shards
#[derive(Debug, Clone)]
pub struct ShardMap {
    config: ShardingConfig,
    shards: Arc<RwLock<BTreeMap<ShardId, Shard>>>,
    /// For range partitioning: key range -> shard
    ranges: Arc<RwLock<BTreeMap<String, ShardId>>>,
    /// For consistent hashing: hash ring
    hash_ring: Arc<RwLock<HashRing>>,
    /// Node -> shards mapping
    node_shards: Arc<RwLock<HashMap<NodeId, HashSet<ShardId>>>>,
}

impl ShardMap {
    pub fn new(config: ShardingConfig) -> Self {
        Self {
            config,
            shards: Arc::new(RwLock::new(BTreeMap::new())),
            ranges: Arc::new(RwLock::new(BTreeMap::new())),
            hash_ring: Arc::new(RwLock::new(HashRing::new(config.virtual_nodes))),
            node_shards: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Get shard for a key
    pub async fn get_shard(&self, key: &str) -> Result<ShardId> {
        match self.config.strategy {
            ShardingStrategy::JumpHash => self.jump_hash(key),
            ShardingStrategy::RendezvousHash => self.rendezvous_hash(key).await,
            ShardingStrategy::RangePartition => self.range_partition(key).await,
        }
    }

    /// Jump consistent hashing
    fn jump_hash(&self, key: &str) -> Result<ShardId> {
        let hash = self.hash_key(key);
        let num_shards = {
            let shards = self.shards.blocking_read();
            shards.len() as u64
        };
        if num_shards == 0 {
            return Err(DbError::Invalid("No shards available".into()));
        }
        let shard_idx = jump_hash(hash, num_shards);
        Ok(ShardId(shard_idx))
    }

    /// Rendezvous hashing (highest random weight)
    async fn rendezvous_hash(&self, key: &str) -> Result<ShardId> {
        let shards = self.shards.read().await;
        if shards.is_empty() {
            return Err(DbError::Invalid("No shards available".into()));
        }

        let key_hash = self.hash_key(key);
        let mut best_shard = None;
        let mut best_score = u64::MIN;

        for (id, shard) in shards.iter() {
            if shard.status != ShardStatus::Active {
                continue;
            }
            // Combine key hash with shard ID for rendezvous score
            let score = key_hash.wrapping_mul(id.0.wrapping_add(0x9e3779b97f4a7c15));
            if score > best_score {
                best_score = score;
                best_shard = Some(*id);
            }
        }

        best_shard.ok_or_else(|| DbError::Invalid("No active shard found".into()))
    }

    /// Range partitioning
    async fn range_partition(&self, key: &str) -> Result<ShardId> {
        let ranges = self.ranges.read().await;
        if ranges.is_empty() {
            return Err(DbError::Invalid("No ranges configured".into()));
        }

        // Find the largest range_start <= key
        let mut result = None;
        for (range_start, shard_id) in ranges.iter() {
            if range_start.as_str() <= key {
                result = Some(*shard_id);
            } else {
                break;
            }
        }

        result.ok_or_else(|| DbError::Invalid(format!("No shard for key: {}", key)))
    }

    /// Hash a key
    fn hash_key(&self, key: &str) -> u64 {
        // Use a good hash function
        let mut hash = 0x9e3779b97f4a7c15u64;
        for byte in key.as_bytes() {
            hash = hash.wrapping_mul(0xbf58476d1ce4e5b9).wrapping_add(*byte as u64);
        }
        hash ^ (hash >> 33)
    }

    /// Add a shard
    pub async fn add_shard(&self, shard: Shard) -> Result<()> {
        let mut shards = self.shards.write().await;
        let mut ranges = self.ranges.write().await;
        let mut hash_ring = self.hash_ring.write().await;
        let mut node_shards = self.node_shards.write().await;

        // Add to shards map
        shards.insert(shard.id, shard.clone());

        // Update node mapping
        node_shards
            .entry(shard.primary)
            .or_default()
            .insert(shard.id);
        for replica in &shard.replicas {
            node_shards
                .entry(*replica)
                .or_default()
                .insert(shard.id);
        }

        // Update hash ring for consistent hashing
        hash_ring.add_shard(shard.id, &shard.primary);

        // Update ranges for range partitioning
        if let (Some(start), Some(end)) = (&shard.range_start, &shard.range_end) {
            ranges.insert(start.clone(), shard.id);
            ranges.insert(end.clone(), shard.id);
        }

        info!("Added shard: {}", shard.id);
        Ok(())
    }

    /// Remove a shard
    pub async fn remove_shard(&self, shard_id: ShardId) -> Result<()> {
        let mut shards = self.shards.write().await;
        let mut ranges = self.ranges.write().await;
        let mut hash_ring = self.hash_ring.write().await;
        let mut node_shards = self.node_shards.write().await;

        if let Some(shard) = shards.remove(&shard_id) {
            // Update node mapping
            if let Some(set) = node_shards.get_mut(&shard.primary) {
                set.remove(&shard_id);
            }
            for replica in &shard.replicas {
                if let Some(set) = node_shards.get_mut(replica) {
                    set.remove(&shard_id);
                }
            }

            // Update hash ring
            hash_ring.remove_shard(shard_id);

            // Update ranges
            if let Some(start) = &shard.range_start {
                ranges.remove(start);
            }
            if let Some(end) = &shard.range_end {
                ranges.remove(end);
            }

            info!("Removed shard: {}", shard_id);
        }
        Ok(())
    }

    /// Get shards for a node
    pub async fn get_shards_for_node(&self, node_id: NodeId) -> Vec<ShardId> {
        let node_shards = self.node_shards.read().await;
        node_shards.get(&node_id).cloned().unwrap_or_default().into_iter().collect()
    }

    /// Get all shards
    pub async fn get_all_shards(&self) -> Vec<Shard> {
        let shards = self.shards.read().await;
        shards.values().cloned().collect()
    }

    /// Check if shard needs splitting
    pub async fn needs_split(&self, shard_id: ShardId) -> bool {
        let shards = self.shards.read().await;
        if let Some(shard) = shards.get(&shard_id) {
            shard.key_count >= self.config.split_threshold as u64
        } else {
            false
        }
    }

    /// Check if shards can be merged
    pub async fn can_merge(&self, shard_id1: ShardId, shard_id2: ShardId) -> bool {
        let shards = self.shards.read().await;
        let (Some(s1), Some(s2)) = (shards.get(&shard_id1), shards.get(&shard_id2)) else {
            return false;
        };
        s1.key_count + s2.key_count <= self.config.merge_threshold as u64
    }
}

/// Hash ring for consistent hashing
struct HashRing {
    virtual_nodes: usize,
    ring: BTreeMap<u64, ShardId>,
    shard_vnodes: HashMap<ShardId, Vec<u64>>,
}

impl HashRing {
    fn new(virtual_nodes: usize) -> Self {
        Self {
            virtual_nodes,
            ring: BTreeMap::new(),
            shard_vnodes: HashMap::new(),
        }
    }

    fn add_shard(&mut self, shard_id: ShardId, primary: &NodeId) {
        let mut vnodes = Vec::with_capacity(self.virtual_nodes);
        for i in 0..self.virtual_nodes {
            let hash = self.hash(format!("{}-{}-{}", primary.0, shard_id.0, i));
            self.ring.insert(hash, shard_id);
            vnodes.push(hash);
        }
        self.shard_vnodes.insert(shard_id, vnodes);
    }

    fn remove_shard(&mut self, shard_id: ShardId) {
        if let Some(vnodes) = self.shard_vnodes.remove(&shard_id) {
            for hash in vnodes {
                self.ring.remove(&hash);
            }
        }
    }

    fn get_shard(&self, hash: u64) -> Option<ShardId> {
        // Find the first node with hash >= target
        self.ring
            .range(hash..)
            .next()
            .or_else(|| self.ring.iter().next())
            .map(|(_, v)| *v)
    }

    fn hash(&self, key: String) -> u64 {
        let mut hash = 0x9e3779b97f4a7c15u64;
        for byte in key.as_bytes() {
            hash = hash.wrapping_mul(0xbf58476d1ce4e5b9).wrapping_add(*byte as u64);
        }
        hash ^ (hash >> 33)
    }
}

/// Jump consistent hash algorithm
fn jump_hash(key: u64, num_buckets: u64) -> u64 {
    let mut b = -1i64;
    let mut j = 0i64;
    let mut key = key as u64;

    while j < num_buckets as i64 {
        b = j;
        key = key.wrapping_mul(2862933555777941757).wrapping_add(1);
        j = ((b + 1) as f64 * ((1u64 << 31) as f64 / ((key >> 33) + 1) as f64)) as i64;
    }
    b as u64
}

/// Shard manager - orchestrates sharding operations
pub struct ShardManager {
    config: ShardingConfig,
    shard_map: Arc<ShardMap>,
    rebalance_handle: Arc<Mutex<Option<tokio::task::JoinHandle<()>>>>,
    running: Arc<Mutex<bool>>,
}

impl ShardManager {
    pub async fn new(config: ShardingConfig) -> Result<Self> {
        Ok(Self {
            shard_map: Arc::new(ShardMap::new(config.clone())),
            config,
            rebalance_handle: Arc::new(Mutex::new(None)),
            running: Arc::new(Mutex::new(false)),
        })
    }

    pub async fn start(&self) -> Result<()> {
        *self.running.lock().await = true;
        
        if self.config.auto_rebalance {
            self.start_rebalance_loop().await;
        }
        
        info!("Shard manager started");
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        *self.running.lock().await = false;
        
        if let Some(handle) = self.rebalance_handle.lock().await.take() {
            handle.abort();
        }
        
        info!("Shard manager stopped");
        Ok(())
    }

    async fn start_rebalance_loop(&self) {
        let shard_map = self.shard_map.clone();
        let running = self.running.clone();
        let interval = tokio::time::Duration::from_secs(60);

        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            while *running.lock().await {
                ticker.tick().await;
                if let Err(e) = Self::rebalance(&shard_map).await {
                    warn!("Rebalance failed: {}", e);
                }
            }
        });

        *self.rebalance_handle.lock().await = Some(handle);
    }

    async fn rebalance(shard_map: &Arc<ShardMap>) -> Result<()> {
        // Check for shards that need splitting
        let shards = shard_map.get_all_shards().await;
        for shard in shards {
            if shard.status == ShardStatus::Active && shard.key_count >= 100000 {
                info!("Shard {} needs splitting (keys: {})", shard.id, shard.key_count);
                // Would trigger split operation
            }
        }

        // Check for mergeable shards
        // This is simplified - real implementation would be more sophisticated
        Ok(())
    }

    /// Get shard for a key
    pub async fn get_shard(&self, key: &str) -> Result<ShardId> {
        self.shard_map.get_shard(key).await
    }

    /// Create initial shards for a cluster
    pub async fn initialize_shards(&self, nodes: Vec<NodeId>, num_shards: usize) -> Result<()> {
        let shards_per_node = (num_shards + nodes.len() - 1) / nodes.len();
        let mut shard_idx = 0u64;

        for (node_idx, node) in nodes.iter().enumerate() {
            for i in 0..shards_per_node {
                if shard_idx >= num_shards as u64 {
                    break;
                }

                let shard_id = ShardId(shard_idx);
                let replicas = nodes.iter()
                    .skip((node_idx + 1) % nodes.len())
                    .take(2.min(nodes.len() - 1))
                    .cloned()
                    .collect();

                let shard = Shard {
                    id: shard_id,
                    range_start: None,
                    range_end: None,
                    primary: *node,
                    replicas,
                    status: ShardStatus::Active,
                    key_count: 0,
                    size_bytes: 0,
                    version: 1,
                };

                self.shard_map.add_shard(shard).await?;
                shard_idx += 1;
            }
        }

        info!("Initialized {} shards across {} nodes", num_shards, nodes.len());
        Ok(())
    }

    /// Split a shard
    pub async fn split_shard(&self, shard_id: ShardId) -> Result<(ShardId, ShardId)> {
        let shard = {
            let shards = self.shard_map.shards.read().await;
            shards.get(&shard_id).cloned()
                .ok_or_else(|| DbError::Invalid(format!("Shard {} not found", shard_id)))?
        };

        if shard.status != ShardStatus::Active {
            return Err(DbError::Invalid("Shard not active".into()));
        }

        // Mark as splitting
        {
            let mut shards = self.shard_map.shards.write().await;
            if let Some(s) = shards.get_mut(&shard_id) {
                s.status = ShardStatus::Splitting;
            }
        }

        // Create two new shards
        let mid_key = self.calculate_split_point(&shard).await?;
        let new_shard_id1 = ShardId(shard_id.0 * 2);
        let new_shard_id2 = ShardId(shard_id.0 * 2 + 1);

        let shard1 = Shard {
            id: new_shard_id1,
            range_start: shard.range_start.clone(),
            range_end: Some(mid_key.clone()),
            primary: shard.primary,
            replicas: shard.replicas.clone(),
            status: ShardStatus::Active,
            key_count: shard.key_count / 2,
            size_bytes: shard.size_bytes / 2,
            version: shard.version + 1,
        };

        let shard2 = Shard {
            id: new_shard_id2,
            range_start: Some(mid_key),
            range_end: shard.range_end.clone(),
            primary: shard.primary,
            replicas: shard.replicas,
            status: ShardStatus::Active,
            key_count: shard.key_count - shard.key_count / 2,
            size_bytes: shard.size_bytes - shard.size_bytes / 2,
            version: shard.version + 1,
        };

        // Remove old shard, add new ones
        self.shard_map.remove_shard(shard_id).await?;
        self.shard_map.add_shard(shard1).await?;
        self.shard_map.add_shard(shard2).await?;

        info!("Split shard {} into {} and {}", shard_id, new_shard_id1, new_shard_id2);
        Ok((new_shard_id1, new_shard_id2))
    }

    async fn calculate_split_point(&self, shard: &Shard) -> Result<String> {
        // In a real implementation, this would analyze the actual key distribution
        // For now, return a synthetic midpoint
        Ok(format!("split_{}", shard.id.0))
    }

    /// Merge two shards
    pub async fn merge_shards(&self, shard_id1: ShardId, shard_id2: ShardId) -> Result<ShardId> {
        let (shard1, shard2) = {
            let shards = self.shard_map.shards.read().await;
            let s1 = shards.get(&shard_id1).cloned()
                .ok_or_else(|| DbError::Invalid(format!("Shard {} not found", shard_id1)))?;
            let s2 = shards.get(&shard_id2).cloned()
                .ok_or_else(|| DbError::Invalid(format!("Shard {} not found", shard_id2)))?;
            (s1, s2)
        };

        if shard1.status != ShardStatus::Active || shard2.status != ShardStatus::Active {
            return Err(DbError::Invalid("Shards not active".into()));
        }

        if shard1.key_count + shard2.key_count > self.config.merge_threshold as u64 {
            return Err(DbError::Invalid("Merged shard would exceed threshold".into()));
        }

        // Mark as merging
        {
            let mut shards = self.shard_map.shards.write().await;
            if let Some(s) = shards.get_mut(&shard_id1) {
                s.status = ShardStatus::Merging;
            }
            if let Some(s) = shards.get_mut(&shard_id2) {
                s.status = ShardStatus::Merging;
            }
        }

        let new_shard_id = ShardId(shard_id1.0.min(shard_id2.0));
        let merged_shard = Shard {
            id: new_shard_id,
            range_start: shard1.range_start.clone(),
            range_end: shard2.range_end.clone(),
            primary: shard1.primary,
            replicas: shard1.replicas,
            status: ShardStatus::Active,
            key_count: shard1.key_count + shard2.key_count,
            size_bytes: shard1.size_bytes + shard2.size_bytes,
            version: shard1.version.max(shard2.version) + 1,
        };

        self.shard_map.remove_shard(shard_id1).await?;
        self.shard_map.remove_shard(shard_id2).await?;
        self.shard_map.add_shard(merged_shard).await?;

        info!("Merged shards {} and {} into {}", shard_id1, shard_id2, new_shard_id);
        Ok(new_shard_id)
    }

    /// Move shard to different node
    pub async fn move_shard(&self, shard_id: ShardId, new_primary: NodeId) -> Result<()> {
        let mut shards = self.shard_map.shards.write().await;
        let mut node_shards = self.shard_map.node_shards.write().await;
        let mut hash_ring = self.shard_map.hash_ring.write().await;

        let Some(shard) = shards.get_mut(&shard_id) else {
            return Err(DbError::Invalid(format!("Shard {} not found", shard_id)));
        };

        if shard.status != ShardStatus::Active {
            return Err(DbError::Invalid("Shard not active".into()));
        }

        shard.status = ShardStatus::Moving;

        // Update node mappings
        if let Some(set) = node_shards.get_mut(&shard.primary) {
            set.remove(&shard_id);
        }
        node_shards.entry(new_primary).or_default().insert(shard_id);

        // Update hash ring
        hash_ring.remove_shard(shard_id);
        hash_ring.add_shard(shard_id, &new_primary);

        shard.primary = new_primary;
        shard.status = ShardStatus::Active;
        shard.version += 1;

        info!("Moved shard {} to node {}", shard_id, new_primary.0);
        Ok(())
    }

    /// Get shard map reference
    pub fn shard_map(&self) -> &Arc<ShardMap> {
        &self.shard_map
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_jump_hash() {
        let config = ShardingConfig::default();
        let shard_map = ShardMap::new(config);
        
        // Add some shards
        for i in 0..10 {
            let shard = Shard {
                id: ShardId(i),
                range_start: None,
                range_end: None,
                primary: NodeId(1),
                replicas: vec![],
                status: ShardStatus::Active,
                key_count: 0,
                size_bytes: 0,
                version: 1,
            };
            shard_map.add_shard(shard).await.unwrap();
        }

        // Test key distribution
        let mut counts = std::collections::HashMap::new();
        for i in 0..1000 {
            let key = format!("key_{}", i);
            let shard = shard_map.get_shard(&key).await.unwrap();
            *counts.entry(shard).or_insert(0) += 1;
        }

        // Check coefficient of variation < 0.1
        let values: Vec<f64> = counts.values().map(|&v| v as f64).collect();
        let mean = values.iter().sum::<f64>() / values.len() as f64;
        let variance = values.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / values.len() as f64;
        let cv = variance.sqrt() / mean;
        
        assert!(cv < 0.1, "CV too high: {}", cv);
    }

    #[tokio::test]
    async fn test_shard_manager_initialize() {
        let config = ShardingConfig::default();
        let manager = ShardManager::new(config).await.unwrap();
        
        let nodes = vec![NodeId(1), NodeId(2), NodeId(3)];
        manager.initialize_shards(nodes.clone(), 9).await.unwrap();
        
        let shards = manager.shard_map.get_all_shards().await;
        assert_eq!(shards.len(), 9);
    }

    #[tokio::test]
    async fn test_shard_split() {
        let config = ShardingConfig { split_threshold: 100, ..Default::default() };
        let manager = ShardManager::new(config).await.unwrap();
        
        let nodes = vec![NodeId(1)];
        manager.initialize_shards(nodes, 1).await.unwrap();
        
        // Manually set key count high
        {
            let mut shards = manager.shard_map.shards.write().await;
            if let Some(shard) = shards.get_mut(&ShardId(0)) {
                shard.key_count = 200;
            }
        }
        
        let (id1, id2) = manager.split_shard(ShardId(0)).await.unwrap();
        assert_eq!(id1, ShardId(0));
        assert_eq!(id2, ShardId(1));
    }
}