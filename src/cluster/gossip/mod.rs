//! Gossip Protocol Module
//!
//! Provides cluster membership management, failure detection,
//! and metadata dissemination via gossip protocol.

use crate::{DbError, Result};
use crate::cluster::raft::NodeId;
use crate::cluster::{NodeInfo, NodeRole, NodeStatus};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{Mutex, RwLock, mpsc};
use tracing::{debug, info, warn};

/// Gossip message types
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GossipMessage {
    /// Full state sync
    Sync { 
        sender: NodeId,
        membership: Vec<GossipNodeState>,
        timestamp: u64,
    },
    /// Incremental update
    Update {
        sender: NodeId,
        changes: Vec<GossipNodeChange>,
        timestamp: u64,
    },
    /// Ping for failure detection
    Ping { sender: NodeId, target: NodeId, sequence: u64 },
    /// Pong response
    Pong { sender: NodeId, target: NodeId, sequence: u64 },
    /// Notification of node status change
    Notification { 
        node_id: NodeId, 
        status: NodeStatus,
        timestamp: u64,
    },
}

/// Node state in gossip
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GossipNodeState {
    pub node: NodeInfo,
    pub incarnation: u64, // Monotonically increasing version
    pub last_update: u64,
}

/// Node change for incremental updates
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GossipNodeChange {
    pub node_id: NodeId,
    pub change_type: GossipChangeType,
    pub node: Option<NodeInfo>,
    pub incarnation: u64,
    pub timestamp: u64,
}

/// Change type
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum GossipChangeType {
    /// Node added/updated
    Upsert,
    /// Node removed
    Remove,
    /// Status change
    StatusChange,
}

/// Gossip protocol configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GossipConfig {
    /// Gossip interval (ms)
    pub interval_ms: u64,
    /// Fanout - number of nodes to gossip to
    pub fanout: usize,
    /// Max message size
    pub max_message_size: usize,
    /// Suspicion timeout multiplier
    pub suspicion_timeout_multiplier: f64,
    /// Probe interval (ms)
    pub probe_interval_ms: u64,
    /// Probe timeout (ms)
    pub probe_timeout_ms: u64,
    /// Max suspicion time before marking down (ms)
    pub max_suspicion_ms: u64,
}

impl Default for GossipConfig {
    fn default() -> Self {
        Self {
            interval_ms: 1000,
            fanout: 3,
            max_message_size: 64 * 1024,
            suspicion_timeout_multiplier: 2.0,
            probe_interval_ms: 500,
            probe_timeout_ms: 2000,
            max_suspicion_ms: 10000,
        }
    }
}

/// Gossip node state with failure detection
#[derive(Debug, Clone)]
struct GossipNode {
    info: NodeInfo,
    incarnation: u64,
    last_update: u64,
    last_probe: Option<Instant>,
    probe_sequence: u64,
    suspicion_start: Option<Instant>,
    is_seed: bool,
}

/// Gossip manager
pub struct GossipManager {
    config: GossipConfig,
    node_id: NodeId,
    nodes: Arc<DashMap<NodeId, GossipNode>>,
    seeds: Arc<RwLock<HashSet<NodeId>>>,
    message_sender: mpsc::UnboundedSender<(NodeId, GossipMessage)>,
    message_receiver: Arc<Mutex<mpsc::UnboundedReceiver<(NodeId, GossipMessage)>>>,
    membership_sender: mpsc::UnboundedSender<MembershipEvent>,
    membership_receiver: Arc<Mutex<mpsc::UnboundedReceiver<MembershipEvent>>>,
    running: Arc<Mutex<bool>>,
}

/// Membership change events
#[derive(Debug, Clone)]
pub enum MembershipEvent {
    NodeJoined(NodeInfo),
    NodeLeft(NodeId),
    NodeStatusChanged(NodeId, NodeStatus),
    NodeUpdated(NodeInfo),
}

impl GossipManager {
    pub fn new(node_id: NodeId, config: GossipConfig) -> (Self, mpsc::UnboundedReceiver<MembershipEvent>) {
        let (msg_tx, msg_rx) = mpsc::unbounded_channel();
        let (mem_tx, mem_rx) = mpsc::unbounded_channel();
        
        let manager = Self {
            config,
            node_id,
            nodes: Arc::new(DashMap::new()),
            seeds: Arc::new(RwLock::new(HashSet::new())),
            message_sender: msg_tx,
            message_receiver: Arc::new(Mutex::new(msg_rx)),
            membership_sender: mem_tx,
            membership_receiver: Arc::new(Mutex::new(mem_rx)),
            running: Arc::new(Mutex::new(false)),
        };
        
        (manager, mem_rx)
    }

    pub async fn start(&self) -> Result<()> {
        *self.running.lock().await = true;
        
        // Add self to cluster
        self.add_local_node().await;
        
        // Start gossip loop
        self.start_gossip_loop().await;
        
        // Start failure detection loop
        self.start_failure_detection().await;
        
        // Start message processor
        self.start_message_processor().await;
        
        info!("Gossip manager started for node {}", self.node_id.0);
        Ok(())
    }

    pub async fn stop(&self) -> Result<()> {
        *self.running.lock().await = false;
        
        // Mark self as leaving
        self.set_status(NodeStatus::Leaving).await;
        
        info!("Gossip manager stopped");
        Ok(())
    }

    async fn add_local_node(&self) {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        let node = GossipNode {
            info: NodeInfo {
                id: self.node_id.to_string(),
                address: format!("127.0.0.1:{}", 8000 + (self.node_id.0 % 1000) as u16),
                data_center: "dc1".to_string(),
                role: NodeRole::Voter,
                status: NodeStatus::Healthy,
                last_heartbeat: now,
                metadata: HashMap::new(),
            },
            incarnation: 1,
            last_update: now,
            last_probe: None,
            probe_sequence: 0,
            suspicion_start: None,
            is_seed: true,
        };
        self.nodes.insert(self.node_id, node);
    }

    async fn start_gossip_loop(&self) {
        let nodes = self.nodes.clone();
        let seeds = self.seeds.clone();
        let sender = self.message_sender.clone();
        let running = self.running.clone();
        let config = self.config.clone();
        let node_id = self.node_id;

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(config.interval_ms));
            while *running.lock().await {
                interval.tick().await;
                if let Err(e) = Self::gossip_round(&nodes, &seeds, &sender, node_id, &config).await {
                    warn!("Gossip round failed: {}", e);
                }
            }
        });
    }

    async fn gossip_round(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        seeds: &Arc<RwLock<HashSet<NodeId>>>,
        sender: &mpsc::UnboundedSender<(NodeId, GossipMessage)>,
        node_id: NodeId,
        config: &GossipConfig,
    ) -> Result<()> {
        // Select fanout targets
        let targets = Self::select_gossip_targets(nodes, seeds, node_id, config.fanout).await;
        
        if targets.is_empty() {
            return Ok(());
        }

        // Prepare gossip message
        let membership: Vec<GossipNodeState> = nodes.iter()
            .map(|entry| {
                let n = entry.value();
                GossipNodeState {
                    node: n.info.clone(),
                    incarnation: n.incarnation,
                    last_update: n.last_update,
                }
            })
            .collect();

        let timestamp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        let msg = GossipMessage::Sync {
            sender: node_id,
            membership,
            timestamp,
        };

        // Send to all targets
        for target in targets {
            if let Err(e) = sender.send((target, msg.clone())) {
                debug!("Failed to send gossip to {}: {}", target.0, e);
            }
        }

        Ok(())
    }

    async fn select_gossip_targets(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        seeds: &Arc<RwLock<HashSet<NodeId>>>,
        node_id: NodeId,
        fanout: usize,
    ) -> Vec<NodeId> {
        let mut candidates: Vec<NodeId> = nodes.iter()
            .filter(|e| e.key() != &node_id && e.value().info.status == NodeStatus::Healthy)
            .map(|e| *e.key())
            .collect();

        // Add seeds
        let seed_set = seeds.read().await;
        candidates.extend(seed_set.iter().copied());

        // Shuffle and take fanout
        use rand::seq::SliceRandom;
        let mut rng = rand::rng();
        candidates.shuffle(&mut rng);
        candidates.truncate(fanout);
        candidates
    }

    async fn start_failure_detection(&self) {
        let nodes = self.nodes.clone();
        let sender = self.message_sender.clone();
        let membership_sender = self.membership_sender.clone();
        let running = self.running.clone();
        let config = self.config.clone();
        let node_id = self.node_id;

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(config.probe_interval_ms));
            while *running.lock().await {
                interval.tick().await;
                if let Err(e) = Self::failure_detection_round(
                    &nodes, &sender, &membership_sender, node_id, &config
                ).await {
                    warn!("Failure detection failed: {}", e);
                }
            }
        });
    }

    async fn failure_detection_round(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        sender: &mpsc::UnboundedSender<(NodeId, GossipMessage)>,
        membership_sender: &mpsc::UnboundedSender<MembershipEvent>,
        node_id: NodeId,
        config: &GossipConfig,
    ) -> Result<()> {
        let now = Instant::now();
        let mut to_probe = Vec::new();
        let mut to_mark_down = Vec::new();

        // Check nodes for probing
        for entry in nodes.iter() {
            let n = entry.value();
            if n.info.status != NodeStatus::Healthy && n.info.status != NodeStatus::Suspect {
                continue;
            }
            if n.info.id == node_id.to_string() {
                continue;
            }

            let should_probe = n.last_probe.map_or(true, |last| {
                last.elapsed() >= Duration::from_millis(config.probe_interval_ms)
            });

            if should_probe {
                // Check if suspicion timeout exceeded
                if let Some(suspicion_start) = n.suspicion_start {
                    if suspicion_start.elapsed() >= Duration::from_millis(config.max_suspicion_ms) {
                        to_mark_down.push(*entry.key());
                        continue;
                    }
                }
                to_probe.push((*entry.key(), n.probe_sequence + 1));
            }
        }

        // Send probes
        for (target, sequence) in to_probe {
            if let Some(mut entry) = nodes.get_mut(&target) {
                entry.last_probe = Some(now);
                entry.probe_sequence = sequence;
                
                let msg = GossipMessage::Ping {
                    sender: node_id,
                    target,
                    sequence,
                };
                let _ = sender.send((target, msg));
            }
        }

        // Mark down
        for target in to_mark_down {
            if let Some(mut entry) = nodes.get_mut(&target) {
                entry.info.status = NodeStatus::Down;
                entry.info.last_heartbeat = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
                
                let event = MembershipEvent::NodeStatusChanged(target, NodeStatus::Down);
                let _ = membership_sender.send(event);
                
                warn!("Node {} marked down", target.0);
            }
        }

        Ok(())
    }

    async fn start_message_processor(&self) {
        let nodes = self.nodes.clone();
        let membership_sender = self.membership_sender.clone();
        let running = self.running.clone();
        let mut receiver = self.message_receiver.lock().await;
        let config = self.config.clone();
        let node_id = self.node_id;

        tokio::spawn(async move {
            while *running.lock().await {
                if let Some((from, msg)) = receiver.recv().await {
                    if let Err(e) = Self::process_message(
                        &nodes, &membership_sender, node_id, &config, from, msg
                    ).await {
                        warn!("Failed to process gossip message: {}", e);
                    }
                }
            }
        });
    }

    async fn process_message(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        membership_sender: &mpsc::UnboundedSender<MembershipEvent>,
        node_id: NodeId,
        config: &GossipConfig,
        from: NodeId,
        msg: GossipMessage,
    ) -> Result<()> {
        match msg {
            GossipMessage::Sync { sender, membership, timestamp } => {
                Self::handle_sync(nodes, membership_sender, sender, membership, timestamp).await?;
            }
            GossipMessage::Update { sender, changes, timestamp } => {
                Self::handle_update(nodes, membership_sender, sender, changes, timestamp).await?;
            }
            GossipMessage::Ping { sender, target, sequence } => {
                Self::handle_ping(nodes, sender, target, sequence).await?;
            }
            GossipMessage::Pong { sender, target, sequence } => {
                Self::handle_pong(nodes, sender, target, sequence).await?;
            }
            GossipMessage::Notification { node_id, status, timestamp } => {
                Self::handle_notification(nodes, membership_sender, node_id, status, timestamp).await?;
            }
        }
        Ok(())
    }

    async fn handle_sync(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        membership_sender: &mpsc::UnboundedSender<MembershipEvent>,
        sender: NodeId,
        membership: Vec<GossipNodeState>,
        timestamp: u64,
    ) -> Result<()> {
        // Update sender's status
        if let Some(mut entry) = nodes.get_mut(&sender) {
            entry.info.status = NodeStatus::Healthy;
            entry.info.last_heartbeat = timestamp;
            entry.suspicion_start = None;
            entry.last_probe = None;
        }

        // Merge membership
        for state in membership {
            let target_id = NodeId(state.node.id.parse().unwrap_or(0));
            if target_id == NodeId(0) {
                continue;
            }

            let is_new = !nodes.contains_key(&target_id);
            let mut should_update = false;

            if let Some(mut entry) = nodes.get_mut(&target_id) {
                // Update if newer incarnation
                if state.incarnation > entry.incarnation || 
                   (state.incarnation == entry.incarnation && state.last_update > entry.last_update) {
                    let old_status = entry.info.status;
                    entry.info = state.node.clone();
                    entry.incarnation = state.incarnation;
                    entry.last_update = state.last_update;
                    entry.suspicion_start = None;
                    should_update = true;

                    if old_status != entry.info.status {
                        let _ = membership_sender.send(MembershipEvent::NodeStatusChanged(
                            target_id, entry.info.status
                        ));
                    }
                }
            } else if is_new {
                // New node
                let node = GossipNode {
                    info: state.node.clone(),
                    incarnation: state.incarnation,
                    last_update: state.last_update,
                    last_probe: None,
                    probe_sequence: 0,
                    suspicion_start: None,
                    is_seed: false,
                };
                nodes.insert(target_id, node);
                let _ = membership_sender.send(MembershipEvent::NodeJoined(state.node));
            }

            if should_update {
                let _ = membership_sender.send(MembershipEvent::NodeUpdated(state.node));
            }
        }

        Ok(())
    }

    async fn handle_update(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        membership_sender: &mpsc::UnboundedSender<MembershipEvent>,
        sender: NodeId,
        changes: Vec<GossipNodeChange>,
        timestamp: u64,
    ) -> Result<()> {
        for change in changes {
            match change.change_type {
                GossipChangeType::Upsert => {
                    if let Some(node_info) = change.node {
                        let target_id = NodeId(node_info.id.parse().unwrap_or(0));
                        if target_id == NodeId(0) { continue; }

                        let is_new = !nodes.contains_key(&target_id);
                        if let Some(mut entry) = nodes.get_mut(&target_id) {
                            if change.incarnation >= entry.incarnation {
                                let old_status = entry.info.status;
                                entry.info = node_info.clone();
                                entry.incarnation = change.incarnation;
                                entry.last_update = change.timestamp;
                                entry.suspicion_start = None;
                                
                                if old_status != entry.info.status {
                                    let _ = membership_sender.send(MembershipEvent::NodeStatusChanged(
                                        target_id, entry.info.status
                                    ));
                                }
                                let _ = membership_sender.send(MembershipEvent::NodeUpdated(node_info));
                            }
                        } else if is_new {
                            let node = GossipNode {
                                info: node_info.clone(),
                                incarnation: change.incarnation,
                                last_update: change.timestamp,
                                last_probe: None,
                                probe_sequence: 0,
                                suspicion_start: None,
                                is_seed: false,
                            };
                            nodes.insert(target_id, node);
                            let _ = membership_sender.send(MembershipEvent::NodeJoined(node_info));
                        }
                    }
                }
                GossipChangeType::Remove => {
                    if nodes.remove(&change.node_id).is_some() {
                        let _ = membership_sender.send(MembershipEvent::NodeLeft(change.node_id));
                    }
                }
                GossipChangeType::StatusChange => {
                    if let Some(mut entry) = nodes.get_mut(&change.node_id) {
                        let old_status = entry.info.status;
                        entry.info.status = change.node.as_ref().map(|n| n.status).unwrap_or(NodeStatus::Down);
                        entry.incarnation = change.incarnation;
                        entry.last_update = change.timestamp;
                        
                        if old_status != entry.info.status {
                            let _ = membership_sender.send(MembershipEvent::NodeStatusChanged(
                                change.node_id, entry.info.status
                            ));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    async fn handle_ping(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        sender: NodeId,
        target: NodeId,
        sequence: u64,
    ) -> Result<()> {
        // Respond with pong
        // In real implementation, would send via network
        // For now, just update sender's status
        if let Some(mut entry) = nodes.get_mut(&sender) {
            entry.info.status = NodeStatus::Healthy;
            entry.info.last_heartbeat = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
            entry.suspicion_start = None;
        }
        Ok(())
    }

    async fn handle_pong(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        sender: NodeId,
        target: NodeId,
        sequence: u64,
    ) -> Result<()> {
        // Update sender's status
        if let Some(mut entry) = nodes.get_mut(&sender) {
            entry.info.status = NodeStatus::Healthy;
            entry.info.last_heartbeat = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
            entry.suspicion_start = None;
            entry.last_probe = None;
        }
        Ok(())
    }

    async fn handle_notification(
        nodes: &Arc<DashMap<NodeId, GossipNode>>,
        membership_sender: &mpsc::UnboundedSender<MembershipEvent>,
        node_id: NodeId,
        status: NodeStatus,
        timestamp: u64,
    ) -> Result<()> {
        if let Some(mut entry) = nodes.get_mut(&node_id) {
            let old_status = entry.info.status;
            entry.info.status = status;
            entry.info.last_heartbeat = timestamp;
            entry.incarnation += 1;
            
            if old_status != status {
                let _ = membership_sender.send(MembershipEvent::NodeStatusChanged(node_id, status));
            }
        }
        Ok(())
    }

    /// Add a seed node
    pub async fn add_seed(&self, node_id: NodeId) {
        self.seeds.write().await.insert(node_id);
    }

    /// Remove a seed node
    pub async fn remove_seed(&self, node_id: NodeId) {
        self.seeds.write().await.remove(&node_id);
    }

    /// Add a node to the cluster
    pub async fn add_node(&self, info: NodeInfo) -> Result<()> {
        let node_id = NodeId(info.id.parse().unwrap_or(0));
        if node_id == NodeId(0) {
            return Err(DbError::Invalid("Invalid node ID".into()));
        }

        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
        let node = GossipNode {
            info: info.clone(),
            incarnation: 1,
            last_update: now,
            last_probe: None,
            probe_sequence: 0,
            suspicion_start: None,
            is_seed: false,
        };
        self.nodes.insert(node_id, node);
        
        let _ = self.membership_sender.send(MembershipEvent::NodeJoined(info));
        Ok(())
    }

    /// Remove a node from the cluster
    pub async fn remove_node(&self, node_id: NodeId) -> Result<()> {
        if self.nodes.remove(&node_id).is_some() {
            let _ = self.membership_sender.send(MembershipEvent::NodeLeft(node_id));
        }
        Ok(())
    }

    /// Update local node status
    pub async fn set_status(&self, status: NodeStatus) {
        if let Some(mut entry) = self.nodes.get_mut(&self.node_id) {
            entry.info.status = status;
            entry.incarnation += 1;
            entry.last_update = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64;
            
            let _ = self.membership_sender.send(MembershipEvent::NodeStatusChanged(
                self.node_id, status
            ));
        }
    }

    /// Get current membership
    pub async fn get_membership(&self) -> Vec<NodeInfo> {
        self.nodes.iter()
            .map(|e| e.value().info.clone())
            .collect()
    }

    /// Get node info
    pub async fn get_node(&self, node_id: NodeId) -> Option<NodeInfo> {
        self.nodes.get(&node_id).map(|e| e.value().info.clone())
    }

    /// Get cluster size
    pub async fn cluster_size(&self) -> usize {
        self.nodes.len()
    }

    /// Get healthy nodes
    pub async fn healthy_nodes(&self) -> Vec<NodeId> {
        self.nodes.iter()
            .filter(|e| e.value().info.status == NodeStatus::Healthy)
            .map(|e| *e.key())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_gossip_manager() {
        let node_id = NodeId(1);
        let config = GossipConfig::default();
        let (manager, mut events) = GossipManager::new(node_id, config);
        
        manager.start().await.unwrap();
        
        // Wait a bit for startup
        tokio::time::sleep(Duration::from_millis(100)).await;
        
        let membership = manager.get_membership().await;
        assert_eq!(membership.len(), 1);
        assert_eq!(membership[0].id, "1");
        
        manager.stop().await.unwrap();
    }

    #[tokio::test]
    async fn test_node_lifecycle() {
        let node_id = NodeId(1);
        let config = GossipConfig::default();
        let (manager, mut events) = GossipManager::new(node_id, config);
        
        manager.start().await.unwrap();
        
        // Add another node
        let node2 = NodeInfo {
            id: "2".to_string(),
            address: "127.0.0.1:8002".to_string(),
            data_center: "dc1".to_string(),
            role: NodeRole::Voter,
            status: NodeStatus::Healthy,
            last_heartbeat: 0,
            metadata: HashMap::new(),
        };
        manager.add_node(node2).await.unwrap();
        
        let membership = manager.get_membership().await;
        assert_eq!(membership.len(), 2);
        
        // Remove node
        manager.remove_node(NodeId(2)).await.unwrap();
        
        let membership = manager.get_membership().await;
        assert_eq!(membership.len(), 1);
        
        manager.stop().await.unwrap();
    }
}