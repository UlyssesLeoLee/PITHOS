//! P5.8: Rolling upgrade coordinator (DSD-008, docs/23).
//!
//! Upgrades cluster nodes one at a time while preserving quorum. The operator
//! drives each node through three primitive operations:
//!
//!   drain   - remove the node from the cluster (stop leading / accepting writes)
//!   upgrade - switch the node to the target version
//!   rejoin  - re-add the node and verify health
//!
//! Quorum rule: a node may only be drained while a majority of the cluster
//! remains available, so the cluster never loses its majority during an
//! upgrade. A node already upgraded to a compatible version still counts
//! toward quorum. All sub-systems run in-memory and expose plain-method
//! handlers, so the coordinator can be unit-tested without a network
//! transport.
//!
//! Mixed-version coexistence is governed by the catalog compatibility matrix
//! (`catalog.rs`): during the transition old nodes are read-only against the
//! new baseline and upgraded nodes dual-write (`features.rs`) until traffic
//! is promoted. Traffic is routed by a multi-generation registry
//! (`registry.rs`) under one of three strategies:
//! - `Rolling`: traffic switches to the new generation once every node
//!   completed drain -> upgrade -> rejoin.
//! - `BlueGreen`: both generations run side by side; the operator switches
//!   all traffic instantly and can roll back instantly.
//! - `Canary`: a small percentage (default 5%) routes to the new generation;
//!   it auto-promotes when the upgrade completes healthy and auto-rolls back
//!   when the new generation's error rate spikes.

use crate::catalog::{self, Catalog, Compatibility};
use crate::cluster::{ClusterConfig, ClusterManager, Node, NodeId};
use crate::features::{FeatureFlagStore, Phase};
use crate::health::{readyz, Readiness};
use crate::registry::GenerationRegistry;
use crate::{DbError, Result};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::RwLock;
use std::time::Duration;

/// Default canary traffic percentage.
pub const DEFAULT_CANARY_PERCENT: u32 = 5;
/// Error rate above which a canary is automatically rolled back.
pub const DEFAULT_ERROR_THRESHOLD: f64 = 0.05;
/// Minimum samples before the error-rate gate may trigger a rollback.
pub const MIN_ROLLBACK_SAMPLES: u64 = 20;
/// Maximum time a graceful drain waits for in-flight requests.
pub const MAX_DRAIN_WAIT: Duration = Duration::from_secs(30);
/// Feature flag gating the new format during the transition.
pub const NEW_FORMAT_FLAG: &str = "new_format";

/// How traffic moves between the old and new generations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpgradeStrategy {
    Rolling,
    BlueGreen,
    Canary,
}

/// Semantic version used for upgrade compatibility.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    pub major: u16,
    pub minor: u16,
    pub patch: u16,
}

impl Version {
    /// The current in-tree protocol version (model::PROTOCOL_VERSION == 1).
    pub fn protocol() -> Self {
        Self {
            major: 1,
            minor: 0,
            patch: 0,
        }
    }

    /// Compatible if the major version matches (minor/patch are additive).
    pub fn is_compatible(self, other: Self) -> bool {
        self.major == other.major
    }
}

impl std::fmt::Display for Version {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

/// Per-node upgrade state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeState {
    /// Not yet touched by the upgrade.
    Pending,
    /// Removed from the cluster; no longer leading or accepting writes.
    Draining,
    /// Binary swapped to the target version, not yet re-added.
    Upgraded,
    /// Re-added to the cluster and healthy.
    Complete,
    /// Upgrade failed; node is excluded from further steps.
    Failed,
}

/// The result of stepping a single node through drain -> upgrade -> rejoin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepOutcome {
    /// The node completed all three phases and is healthy on the target.
    NodeComplete(NodeId),
    /// The node could not be stepped because a precondition failed.
    Blocked { node: NodeId, reason: String },
}

/// Aggregate upgrade status.
#[derive(Debug, Clone)]
pub struct UpgradeStatus {
    pub target: Version,
    pub current: Version,
    pub total: usize,
    pub complete: usize,
    pub failed: usize,
    pub pending: usize,
    pub in_flight: Option<NodeId>,
}

impl UpgradeStatus {
    pub fn is_complete(&self) -> bool {
        self.complete == self.total
    }
}

/// The upgrade order that preserves quorum.
pub struct UpgradePlan {
    /// Nodes in the order they should be upgraded.
    pub order: Vec<NodeId>,
    /// The target version.
    pub target: Version,
}

/// Per-node record tracked by the coordinator.
struct NodeRecord {
    node: Node,
    version: Version,
    state: NodeState,
}

/// Coordinates a rolling upgrade across cluster nodes.
pub struct RollingUpgrade {
    cluster: RwLock<ClusterManager>,
    target: Version,
    current: Version,
    nodes: RwLock<HashMap<NodeId, NodeRecord>>,
    strategy: UpgradeStrategy,
    /// Catalog tracking every node's version and compatibility status.
    pub catalog: Catalog,
    /// Feature flags gating the new format during the transition.
    pub features: FeatureFlagStore,
    /// Multi-generation traffic router (blue/green + canary weights).
    pub traffic: GenerationRegistry,
    old_gen: u64,
    new_gen: u64,
    error_threshold: f64,
    rolled_back: AtomicBool,
}

impl RollingUpgrade {
    /// Start a rolling upgrade for `config`'s nodes, moving them from the
    /// current protocol version to `target`. All nodes begin in `Pending` and
    /// are already members of the internal cluster. Traffic strategy: Rolling.
    pub fn new(config: ClusterConfig, target: Version) -> Result<Self> {
        Self::with_strategy(config, target, UpgradeStrategy::Rolling)
    }

    /// Start an upgrade with an explicit traffic strategy.
    pub fn with_strategy(
        config: ClusterConfig,
        target: Version,
        strategy: UpgradeStrategy,
    ) -> Result<Self> {
        if !target.is_compatible(Version::protocol()) {
            return Err(DbError::Invalid(format!(
                "target version {target} is not compatible with current {}",
                Version::protocol()
            )));
        }
        if !catalog::is_stepwise_upgrade(Version::protocol(), target) {
            return Err(DbError::Invalid(format!(
                "target version {target} must be a stepwise upgrade from {} \
                 (same major, at most one minor step)",
                Version::protocol()
            )));
        }
        let cluster = ClusterManager::new(config.clone())?;
        let catalog = Catalog::new(1);
        let nodes: HashMap<NodeId, NodeRecord> = config
            .nodes
            .iter()
            .map(|n| {
                catalog
                    .record_node(n.id.clone(), Version::protocol())
                    .expect("catalog lock");
                (
                    n.id.clone(),
                    NodeRecord {
                        node: n.clone(),
                        version: Version::protocol(),
                        state: NodeState::Pending,
                    },
                )
            })
            .collect();
        let features = FeatureFlagStore::new();
        features.register(NEW_FORMAT_FLAG)?;
        let traffic = GenerationRegistry::new();
        let (old_weight, new_weight) = match strategy {
            UpgradeStrategy::Canary => (100 - DEFAULT_CANARY_PERCENT, DEFAULT_CANARY_PERCENT),
            _ => (100, 0),
        };
        let old_gen = traffic.register_generation(Version::protocol(), old_weight)?;
        let new_gen = traffic.register_generation(target, new_weight)?;
        Ok(Self {
            cluster: RwLock::new(cluster),
            target,
            current: Version::protocol(),
            nodes: RwLock::new(nodes),
            strategy,
            catalog,
            features,
            traffic,
            old_gen,
            new_gen,
            error_threshold: DEFAULT_ERROR_THRESHOLD,
            rolled_back: AtomicBool::new(false),
        })
    }

    pub fn strategy(&self) -> UpgradeStrategy {
        self.strategy
    }

    pub fn old_generation(&self) -> u64 {
        self.old_gen
    }

    pub fn new_generation(&self) -> u64 {
        self.new_gen
    }

    pub fn rolled_back(&self) -> bool {
        self.rolled_back.load(Ordering::SeqCst)
    }

    /// Majority of the registered cluster.
    pub fn majority(&self, total: usize) -> usize {
        total / 2 + 1
    }

    /// The upgrade order that preserves quorum: nodes are listed deterministically
    /// and the quorum guard in `step` ensures a majority stays available.
    pub fn plan(&self) -> Result<UpgradePlan> {
        let nodes = self
            .nodes
            .read()
            .map_err(|_| DbError::Plugin("rolling upgrade node lock poisoned".into()))?;
        let mut order: Vec<NodeId> = nodes.keys().cloned().collect();
        order.sort();
        Ok(UpgradePlan {
            order,
            target: self.target,
        })
    }

    /// Current per-node state, if the node is registered.
    pub fn node_state(&self, id: &NodeId) -> Option<NodeState> {
        self.nodes
            .read()
            .ok()
            .and_then(|n| n.get(id).map(|r| r.state))
    }

    /// Drain a node: remove it from the cluster so it stops leading / accepting writes.
    /// Precondition: the node is Pending, and draining it keeps a majority available.
    pub fn drain(&self, id: &NodeId) -> Result<()> {
        let total = {
            let nodes = self
                .nodes
                .read()
                .map_err(|_| DbError::Plugin("rolling upgrade node lock poisoned".into()))?;
            nodes.len()
        };
        let majority = self.majority(total);
        if total - 1 < majority {
            return Err(DbError::Busy(format!(
                "refusing to drain {id}: cluster of {total} needs {majority} for quorum, \
                 only {} would remain",
                total - 1
            )));
        }
        let mut nodes = self
            .nodes
            .write()
            .map_err(|_| DbError::Plugin("rolling upgrade node lock poisoned".into()))?;
        let record = nodes
            .get_mut(id)
            .ok_or_else(|| DbError::Invalid(format!("node {id} is not registered for upgrade")))?;
        if record.state != NodeState::Pending {
            return Err(DbError::Invalid(format!(
                "node {id} is not Pending (state={:?})",
                record.state
            )));
        }
        self.cluster
            .write()
            .map_err(|_| DbError::Plugin("cluster lock poisoned".into()))?
            .remove_node(id)?;
        record.state = NodeState::Draining;
        Ok(())
    }

    /// Switch the node to the target version.
    /// Precondition: the node is Draining.
    pub fn upgrade(&self, id: &NodeId) -> Result<()> {
        let mut nodes = self
            .nodes
            .write()
            .map_err(|_| DbError::Plugin("rolling upgrade node lock poisoned".into()))?;
        let record = nodes
            .get_mut(id)
            .ok_or_else(|| DbError::Invalid(format!("node {id} is not registered for upgrade")))?;
        if record.state != NodeState::Draining {
            return Err(DbError::Invalid(format!(
                "node {id} is not Draining (state={:?})",
                record.state
            )));
        }
        record.version = self.target;
        record.state = NodeState::Upgraded;
        self.catalog.record_node(id.clone(), self.target)?;
        Ok(())
    }

    /// Re-add the node to the cluster and verify health.
    /// Precondition: the node is Upgraded, and the mixed-version cluster stays
    /// compatible (no Incompatible members against the current baseline).
    pub fn rejoin(&self, id: &NodeId) -> Result<()> {
        let (node, is_upgraded) = {
            let nodes = self
                .nodes
                .read()
                .map_err(|_| DbError::Plugin("rolling upgrade node lock poisoned".into()))?;
            let record = nodes.get(id).ok_or_else(|| {
                DbError::Invalid(format!("node {id} is not registered for upgrade"))
            })?;
            (record.node.clone(), record.state == NodeState::Upgraded)
        };
        if !is_upgraded {
            return Err(DbError::Invalid(format!(
                "node {id} is not Upgraded, cannot rejoin"
            )));
        }
        if !self.catalog.mixed_version_ok(self.current) {
            return Err(DbError::Incompatible(format!(
                "node {id} cannot rejoin: mixed-version cluster is incompatible"
            )));
        }
        self.cluster
            .write()
            .map_err(|_| DbError::Plugin("cluster lock poisoned".into()))?
            .add_node(node)?;
        self.cluster
            .read()
            .map_err(|_| DbError::Plugin("cluster lock poisoned".into()))?
            .health()?;
        let mut nodes = self
            .nodes
            .write()
            .map_err(|_| DbError::Plugin("rolling upgrade node lock poisoned".into()))?;
        let record = nodes
            .get_mut(id)
            .ok_or_else(|| DbError::Invalid(format!("node {id} is not registered for upgrade")))?;
        record.state = NodeState::Complete;
        Ok(())
    }

    /// Step a single node through drain -> upgrade -> rejoin.
    /// Returns Blocked if quorum would be violated or the node isn't Pending.
    pub fn step(&self, id: &NodeId) -> Result<StepOutcome> {
        // Re-check quorum and preconditions before committing to the node.
        {
            let nodes = self
                .nodes
                .read()
                .map_err(|_| DbError::Plugin("rolling upgrade node lock poisoned".into()))?;
            let total = nodes.len();
            let record = match nodes.get(id) {
                Some(r) => r,
                None => {
                    return Ok(StepOutcome::Blocked {
                        node: id.clone(),
                        reason: "not registered".into(),
                    })
                }
            };
            if record.state != NodeState::Pending {
                return Ok(StepOutcome::Blocked {
                    node: id.clone(),
                    reason: format!("not Pending ({:?})", record.state),
                });
            }
            let majority = self.majority(total);
            if total - 1 < majority {
                return Ok(StepOutcome::Blocked {
                    node: id.clone(),
                    reason: format!(
                        "quorum: cluster of {total} needs {majority}, only {} would remain",
                        total - 1
                    ),
                });
            }
        }
        self.drain(id)?;
        self.upgrade(id)?;
        self.rejoin(id)?;
        if self.is_complete() {
            self.finalize()?;
        }
        Ok(StepOutcome::NodeComplete(id.clone()))
    }

    /// Once every node completed, the traffic strategy finalizes: Rolling
    /// switches to the new generation; Canary auto-promotes when healthy;
    /// BlueGreen leaves the instant switch to the operator.
    fn finalize(&self) -> Result<()> {
        match self.strategy {
            UpgradeStrategy::Rolling => {
                self.traffic.switch_traffic(self.old_gen, self.new_gen)?;
                self.features.set_phase(NEW_FORMAT_FLAG, Phase::NewOnly)?;
            }
            UpgradeStrategy::Canary => {
                if self.traffic.error_rate(self.new_gen)? <= self.error_threshold {
                    self.promote_canary()?;
                }
            }
            UpgradeStrategy::BlueGreen => {}
        }
        Ok(())
    }

    /// Step every Pending node in plan order, one at a time, stopping at the
    /// first node that would violate quorum (then the cluster must wait for a
    /// later turn). Traffic finalization happens on the last successful step.
    pub fn step_all(&self) -> Result<Vec<StepOutcome>> {
        let plan = self.plan()?;
        let mut outcomes = Vec::new();
        for id in &plan.order {
            match self.node_state(id) {
                Some(NodeState::Pending) => {}
                Some(_) | None => continue,
            }
            match self.step(id)? {
                StepOutcome::NodeComplete(_) => {
                    outcomes.push(StepOutcome::NodeComplete(id.clone()))
                }
                StepOutcome::Blocked { .. } => break,
            }
        }
        Ok(outcomes)
    }

    /// Aggregate status of the upgrade.
    pub fn status(&self) -> UpgradeStatus {
        let nodes = self.nodes.read().unwrap();
        let mut status = UpgradeStatus {
            target: self.target,
            current: self.current,
            total: nodes.len(),
            complete: 0,
            failed: 0,
            pending: 0,
            in_flight: None,
        };
        for (id, record) in nodes.iter() {
            match record.state {
                NodeState::Complete => status.complete += 1,
                NodeState::Failed => status.failed += 1,
                NodeState::Pending => status.pending += 1,
                _ => {
                    if status.in_flight.is_none() {
                        status.in_flight = Some(id.clone());
                    }
                }
            }
        }
        status
    }

    /// Whether every registered node is Complete on the target version.
    pub fn is_complete(&self) -> bool {
        self.status().is_complete()
    }

    // ------------------------------------------------------------------
    // Traffic control (blue/green + canary).
    // ------------------------------------------------------------------

    /// Route a request key to a live generation.
    pub fn route(&self, key: &str) -> Result<u64> {
        self.traffic.route(key)
    }

    /// Record a request outcome. Under the Canary strategy this also runs the
    /// automatic rollback gate: once the new generation has enough samples
    /// and its error rate exceeds the threshold, traffic reverts to the old
    /// generation instantly. Returns whether a rollback was triggered.
    pub fn record_request(&self, generation: u64, ok: bool) -> Result<bool> {
        self.traffic.record_result(generation, ok)?;
        if self.strategy != UpgradeStrategy::Canary
            || generation != self.new_gen
            || self.rolled_back()
        {
            return Ok(false);
        }
        let info = self.traffic.generation(generation)?;
        let samples = info.ok + info.err;
        if samples >= MIN_ROLLBACK_SAMPLES
            && info.err as f64 / samples as f64 > self.error_threshold
        {
            self.rollback()?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Promote the canary: requires a completed upgrade and a healthy error
    /// rate; moves 100% of traffic to the new generation.
    pub fn promote_canary(&self) -> Result<()> {
        if !self.is_complete() {
            return Err(DbError::Invalid(
                "cannot promote canary: upgrade not complete".into(),
            ));
        }
        if self.traffic.error_rate(self.new_gen)? > self.error_threshold {
            return Err(DbError::Busy(
                "cannot promote canary: error rate above threshold".into(),
            ));
        }
        self.traffic.promote(self.new_gen)?;
        self.features.set_phase(NEW_FORMAT_FLAG, Phase::NewOnly)?;
        Ok(())
    }

    /// Blue/green instant switch: all traffic moves to the new generation.
    pub fn switch_to_new(&self) -> Result<()> {
        self.traffic.switch_traffic(self.old_gen, self.new_gen)?;
        self.features.set_phase(NEW_FORMAT_FLAG, Phase::NewOnly)?;
        Ok(())
    }

    /// Instant rollback: traffic reverts to the old generation and the new
    /// format flag returns to OldOnly.
    pub fn rollback(&self) -> Result<()> {
        let new_weight = self.traffic.generation(self.new_gen)?.weight;
        if new_weight > 0 {
            self.traffic.switch_traffic(self.new_gen, self.old_gen)?;
        } else {
            self.traffic.rollback()?;
        }
        self.features.set_phase(NEW_FORMAT_FLAG, Phase::OldOnly)?;
        self.rolled_back.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Gracefully drain a generation: stop new traffic, wait for in-flight
    /// requests up to `timeout` (capped at MAX_DRAIN_WAIT = 30s).
    pub fn drain_generation(&self, generation: u64, timeout: Duration) -> Result<()> {
        self.traffic.drain(generation, timeout.min(MAX_DRAIN_WAIT))
    }

    /// Readiness probe body (`/readyz`): version, status and the versions this
    /// node can coexist with.
    pub fn readyz(&self) -> Readiness {
        let complete = self.is_complete();
        let version = if complete { self.target } else { self.current };
        let healthy = self
            .cluster
            .read()
            .map(|c| c.health().is_ok())
            .unwrap_or(false);
        let mut compatible_with: Vec<Version> = [self.current, self.target]
            .into_iter()
            .filter(|v| catalog::compatibility(version, *v) != Compatibility::Incompatible)
            .collect();
        compatible_with.sort();
        compatible_with.dedup();
        readyz(version, complete, healthy, compatible_with)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn three_node_config() -> ClusterConfig {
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

    fn target() -> Version {
        Version {
            major: 1,
            minor: 1,
            patch: 0,
        }
    }

    #[test]
    fn new_creates_all_nodes_pending_on_current_version() {
        let u = RollingUpgrade::new(
            three_node_config(),
            Version {
                major: 1,
                minor: 1,
                patch: 0,
            },
        )
        .unwrap();
        let plan = u.plan().unwrap();
        assert_eq!(
            plan.order,
            vec![NodeId::new("n1"), NodeId::new("n2"), NodeId::new("n3")]
        );
        assert_eq!(
            plan.target,
            Version {
                major: 1,
                minor: 1,
                patch: 0
            }
        );
        for id in ["n1", "n2", "n3"] {
            assert_eq!(u.node_state(&NodeId::new(id)), Some(NodeState::Pending));
        }
        let status = u.status();
        assert_eq!(status.total, 3);
        assert_eq!(status.pending, 3);
        assert_eq!(status.complete, 0);
        assert!(!u.is_complete());
    }

    #[test]
    fn incompatible_target_is_rejected() {
        let result = RollingUpgrade::new(
            three_node_config(),
            Version {
                major: 2,
                minor: 0,
                patch: 0,
            },
        );
        assert!(result.is_err());
        if let Err(e) = result {
            assert!(e.to_string().contains("not compatible"));
        }
    }

    #[test]
    fn minor_skip_target_is_rejected() {
        let result = RollingUpgrade::new(
            three_node_config(),
            Version {
                major: 1,
                minor: 2,
                patch: 0,
            },
        );
        assert!(result.is_err());
        if let Err(e) = result {
            assert!(e.to_string().contains("stepwise"));
        }
    }

    #[test]
    fn step_advances_node_through_drain_upgrade_rejoin() {
        let u = RollingUpgrade::new(
            three_node_config(),
            Version {
                major: 1,
                minor: 1,
                patch: 0,
            },
        )
        .unwrap();
        match u.step(&NodeId::new("n1")).unwrap() {
            StepOutcome::NodeComplete(id) => assert_eq!(id, NodeId::new("n1")),
            StepOutcome::Blocked { .. } => panic!("expected n1 to complete"),
        }
        assert_eq!(u.node_state(&NodeId::new("n1")), Some(NodeState::Complete));
        assert_eq!(
            u.nodes
                .read()
                .unwrap()
                .get(&NodeId::new("n1"))
                .unwrap()
                .version,
            Version {
                major: 1,
                minor: 1,
                patch: 0
            }
        );
        let status = u.status();
        assert_eq!(status.complete, 1);
        assert_eq!(status.pending, 2);
    }

    #[test]
    fn upgrade_and_reject_wrong_order() {
        let u = RollingUpgrade::new(
            three_node_config(),
            Version {
                major: 1,
                minor: 1,
                patch: 0,
            },
        )
        .unwrap();
        // upgrade() on a Pending node must fail.
        assert!(u.upgrade(&NodeId::new("n1")).is_err());
        // rejoin() on a Pending node must fail.
        assert!(u.rejoin(&NodeId::new("n1")).is_err());
        // drain then upgrade then rejoin works.
        u.drain(&NodeId::new("n1")).unwrap();
        u.upgrade(&NodeId::new("n1")).unwrap();
        u.rejoin(&NodeId::new("n1")).unwrap();
        assert_eq!(u.node_state(&NodeId::new("n1")), Some(NodeState::Complete));
    }

    #[test]
    fn step_all_completes_all_nodes_one_at_a_time() {
        let u = RollingUpgrade::new(
            three_node_config(),
            Version {
                major: 1,
                minor: 1,
                patch: 0,
            },
        )
        .unwrap();
        let outcomes = u.step_all().unwrap();
        // A 3-node cluster keeps a majority (2) available while one node is
        // drained, so all three nodes can be upgraded one at a time.
        assert_eq!(outcomes.len(), 3);
        assert_eq!(u.status().complete, 3);
        assert!(u.is_complete());
        for id in ["n1", "n2", "n3"] {
            assert_eq!(
                u.nodes
                    .read()
                    .unwrap()
                    .get(&NodeId::new(id))
                    .unwrap()
                    .version,
                Version {
                    major: 1,
                    minor: 1,
                    patch: 0
                }
            );
        }
    }

    #[test]
    fn single_node_cluster_cannot_keep_quorum() {
        let config = ClusterConfig {
            node_id: NodeId::new("n1"),
            nodes: vec![Node {
                id: NodeId::new("n1"),
                address: "127.0.0.1:1".into(),
            }],
            election_ticks: 5,
            ..Default::default()
        };
        let u = RollingUpgrade::new(
            config,
            Version {
                major: 1,
                minor: 1,
                patch: 0,
            },
        )
        .unwrap();
        match u.step(&NodeId::new("n1")).unwrap() {
            StepOutcome::Blocked { reason, .. } => assert!(reason.contains("quorum")),
            StepOutcome::NodeComplete(_) => panic!("single node cannot drain and keep quorum"),
        }
        assert!(!u.is_complete());
    }

    #[test]
    fn two_node_cluster_cannot_keep_quorum() {
        let config = ClusterConfig {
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
            ],
            election_ticks: 5,
            ..Default::default()
        };
        let u = RollingUpgrade::new(
            config,
            Version {
                major: 1,
                minor: 1,
                patch: 0,
            },
        )
        .unwrap();
        match u.step(&NodeId::new("n1")).unwrap() {
            StepOutcome::Blocked { reason, .. } => assert!(reason.contains("quorum")),
            StepOutcome::NodeComplete(_) => panic!("two-node cluster cannot drain and keep quorum"),
        }
    }

    // ------------------------------------------------------------------
    // P5.8 acceptance: strategies, catalog, traffic, readiness.
    // ------------------------------------------------------------------

    #[test]
    fn rolling_switches_traffic_after_completion() {
        let u = RollingUpgrade::new(three_node_config(), target()).unwrap();
        assert_eq!(u.traffic.generation(u.new_generation()).unwrap().weight, 0);
        u.step_all().unwrap();
        assert_eq!(
            u.traffic.generation(u.new_generation()).unwrap().weight,
            100
        );
        assert_eq!(u.traffic.generation(u.old_generation()).unwrap().weight, 0);
        assert_eq!(u.features.phase(NEW_FORMAT_FLAG).unwrap(), Phase::NewOnly);
    }

    #[test]
    fn canary_starts_at_five_percent() {
        let u =
            RollingUpgrade::with_strategy(three_node_config(), target(), UpgradeStrategy::Canary)
                .unwrap();
        assert_eq!(u.traffic.generation(u.old_generation()).unwrap().weight, 95);
        assert_eq!(u.traffic.generation(u.new_generation()).unwrap().weight, 5);
        let mut to_new = 0;
        for i in 0..10_000 {
            if u.route(&format!("key-{i}")).unwrap() == u.new_generation() {
                to_new += 1;
            }
        }
        assert!(
            (300..=700).contains(&to_new),
            "canary share was {to_new}/10000"
        );
    }

    #[test]
    fn canary_auto_promotes_when_healthy() {
        let u =
            RollingUpgrade::with_strategy(three_node_config(), target(), UpgradeStrategy::Canary)
                .unwrap();
        u.step_all().unwrap();
        assert!(u.is_complete());
        assert_eq!(
            u.traffic.generation(u.new_generation()).unwrap().weight,
            100
        );
        assert_eq!(u.features.phase(NEW_FORMAT_FLAG).unwrap(), Phase::NewOnly);
        assert!(!u.rolled_back());
    }

    #[test]
    fn canary_auto_rolls_back_on_error_spike() {
        let u =
            RollingUpgrade::with_strategy(three_node_config(), target(), UpgradeStrategy::Canary)
                .unwrap();
        let new = u.new_generation();
        // 18 ok + 2 err = 10% error rate over 20 samples (> 5% threshold).
        let mut triggered = false;
        for i in 0..20 {
            let rolled = u.record_request(new, i >= 18).unwrap();
            triggered |= rolled;
        }
        assert!(triggered);
        assert!(u.rolled_back());
        assert_eq!(
            u.traffic.generation(u.old_generation()).unwrap().weight,
            100
        );
        assert_eq!(u.traffic.generation(new).unwrap().weight, 0);
        assert_eq!(u.features.phase(NEW_FORMAT_FLAG).unwrap(), Phase::OldOnly);
        // After rollback every request routes to the old generation.
        for i in 0..100 {
            assert_eq!(u.route(&format!("k{i}")).unwrap(), u.old_generation());
        }
    }

    #[test]
    fn canary_below_threshold_does_not_roll_back() {
        let u =
            RollingUpgrade::with_strategy(three_node_config(), target(), UpgradeStrategy::Canary)
                .unwrap();
        let new = u.new_generation();
        // 1 error in 100 samples = 1% < 5%.
        for i in 0..100 {
            assert!(!u.record_request(new, i != 42).unwrap());
        }
        assert!(!u.rolled_back());
        assert_eq!(u.traffic.generation(new).unwrap().weight, 5);
    }

    #[test]
    fn blue_green_instant_switch_and_rollback() {
        let u = RollingUpgrade::with_strategy(
            three_node_config(),
            target(),
            UpgradeStrategy::BlueGreen,
        )
        .unwrap();
        u.step_all().unwrap();
        // BlueGreen does not auto-switch; the operator decides.
        assert_eq!(u.traffic.generation(u.new_generation()).unwrap().weight, 0);
        u.switch_to_new().unwrap();
        assert_eq!(
            u.traffic.generation(u.new_generation()).unwrap().weight,
            100
        );
        for i in 0..100 {
            assert_eq!(u.route(&format!("k{i}")).unwrap(), u.new_generation());
        }
        u.rollback().unwrap();
        assert_eq!(
            u.traffic.generation(u.old_generation()).unwrap().weight,
            100
        );
        assert_eq!(u.features.phase(NEW_FORMAT_FLAG).unwrap(), Phase::OldOnly);
        for i in 0..100 {
            assert_eq!(u.route(&format!("k{i}")).unwrap(), u.old_generation());
        }
    }

    #[test]
    fn zero_failed_requests_during_canary_upgrade() {
        let u =
            RollingUpgrade::with_strategy(three_node_config(), target(), UpgradeStrategy::Canary)
                .unwrap();
        let mut served = 0usize;
        let mut request = |key: &str| {
            let gen = u.route(key).unwrap();
            let _guard = u.traffic.request(gen).unwrap(); // must admit
            assert!(!u.record_request(gen, true).unwrap());
            served += 1;
        };
        // Serve traffic while each node is stepped through the upgrade.
        for id in ["n1", "n2", "n3"] {
            for i in 0..200 {
                request(&format!("{id}-pre-{i}"));
            }
            u.step(&NodeId::new(id)).unwrap();
            for i in 0..200 {
                request(&format!("{id}-post-{i}"));
            }
        }
        assert!(u.is_complete());
        assert_eq!(
            u.traffic.generation(u.new_generation()).unwrap().weight,
            100
        );
        for i in 0..200 {
            request(&format!("after-{i}"));
        }
        assert_eq!(served, 1400);
        assert!(!u.rolled_back());
    }

    #[test]
    fn catalog_tracks_versions_and_compatibility_during_upgrade() {
        let u = RollingUpgrade::new(three_node_config(), target()).unwrap();
        u.step(&NodeId::new("n1")).unwrap();
        assert_eq!(u.catalog.node_version(&NodeId::new("n1")), Some(target()));
        assert_eq!(
            u.catalog.node_version(&NodeId::new("n2")),
            Some(Version::protocol())
        );
        let status = u.catalog.status(Version::protocol());
        assert_eq!(status[&NodeId::new("n1")], Compatibility::WriteOnly);
        assert_eq!(status[&NodeId::new("n2")], Compatibility::Full);
        assert!(u.catalog.mixed_version_ok(Version::protocol()));
        assert!(!u.catalog.compatibility_matrix().is_empty());
    }

    #[test]
    fn readyz_reflects_upgrade_progress() {
        let u = RollingUpgrade::new(three_node_config(), target()).unwrap();
        let before = u.readyz();
        assert_eq!(before.status, crate::health::ReadyStatus::Upgrading);
        assert_eq!(before.version, Version::protocol());
        u.step_all().unwrap();
        let after = u.readyz();
        assert_eq!(after.status, crate::health::ReadyStatus::Ready);
        assert_eq!(after.version, target());
        assert!(after.compatible_with.contains(&Version::protocol()));
        assert!(after.compatible_with.contains(&target()));
        let json = after.to_json();
        assert!(json.contains("\"status\":\"ready\""));
        assert!(json.contains("\"version\":\"1.1.0\""));
    }

    #[test]
    fn drain_generation_waits_for_in_flight() {
        let u = RollingUpgrade::new(three_node_config(), target()).unwrap();
        let old = u.old_generation();
        let guard = u.traffic.request(old).unwrap();
        assert!(u.drain_generation(old, Duration::from_millis(30)).is_err());
        drop(guard);
        u.drain_generation(old, Duration::from_secs(1)).unwrap();
        // Drained generation takes no new traffic; give the new generation
        // weight and verify keys fail over to it without errors.
        u.traffic.set_weight(u.new_generation(), 100).unwrap();
        for i in 0..50 {
            assert_eq!(u.route(&format!("k{i}")).unwrap(), u.new_generation());
        }
    }

    #[test]
    fn promote_canary_requires_completion_and_health() {
        let u =
            RollingUpgrade::with_strategy(three_node_config(), target(), UpgradeStrategy::Canary)
                .unwrap();
        assert!(u.promote_canary().is_err()); // not complete yet
        let new = u.new_generation();
        for i in 0..20 {
            u.record_request(new, i >= 10).unwrap(); // 50% errors -> rollback
        }
        assert!(u.rolled_back());
        u.step_all().unwrap();
        // Rolled-back canary stays rolled back; promotion is refused while
        // the error rate gate still sees the spike history on the new gen.
        assert!(u.promote_canary().is_err());
    }
}
