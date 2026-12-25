//! P5.8: Rolling upgrade coordinator.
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

use crate::cluster::{ClusterConfig, ClusterManager, Node, NodeId};
use crate::{DbError, Result};
use std::collections::HashMap;
use std::sync::RwLock;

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
}

impl RollingUpgrade {
    /// Start a rolling upgrade for `config`'s nodes, moving them from the
    /// current protocol version to `target`. All nodes begin in `Pending` and
    /// are already members of the internal cluster.
    pub fn new(config: ClusterConfig, target: Version) -> Result<Self> {
        if !target.is_compatible(Version::protocol()) {
            return Err(DbError::Invalid(format!(
                "target version {target} is not compatible with current {}",
                Version::protocol()
            )));
        }
        let cluster = ClusterManager::new(config.clone())?;
        let nodes: HashMap<NodeId, NodeRecord> = config
            .nodes
            .iter()
            .map(|n| {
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
        Ok(Self {
            cluster: RwLock::new(cluster),
            target,
            current: Version::protocol(),
            nodes: RwLock::new(nodes),
        })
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
        Ok(())
    }

    /// Re-add the node to the cluster and verify health.
    /// Precondition: the node is Upgraded.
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
        Ok(StepOutcome::NodeComplete(id.clone()))
    }

    /// Step every Pending node in plan order, one at a time, stopping at the
    /// first node that would violate quorum (then the cluster must wait for a
    /// later turn).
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
}
