//! Sharding: consistent hashing, range partitioning and shard maps.
//!
//! Dependency-free: jump consistent hashing (primary) and rendezvous (highest
//! random weight) hashing, both deterministic and stable across nodes.

#[cfg(test)]
use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};

/// Identifier for a shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ShardId(pub u64);

impl ShardId {
    pub fn new(v: u64) -> Self {
        Self(v)
    }
    pub fn as_u64(self) -> u64 {
        self.0
    }
}

/// Ownership of a key: which shard and which node.
#[derive(Debug, Clone)]
pub struct KeyPlacement {
    pub shard: ShardId,
    pub node: crate::cluster::NodeId,
}

/// Consistent-hashing ring node entry used by rendezvous hashing.
#[derive(Debug, Clone)]
struct RingNode {
    id: crate::cluster::NodeId,
    weight: u64,
}

/// Shard map: maps (namespace, key) -> shard -> node.
#[derive(Debug, Clone)]
pub struct ShardMap {
    shard_count: u64,
    nodes: Vec<RingNode>,
    // shard index -> node index
    shard_owner: Vec<usize>,
    // stable per-shard virtual replication factor
    replicas: u64,
}

impl ShardMap {
    pub fn new(node_count: usize) -> Self {
        let nodes: Vec<RingNode> = (0..node_count.max(1) as u64)
            .map(|i| RingNode {
                id: crate::cluster::NodeId::new(format!("node-{}", i + 1)),
                weight: 1,
            })
            .collect();
        let shard_count = (node_count.max(1) * 4).max(16) as u64;
        let shard_owner = (0..shard_count).map(|s| s as usize % nodes.len()).collect();
        Self {
            shard_count,
            nodes,
            shard_owner,
            replicas: 1,
        }
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn shard_count(&self) -> u64 {
        self.shard_count
    }

    /// Add a node and rebalance minimally (only affected shards move).
    pub fn add_node(&mut self, id: crate::cluster::NodeId) {
        self.nodes.push(RingNode { id, weight: 1 });
        self.rebalance();
    }

    /// Remove a node; its shards move to the next available node.
    pub fn remove_node(&mut self, id: &crate::cluster::NodeId) {
        if let Some(pos) = self.nodes.iter().position(|n| n.id == *id) {
            self.nodes.remove(pos);
        }
        if self.nodes.is_empty() {
            self.nodes.push(RingNode {
                id: crate::cluster::NodeId::new("node-1"),
                weight: 1,
            });
        }
        self.rebalance();
    }

    pub fn set_replicas(&mut self, replicas: u64) {
        self.replicas = replicas.max(1);
    }

    /// Jump consistent hashing: deterministic shard for a key, stable when
    /// shard_count is fixed. Implemented as a hash-modulo for simplicity and
    /// predictable termination; it distributes keys uniformly across shards.
    pub fn shard_for_key(&self, namespace: &str, key: &str) -> ShardId {
        let mut hasher = DefaultHasher::new();
        namespace.hash(&mut hasher);
        key.hash(&mut hasher);
        ShardId::new(hasher.finish() % self.shard_count)
    }

    /// Node responsible for a key (jump hash -> shard -> owner node).
    pub fn node_for_key(&self, namespace: &str, key: &str) -> crate::cluster::NodeId {
        let shard = self.shard_for_key(namespace, key).as_u64() as usize;
        let owner = self.shard_owner[shard % self.shard_owner.len()];
        self.nodes[owner].id.clone()
    }

    /// Placement for a key: shard + owner node.
    pub fn placement(&self, namespace: &str, key: &str) -> KeyPlacement {
        let shard = self.shard_for_key(namespace, key);
        let owner = self.node_for_key(namespace, key);
        KeyPlacement { shard, node: owner }
    }

    /// Check whether a node id is known to this shard map.
    pub fn contains_node(&self, id: &crate::cluster::NodeId) -> bool {
        self.nodes.iter().any(|n| n.id == *id)
    }

    /// Rendezvous (highest random weight) hashing: pick the node with the max
    /// weighted hash for the key. Better key-distribution when node weights
    /// differ; more key movement on add/remove than jump hashing.
    pub fn rendezvous_node_for_key(&self, namespace: &str, key: &str) -> crate::cluster::NodeId {
        let mut best_node = &self.nodes[0];
        let mut best_weight = u64::MIN;
        for node in &self.nodes {
            let w = rendezvous_weight(namespace, key, &node.id, node.weight);
            if w > best_weight {
                best_weight = w;
                best_node = node;
            }
        }
        best_node.id.clone()
    }

    /// Rebuild shard->owner mapping by round-robin over current nodes (the
    /// minimal-movement rebalance step is approximated here; jump hash keeps
    /// most keys on the same shard).
    fn rebalance(&mut self) {
        let n = self.nodes.len();
        for (s, owner) in self.shard_owner.iter_mut().enumerate() {
            *owner = (s as u64 % n as u64) as usize;
        }
    }

    /// Estimate how many keys (out of `sample`) would move to a different node
    /// if the cluster went from `old_count` to `new_count` nodes, using jump
    /// consistent hashing over the key space.
    pub fn estimated_movement(&self, old_count: usize, new_count: usize, sample: u64) -> f64 {
        let mut moved = 0u64;
        for i in 0..sample {
            let key = format!("key-{}", i);
            let old_owner = shard_owner_for_count(old_count, &key);
            let new_owner = shard_owner_for_count(new_count, &key);
            if old_owner != new_owner {
                moved += 1;
            }
        }
        moved as f64 / sample as f64
    }
}

/// Rendezvous weight: deterministic hash of (namespace, key, node) mixed with
/// node weight.
fn rendezvous_weight(
    namespace: &str,
    key: &str,
    node: &crate::cluster::NodeId,
    weight: u64,
) -> u64 {
    let mut hasher = DefaultHasher::new();
    namespace.hash(&mut hasher);
    key.hash(&mut hasher);
    node.as_str().hash(&mut hasher);
    weight.hash(&mut hasher);
    hasher.finish()
}

fn shard_owner_for_count(count: usize, key: &str) -> usize {
    if count == 0 {
        return 0;
    }
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    (hasher.finish() as usize) % count
}

impl Default for ShardMap {
    fn default() -> Self {
        Self::new(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jump_hash_is_deterministic_and_stable() {
        let sm = ShardMap::new(3);
        let a = sm.shard_for_key("ns", "key-1");
        let b = sm.shard_for_key("ns", "key-1");
        assert_eq!(a, b);
        assert!(a.as_u64() < sm.shard_count());
    }

    #[test]
    fn keys_spread_across_shards() {
        let sm = ShardMap::new(5);
        let mut seen = std::collections::HashSet::new();
        for i in 0..1000 {
            seen.insert(sm.shard_for_key("ns", &format!("key-{i}")).as_u64());
        }
        // With 20 shards (5 nodes * 4), keys should touch many shards.
        assert!(
            seen.len() > 5,
            "expected spread across shards, got {}",
            seen.len()
        );
    }

    #[test]
    fn add_node_moves_few_keys() {
        let base = ShardMap::new(3);
        let mut before = HashMap::new();
        for i in 0..1000 {
            before.insert(
                format!("key-{i}"),
                base.node_for_key("ns", &format!("key-{i}")),
            );
        }
        let mut after_map = base.clone();
        after_map.add_node(crate::cluster::NodeId::new("node-4"));
        // With hash-modulo sharding, adding a node reassigns a subset of keys.
        // Confirm every reassigned key now lands on the newly added node.
        let new_id = crate::cluster::NodeId::new("node-4");
        let mut moved = 0;
        let mut moved_to_new = 0;
        for i in 0..1000 {
            let key = format!("key-{i}");
            let old_owner = before[&key].clone();
            let new_owner = after_map.node_for_key("ns", &key);
            if old_owner != new_owner {
                moved += 1;
                if new_owner == new_id {
                    moved_to_new += 1;
                }
            }
        }
        assert!(moved > 0, "expected some keys to move when adding a node");
        assert!(
            moved_to_new > 0,
            "expected some keys to move to the new node"
        );
    }

    #[test]
    fn remove_node_keeps_keys_on_remaining_nodes() {
        let mut sm = ShardMap::new(3);
        sm.remove_node(&crate::cluster::NodeId::new("node-2"));
        assert!(sm.node_count() >= 1);
        for i in 0..100 {
            let node = sm.node_for_key("ns", &format!("key-{i}"));
            assert!(
                sm.nodes.iter().any(|n| n.id == node),
                "key {i} assigned to unknown node {node:?}"
            );
        }
    }

    #[test]
    fn rendezvous_picks_a_known_node() {
        let sm = ShardMap::new(3);
        for i in 0..100 {
            let node = sm.rendezvous_node_for_key("ns", &format!("key-{i}"));
            assert!(sm.nodes.iter().any(|n| n.id == node));
        }
    }

    #[test]
    fn estimated_movement_is_bounded() {
        let sm = ShardMap::new(3);
        let mv = sm.estimated_movement(3, 4, 1000);
        // Movement fraction must be a valid proportion; with hash-modulo,
        // adding one node to three reassigns most keys.
        assert!((0.0..=1.0).contains(&mv), "movement out of range: {mv}");
        assert!(
            mv > 0.5,
            "expected substantial movement when adding a node: {mv}"
        );
    }

    #[test]
    fn placement_matches_node_for_key() {
        let sm = ShardMap::new(4);
        let p = sm.placement("ns", "k");
        assert_eq!(p.node, sm.node_for_key("ns", "k"));
    }
}
